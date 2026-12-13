package ingest

import (
	"errors"
	"strings"
	"testing"
	"time"

	"tributary/internal/model"
)

var now = time.Unix(1712345700, 0)

func TestSlackSignature(t *testing.T) {
	body := []byte(`{"type":"event_callback"}`)
	h := SignSlack("s3cret", body, now)
	if err := VerifySlackSignature("s3cret", h, body, now); err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
	if err := VerifySlackSignature("other", h, body, now); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("wrong secret: %v", err)
	}
	if err := VerifySlackSignature("s3cret", h, append(body, ' '), now); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("tampered body: %v", err)
	}
	if err := VerifySlackSignature("s3cret", h, body, now.Add(6*time.Minute)); !errors.Is(err, ErrStale) {
		t.Fatalf("replay outside window: %v", err)
	}
}

func TestSlackTS(t *testing.T) {
	got, err := slackTS("1712345678.000100")
	if err != nil || got != 1712345678000100 {
		t.Fatalf("got %d %v", got, err)
	}
	// 16 significant digits: float64 parsing would round this.
	got, _ = slackTS("1712345678.123457")
	if got != 1712345678123457 {
		t.Fatalf("precision lost: %d", got)
	}
	if _, err := slackTS("abc"); err == nil {
		t.Fatal("accepted garbage")
	}
}

func mustSlack(t *testing.T, body string) SlackResult {
	t.Helper()
	r, err := ParseSlack("acme", []byte(body), now)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestSlackMessageLifecycle(t *testing.T) {
	create := mustSlack(t, `{"type":"event_callback","event_id":"Ev1","event":{"type":"message","channel":"C1","user":"U1","text":"export is broken","ts":"1712345678.000100"}}`)
	// message_changed for an unfurl: no "edited" field at all. Version must come from the
	// outer event ts, object key from the inner message ts.
	edit := mustSlack(t, `{"type":"event_callback","event_id":"Ev2","event":{"type":"message","subtype":"message_changed","channel":"C1","ts":"1712345690.000200","message":{"type":"message","user":"U1","text":"export is broken (csv)","ts":"1712345678.000100"}}}`)
	del := mustSlack(t, `{"type":"event_callback","event_id":"Ev3","event":{"type":"message","subtype":"message_deleted","channel":"C1","ts":"1712345699.000300","deleted_ts":"1712345678.000100"}}`)

	c, e, d := create.Event, edit.Event, del.Event
	if c.RecordID() != e.RecordID() || e.RecordID() != d.RecordID() {
		t.Fatal("create/edit/delete must address the same object")
	}
	if !(c.Version.Less(e.Version) && e.Version.Less(d.Version)) {
		t.Fatalf("versions not increasing: %v %v %v", c.Version, e.Version, d.Version)
	}
	if e.Text != "export is broken (csv)" || !d.Deleted {
		t.Fatal("edit text / delete flag wrong")
	}
	if !c.CreatedAt.Equal(e.CreatedAt) || !c.CreatedAt.Equal(d.CreatedAt) {
		t.Fatal("created_at must be the original message time for all three")
	}
}

func TestSlackIgnoresAndChallenge(t *testing.T) {
	if r := mustSlack(t, `{"type":"url_verification","challenge":"abc"}`); r.Challenge != "abc" {
		t.Fatal("challenge not echoed")
	}
	for _, body := range []string{
		`{"type":"event_callback","event_id":"E","event":{"type":"message","subtype":"channel_join","channel":"C","ts":"1.1"}}`,
		`{"type":"event_callback","event_id":"E","event":{"type":"message","bot_id":"B1","channel":"C","text":"hi","ts":"1.1"}}`,
		`{"type":"event_callback","event_id":"E","event":{"type":"reaction_added"}}`,
	} {
		if r := mustSlack(t, body); r.Event != nil || r.Ignored == "" {
			t.Fatalf("should be ignored: %s", body)
		}
	}
}

func TestSlackThreadReplyAttr(t *testing.T) {
	r := mustSlack(t, `{"type":"event_callback","event_id":"E9","event":{"type":"message","channel":"C1","user":"U2","text":"same here","ts":"1712345680.000001","thread_ts":"1712345678.000100"}}`)
	if r.Event.Attrs["thread_ts"].S != "1712345678.000100" {
		t.Fatal("thread parent not recorded")
	}
}

func TestParseJSON(t *testing.T) {
	ev, h1, err := ParseJSON("acme", []byte(`{"external_id":"t-1","version":3,"text":"love it","attrs":{"plan":"pro","seats":25,"account_id":9007199254740993,"trial":false}}`), "", now)
	if err != nil {
		t.Fatal(err)
	}
	if ev.DeliveryID != "t-1@3" || ev.Version.TS != 3 {
		t.Fatalf("delivery/version: %s %v", ev.DeliveryID, ev.Version)
	}
	if ev.Attrs["seats"].Kind != model.AttrNumber || ev.Attrs["account_id"].Kind != model.AttrString || ev.Attrs["trial"].Kind != model.AttrBool {
		t.Fatalf("attr typing: %+v", ev.Attrs)
	}
	_, h2, _ := ParseJSON("acme", []byte(`{"external_id":"t-1","version":3,"text":"hate it"}`), "", now)
	if h1 == h2 {
		t.Fatal("different bodies must hash differently")
	}
	for _, bad := range []string{
		`{"external_id":"t-1","text":"x"}`,                        // no version
		`{"external_id":"t-1","version":1.5,"text":"x"}`,          // non-integer version
		`{"version":1,"text":"x"}`,                                // no external_id
		`{"external_id":"t","version":1,"text":"x","patch":true}`, // unknown field
		`{"external_id":"t","version":1,"text":"x","attrs":{"a":[1]}}`,
	} {
		if _, _, err := ParseJSON("acme", []byte(bad), "", now); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestCSVReader(t *testing.T) {
	csv := "external_id,text,author,updated_at,plan,seats,zip,deleted\n" +
		"r1,slow dashboards,ana,2024-04-01T10:00:00Z,enterprise,40,00123,\n" +
		"r2,,bob,2024-04-01T10:00:00Z,pro,3,,\n" + // empty text → rejected
		"r3,,cy,not-a-time,pro,3,,\n" + // bad time → rejected
		"r4,,dee,2024-04-02,pro,3,,true\n" // tombstone, empty text ok
	rd, err := NewCSVReader(strings.NewReader(csv), "acme", "sha", "", now)
	if err != nil {
		t.Fatal(err)
	}
	var rows []CSVRow
	for {
		r, err := rd.Next()
		if err != nil {
			break
		}
		rows = append(rows, r)
	}
	if len(rows) != 4 {
		t.Fatalf("rows: %d", len(rows))
	}
	r1 := rows[0].Event
	if r1 == nil || r1.Attrs["seats"].Kind != model.AttrNumber || r1.Attrs["zip"].Kind != model.AttrString || r1.DeliveryID != "sha:2" {
		t.Fatalf("r1: %+v", r1)
	}
	if rows[1].Err == nil || rows[2].Err == nil {
		t.Fatal("bad rows accepted")
	}
	if rows[3].Event == nil || !rows[3].Event.Deleted {
		t.Fatalf("tombstone row: %+v", rows[3])
	}
	if _, err := NewCSVReader(strings.NewReader("external_id,text\nx,y\n"), "acme", "sha", "", now); err == nil {
		t.Fatal("missing updated_at must be rejected without version_from=import")
	}
	if _, err := NewCSVReader(strings.NewReader("external_id,text\nx,y\n"), "acme", "sha", VersionFromImport, now); err != nil {
		t.Fatal(err)
	}
}

func TestLimiter(t *testing.T) {
	l := NewLimiter()
	clock := now
	l.now = func() time.Time { return clock }
	for i := 0; i < 5; i++ {
		if ok, _ := l.Allow("a", 10, 5); !ok {
			t.Fatalf("burst token %d refused", i)
		}
	}
	ok, wait := l.Allow("a", 10, 5)
	if ok || wait <= 0 || wait > 100*time.Millisecond {
		t.Fatalf("expected refusal with ~100ms wait, got ok=%v wait=%v", ok, wait)
	}
	if ok, _ := l.Allow("b", 10, 5); !ok {
		t.Fatal("tenants must not share buckets")
	}
	clock = clock.Add(200 * time.Millisecond)
	if ok, _ := l.Allow("a", 10, 5); !ok {
		t.Fatal("bucket did not refill")
	}
}

// A wrong epoch unit must be detected or rejected, never turned into a far-future version
// (which would make every later, correct update stale).
func TestParseTimeUnitsAndRange(t *testing.T) {
	want := time.Date(2024, 4, 5, 19, 34, 38, 0, time.UTC)
	for _, s := range []string{"1712345678", "1712345678000", "1712345678000000", "2024-04-05T19:34:38Z"} {
		got, err := parseTime(s)
		if err != nil || !got.Equal(want) {
			t.Errorf("parseTime(%q) = %v, %v; want %v", s, got, err, want)
		}
	}
	for _, s := range []string{"20240101", "99999999999999999", "2999-01-01", "abc", "-5"} {
		if _, err := parseTime(s); err == nil {
			t.Errorf("parseTime(%q) accepted; want rejection", s)
		}
	}
}
