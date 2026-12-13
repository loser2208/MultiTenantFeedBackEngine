package ingest

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"tributary/internal/model"
)

// Slack Events API connector.
//
// Version spec (docs/PLAN.md §5):
//   object key  = channel:event.ts | channel:event.message.ts | channel:event.deleted_ts
//   delivery    = event_id (Slack re-sends the same event_id on retries)
//   v_ts        = outer event.ts for all three (each event is a full snapshot as of then)
//   v_tb        = fnv64(event_id)  — deterministic tie-break
//   delete      = message_deleted  → tombstone

const slackMaxSkew = 5 * time.Minute

var (
	ErrBadSignature = errors.New("slack: bad signature")
	ErrStale        = errors.New("slack: request timestamp outside replay window")
)

// VerifySlackSignature checks X-Slack-Signature = v0=hex(HMAC_SHA256(secret, "v0:"+ts+":"+body))
// and rejects requests whose timestamp is outside the replay window.
func VerifySlackSignature(secret string, h http.Header, body []byte, now time.Time) error {
	tsHeader := h.Get("X-Slack-Request-Timestamp")
	sig := h.Get("X-Slack-Signature")
	if tsHeader == "" || sig == "" {
		return ErrBadSignature
	}
	ts, err := strconv.ParseInt(tsHeader, 10, 64)
	if err != nil {
		return ErrBadSignature
	}
	if d := now.Sub(time.Unix(ts, 0)); d > slackMaxSkew || d < -slackMaxSkew {
		return ErrStale
	}
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "v0:%s:", tsHeader)
	mac.Write(body)
	want := "v0=" + hex.EncodeToString(mac.Sum(nil))
	if !hmac.Equal([]byte(want), []byte(sig)) {
		return ErrBadSignature
	}
	return nil
}

// SignSlack produces headers for a body; used by tests and the load generator.
func SignSlack(secret string, body []byte, now time.Time) http.Header {
	ts := strconv.FormatInt(now.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "v0:%s:", ts)
	mac.Write(body)
	h := http.Header{}
	h.Set("X-Slack-Request-Timestamp", ts)
	h.Set("X-Slack-Signature", "v0="+hex.EncodeToString(mac.Sum(nil)))
	h.Set("Content-Type", "application/json")
	return h
}

type slackEnvelope struct {
	Type      string          `json:"type"`
	Challenge string          `json:"challenge"`
	TeamID    string          `json:"team_id"`
	EventID   string          `json:"event_id"`
	EventTime int64           `json:"event_time"`
	Event     json.RawMessage `json:"event"`
}

type slackMessage struct {
	Type     string `json:"type"`
	Subtype  string `json:"subtype"`
	Channel  string `json:"channel"`
	User     string `json:"user"`
	Text     string `json:"text"`
	TS       string `json:"ts"`
	ThreadTS string `json:"thread_ts"`
	BotID    string `json:"bot_id"`
	// message_changed
	Message *slackMessage `json:"message"`
	// message_deleted
	DeletedTS string `json:"deleted_ts"`
}

// SlackResult is what parsing a Slack request produced.
type SlackResult struct {
	Challenge string               // non-empty for url_verification
	Event     *model.FeedbackEvent // nil when the event is intentionally ignored
	Ignored   string               // reason, when Event is nil and Challenge is empty
}

// ParseSlack turns a verified Slack Events API body into a canonical event.
func ParseSlack(tenant string, body []byte, now time.Time) (SlackResult, error) {
	var env slackEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return SlackResult{}, fmt.Errorf("slack: decode envelope: %w", err)
	}
	switch env.Type {
	case "url_verification":
		return SlackResult{Challenge: env.Challenge}, nil
	case "event_callback":
	default:
		return SlackResult{Ignored: "envelope type " + env.Type}, nil
	}
	if env.EventID == "" {
		return SlackResult{}, errors.New("slack: missing event_id")
	}
	var m slackMessage
	if err := json.Unmarshal(env.Event, &m); err != nil {
		return SlackResult{}, fmt.Errorf("slack: decode event: %w", err)
	}
	if m.Type != "message" {
		return SlackResult{Ignored: "event type " + m.Type}, nil
	}
	tb := fnv64(env.EventID)
	ev := &model.FeedbackEvent{
		TenantID:   tenant,
		Source:     model.SourceSlack,
		DeliveryID: env.EventID,
		ReceivedAt: now,
		Attrs:      map[string]model.AttrValue{"channel": model.StringAttr(m.Channel)},
	}

	switch m.Subtype { // allowlist: anything else (channel_join, bot_message, …) is ignored
	case "", "thread_broadcast", "file_share":
		if m.BotID != "" {
			return SlackResult{Ignored: "bot message"}, nil
		}
		created, err := slackTS(m.TS)
		if err != nil {
			return SlackResult{}, err
		}
		ev.ExternalID = m.Channel + ":" + m.TS
		ev.Version = model.Version{TS: created, TB: tb}
		ev.Text, ev.Author = m.Text, m.User
		ev.CreatedAt = time.UnixMicro(created).UTC()
		if m.ThreadTS != "" && m.ThreadTS != m.TS {
			ev.Attrs["thread_ts"] = model.StringAttr(m.ThreadTS)
		}
	case "message_changed":
		if m.Message == nil {
			return SlackResult{}, errors.New("slack: message_changed without message")
		}
		inner := m.Message
		if inner.BotID != "" {
			return SlackResult{Ignored: "bot message"}, nil
		}
		created, err := slackTS(inner.TS)
		if err != nil {
			return SlackResult{}, err
		}
		// Each event is a full snapshot as of the outer event ts. message.edited.ts is absent
		// on many message_changed events (unfurls, thread-parent reply_count updates), so it
		// cannot be the version.
		v, err := slackTS(m.TS)
		if err != nil {
			return SlackResult{}, err
		}
		ev.ExternalID = m.Channel + ":" + inner.TS
		ev.Version = model.Version{TS: v, TB: tb}
		ev.Text, ev.Author = inner.Text, inner.User
		ev.CreatedAt = time.UnixMicro(created).UTC()
		if inner.ThreadTS != "" && inner.ThreadTS != inner.TS {
			ev.Attrs["thread_ts"] = model.StringAttr(inner.ThreadTS)
		}
	case "message_deleted":
		created, err := slackTS(m.DeletedTS)
		if err != nil {
			return SlackResult{}, err
		}
		v, err := slackTS(m.TS)
		if err != nil {
			return SlackResult{}, err
		}
		ev.ExternalID = m.Channel + ":" + m.DeletedTS
		ev.Version = model.Version{TS: v, TB: tb}
		ev.Deleted = true
		ev.CreatedAt = time.UnixMicro(created).UTC()
	default:
		return SlackResult{Ignored: "subtype " + m.Subtype}, nil
	}
	if err := ev.Validate(); err != nil {
		return SlackResult{}, fmt.Errorf("slack: %w", err)
	}
	return SlackResult{Event: ev}, nil
}

// slackTS parses "1712345678.000100" into microseconds without float rounding.
func slackTS(s string) (int64, error) {
	sec, frac, _ := strings.Cut(s, ".")
	secs, err := strconv.ParseInt(sec, 10, 64)
	if err != nil || secs <= 0 {
		return 0, fmt.Errorf("slack: bad ts %q", s)
	}
	var micros int64
	if frac != "" {
		if len(frac) > 6 {
			frac = frac[:6]
		}
		frac += strings.Repeat("0", 6-len(frac))
		if micros, err = strconv.ParseInt(frac, 10, 64); err != nil {
			return 0, fmt.Errorf("slack: bad ts %q", s)
		}
	}
	if secs > math.MaxInt64/1_000_000 {
		return 0, fmt.Errorf("slack: ts overflow %q", s)
	}
	return secs*1_000_000 + micros, nil
}

func fnv64(s string) int64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return int64(h.Sum64() >> 1) // keep it non-negative for readability in SQL
}
