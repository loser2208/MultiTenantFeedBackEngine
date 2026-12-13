package loadgen

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"tributary/internal/ingest"
	"tributary/internal/synth"
)

// DemoCmd sends realistic traffic through a running server's public API: signed Slack
// events (including edits, a delete and a duplicate redelivery), JSON feedback with typed
// attributes and a re-sent version, and a CSV import — then reads analytics back.
func DemoCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	base := fs.String("url", "http://127.0.0.1:8080", "server base URL")
	tn := fs.String("tenant", "", "tenant id")
	key := fs.String("key", "", "tenant API key")
	secret := fs.String("slack-secret", "", "tenant Slack signing secret (omit to skip Slack)")
	n := fs.Int("n", 200, "items per source")
	seed := fs.Uint64("seed", 1, "generator seed")
	fs.Parse(args)
	if *tn == "" || *key == "" {
		return fmt.Errorf("--tenant and --key are required")
	}
	c := &demoClient{base: strings.TrimRight(*base, "/"), tenant: *tn, key: *key, http: &http.Client{Timeout: 30 * time.Second}}
	gen := synth.New(*seed, false)
	now := time.Now()

	// ---- Slack
	if *secret != "" {
		var ok, dup int
		ts := func(i int) string { return fmt.Sprintf("%d.%06d", now.Add(-time.Hour).Unix()+int64(i), i%1_000_000) }
		for i := 0; i < *n; i++ {
			ev := map[string]any{"type": "message", "channel": "C-feedback", "user": fmt.Sprintf("U%03d", i%40),
				"text": gen.Next().Text, "ts": ts(i)}
			if err := c.slack(ctx, *secret, fmt.Sprintf("Ev%06d", i), ev); err != nil {
				return err
			}
			ok++
		}
		// Slack retries deliveries; the same event_id must have no further effect.
		if err := c.slack(ctx, *secret, "Ev000000", map[string]any{"type": "message", "channel": "C-feedback", "user": "U000", "text": "dup", "ts": ts(0)}); err != nil {
			return err
		}
		dup++
		// An edit and a delete: versioned by the outer event ts, so later wins.
		edit := map[string]any{"type": "message", "subtype": "message_changed", "channel": "C-feedback", "ts": ts(*n + 1),
			"message": map[string]any{"type": "message", "user": "U001", "ts": ts(1), "text": "EDITED: the export to CSV times out for large workspaces"}}
		if err := c.slack(ctx, *secret, "EvEdit1", edit); err != nil {
			return err
		}
		del := map[string]any{"type": "message", "subtype": "message_deleted", "channel": "C-feedback", "ts": ts(*n + 2), "deleted_ts": ts(2)}
		if err := c.slack(ctx, *secret, "EvDel2", del); err != nil {
			return err
		}
		fmt.Printf("slack: %d messages, 1 duplicate redelivery, 1 edit, 1 delete\n", ok)
	}

	// ---- JSON API
	plans := []string{"free", "pro", "enterprise"}
	var accepted, dupes int
	for i := 0; i < *n; i++ {
		it := gen.Next()
		body := map[string]any{
			"external_id": fmt.Sprintf("ticket-%05d", i), "version": 1, "text": it.Text, "author": fmt.Sprintf("user%d@example.com", i%50),
			"created_at": now.Add(-time.Duration(i) * time.Minute).UTC().Format(time.RFC3339),
			"attrs":      map[string]any{"plan": plans[i%3], "mrr": 49 * (i%3 + 1) * 10, "churn_risk": i%7 == 0},
		}
		code, err := c.post(ctx, "/feedback", "application/json", mustJSON(body), "")
		if err != nil {
			return err
		}
		switch code {
		case 202:
			accepted++
		case 200:
			dupes++
		default:
			return fmt.Errorf("feedback: unexpected HTTP %d", code)
		}
	}
	// Re-send ticket 0 at version 1 (duplicate) and version 2 (an update).
	c.post(ctx, "/feedback", "application/json", mustJSON(map[string]any{"external_id": "ticket-00000", "version": 2,
		"text": "Update: billing charged us twice this month, please refund", "attrs": map[string]any{"plan": "enterprise"}}), "")
	fmt.Printf("json:  %d accepted, %d duplicates, 1 versioned update\n", accepted, dupes)

	// ---- CSV import
	var buf bytes.Buffer
	w := csv.NewWriter(&buf)
	w.Write([]string{"external_id", "text", "updated_at", "region", "seats"})
	for i := 0; i < *n; i++ {
		w.Write([]string{fmt.Sprintf("survey-%05d", i), gen.Next().Text, now.Add(-24 * time.Hour).UTC().Format(time.RFC3339),
			[]string{"emea", "apac", "amer"}[i%3], fmt.Sprint(5 + i%200)})
	}
	w.Flush()
	var sum ingest.ImportSummary
	code, err := c.postDecode(ctx, "/imports?filename=nps.csv", "text/csv", buf.Bytes(), &sum)
	if err != nil {
		return err
	}
	fmt.Printf("csv:   HTTP %d, import #%d %s: %d rows, %d enqueued, %d rejected\n", code, sum.ID, sum.Status, sum.RowsTotal, sum.RowsEnqueued, sum.RowsRejected)

	// ---- read back
	fmt.Println("\nwaiting for apply → classify → project…")
	deadline := time.Now().Add(60 * time.Second)
	var vol map[string]any
	for time.Now().Before(deadline) {
		time.Sleep(2 * time.Second)
		vol = map[string]any{}
		if code, err := c.get(ctx, "/analytics/volume?interval=day", &vol); err == nil && code == 200 && total(vol) >= 3**n-1 {
			break
		}
	}
	pretty("volume by category", vol)
	var sent map[string]any
	c.get(ctx, "/analytics/sentiment?interval=day&attr.plan=enterprise", &sent)
	pretty("sentiment, plan=enterprise", sent)
	var usage map[string]any
	c.get(ctx, "/usage", &usage)
	pretty("LLM usage", usage)
	return nil
}

func total(v map[string]any) int {
	rows, _ := v["series"].([]any)
	n := 0
	for _, r := range rows {
		m, _ := r.(map[string]any)
		if c, ok := m["count"].(float64); ok {
			n += int(c)
		}
	}
	return n
}

func pretty(title string, v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	if len(b) > 2500 {
		b = append(b[:2500], []byte("\n  …")...)
	}
	fmt.Printf("\n== %s\n%s\n", title, b)
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

type demoClient struct {
	base, tenant, key string
	http              *http.Client
}

func (c *demoClient) url(path string) string {
	return c.base + "/v1/tenants/" + url.PathEscape(c.tenant) + path
}

func (c *demoClient) slack(ctx context.Context, secret, eventID string, ev map[string]any) error {
	body := mustJSON(map[string]any{"type": "event_callback", "team_id": "T-demo", "event_id": eventID,
		"event_time": time.Now().Unix(), "event": ev})
	req, _ := http.NewRequestWithContext(ctx, "POST", c.url("/slack/events"), bytes.NewReader(body))
	for k, v := range ingest.SignSlack(secret, body, time.Now()) {
		req.Header[k] = v
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("slack event %s: HTTP %d", eventID, resp.StatusCode)
	}
	return nil
}

func (c *demoClient) post(ctx context.Context, path, ctype string, body []byte, idem string) (int, error) {
	return c.postDecode(ctx, path, ctype, body, nil)
}

func (c *demoClient) postDecode(ctx context.Context, path, ctype string, body []byte, out any) (int, error) {
	req, _ := http.NewRequestWithContext(ctx, "POST", c.url(path), bytes.NewReader(body))
	req.Header.Set("Content-Type", ctype)
	req.Header.Set("Authorization", "Bearer "+c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if out != nil {
		json.NewDecoder(resp.Body).Decode(out)
	} else {
		io.Copy(io.Discard, resp.Body)
	}
	return resp.StatusCode, nil
}

func (c *demoClient) get(ctx context.Context, path string, out any) (int, error) {
	req, _ := http.NewRequestWithContext(ctx, "GET", c.url(path), nil)
	req.Header.Set("Authorization", "Bearer "+c.key)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, json.NewDecoder(resp.Body).Decode(out)
}
