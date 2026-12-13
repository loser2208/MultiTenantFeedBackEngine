// Package query serves read APIs: record lookups from Postgres (read-your-writes) and
// analytics from ClickHouse (eventually consistent, see the freshness metric).
package query

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/ingest"
	"tributary/internal/tenant"
)

type Handler struct {
	Pool    *pgxpool.Pool
	CH      driver.Conn // nil → analytics endpoints return 503
	Tenants *tenant.Store
}

func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/tenants/{tenant}/records/{id}", h.record)
	mux.HandleFunc("GET /v1/tenants/{tenant}/feedback", h.list)
	mux.HandleFunc("GET /v1/tenants/{tenant}/analytics/volume", h.volume)
	mux.HandleFunc("GET /v1/tenants/{tenant}/analytics/sentiment", h.sentiment)
	mux.HandleFunc("GET /v1/tenants/{tenant}/analytics/rising", h.rising)
	mux.HandleFunc("GET /v1/tenants/{tenant}/usage", h.usage)
}

// ---------------------------------------------------------------- Postgres

// Record is the source-of-truth view of one record.
type Record struct {
	RecordID        string             `json:"record_id"`
	Source          string             `json:"source"`
	ExternalID      string             `json:"external_id"`
	Version         string             `json:"version"`
	Deleted         bool               `json:"deleted"`
	Text            string             `json:"text"`
	Author          string             `json:"author"`
	CreatedAt       time.Time          `json:"created_at"`
	AttrsS          map[string]string  `json:"attrs_s"`
	AttrsN          map[string]float64 `json:"attrs_n"`
	AttrsB          map[string]bool    `json:"attrs_b"`
	Category        string             `json:"category,omitempty"`
	Sentiment       string             `json:"sentiment,omitempty"`
	Confidence      float32            `json:"confidence,omitempty"`
	TaxonomyVersion int                `json:"taxonomy_version,omitempty"`
	ClassifyState   string             `json:"classify_state"`
	RowRev          int64              `json:"row_rev"`
	Projected       bool               `json:"projected"`
}

func (h *Handler) record(w http.ResponseWriter, r *http.Request) {
	t, ok := ingest.Authenticate(w, r, h.Tenants)
	if !ok {
		return
	}
	var rec Record
	var vts, vtb int64
	var dirty bool
	err := h.Pool.QueryRow(r.Context(), `
		SELECT r.record_id, r.source, r.external_id, r.v_ts, r.v_tb, r.deleted, r.text, r.author, r.created_at,
		       r.attrs_s, r.attrs_n, r.attrs_b, r.category, r.sentiment, r.confidence, r.class_taxonomy_version,
		       s.classify_state, s.row_rev, s.dirty
		FROM records r JOIN record_sync s USING (tenant_id, record_id)
		WHERE r.tenant_id = $1 AND r.record_id = $2`, t.ID, r.PathValue("id")).Scan(
		&rec.RecordID, &rec.Source, &rec.ExternalID, &vts, &vtb, &rec.Deleted, &rec.Text, &rec.Author, &rec.CreatedAt,
		&rec.AttrsS, &rec.AttrsN, &rec.AttrsB, &rec.Category, &rec.Sentiment, &rec.Confidence, &rec.TaxonomyVersion,
		&rec.ClassifyState, &rec.RowRev, &dirty)
	if errors.Is(err, pgx.ErrNoRows) {
		ingest.HTTPError(w, http.StatusNotFound, "no such record")
		return
	}
	if err != nil {
		ingest.HTTPError(w, http.StatusInternalServerError, "lookup failed")
		return
	}
	rec.Version = fmt.Sprintf("%d.%d", vts, vtb)
	rec.Projected = !dirty
	ingest.WriteJSON(w, http.StatusOK, rec)
}

func (h *Handler) usage(w http.ResponseWriter, r *http.Request) {
	t, ok := ingest.Authenticate(w, r, h.Tenants)
	if !ok {
		return
	}
	rows, err := h.Pool.Query(r.Context(), `
		SELECT day::text, model, calls, items, tokens_in, tokens_out, cost_usd::float8
		FROM llm_ledger WHERE tenant_id = $1 ORDER BY day DESC, model LIMIT 90`, t.ID)
	if err != nil {
		ingest.HTTPError(w, http.StatusInternalServerError, "query failed")
		return
	}
	type day struct {
		Day       string  `json:"day"`
		Model     string  `json:"model"`
		Calls     int     `json:"calls"`
		Items     int     `json:"items"`
		TokensIn  int64   `json:"tokens_in"`
		TokensOut int64   `json:"tokens_out"`
		CostUSD   float64 `json:"cost_usd"`
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (day, error) {
		var d day
		return d, r.Scan(&d.Day, &d.Model, &d.Calls, &d.Items, &d.TokensIn, &d.TokensOut, &d.CostUSD)
	})
	if err != nil {
		ingest.HTTPError(w, http.StatusInternalServerError, "query failed")
		return
	}
	var budget struct {
		Limit, Spent, Reserved *float64
	}
	h.Pool.QueryRow(r.Context(), `SELECT limit_usd::float8, spent_usd::float8, reserved_usd::float8 FROM tenant_budget WHERE tenant_id = $1`, t.ID).
		Scan(&budget.Limit, &budget.Spent, &budget.Reserved)
	ingest.WriteJSON(w, http.StatusOK, map[string]any{"days": out, "budget_usd": budget.Limit, "spent_usd": budget.Spent, "reserved_usd": budget.Reserved})
}

// ---------------------------------------------------------------- ClickHouse
//
// All analytics read `feedback FINAL`: the query-time merge guarantees each record is counted
// once at its latest row_rev, and deleted records vanish. FINAL costs a merge at read time;
// docs/adr/006 compares it with argMax and with the alternative of relying on background merges.

// filter is a parsed WHERE clause with named parameters (never string-interpolated values).
type filter struct {
	where []string
	args  []any
}

func (f *filter) add(clause string, args ...any) {
	f.where = append(f.where, clause)
	f.args = append(f.args, args...)
}

func (f *filter) sql() string { return strings.Join(f.where, " AND ") }

// parseFilter reads common query params:
//
//	from, to         RFC 3339 or YYYY-MM-DD (default: last 30 days)
//	category, sentiment, source
//	attr.<key>=<v>   string attribute equals      (attrs_s)
//	num.<key>.gte / num.<key>.lte                  (attrs_n)
//	bool.<key>=true|false                          (attrs_b)
func parseFilter(tenantID string, r *http.Request) (*filter, time.Time, time.Time, error) {
	q := r.URL.Query()
	to := time.Now().UTC()
	from := to.AddDate(0, 0, -30)
	var err error
	if v := q.Get("from"); v != "" {
		if from, err = parseDay(v); err != nil {
			return nil, from, to, fmt.Errorf("from: %w", err)
		}
	}
	if v := q.Get("to"); v != "" {
		if to, err = parseDay(v); err != nil {
			return nil, from, to, fmt.Errorf("to: %w", err)
		}
	}
	f := &filter{}
	f.add("tenant_id = {tenant:String}", driver.NamedValue{Name: "tenant", Value: tenantID})
	f.add("created_at >= {from:DateTime64(6, 'UTC')} AND created_at < {to:DateTime64(6, 'UTC')}",
		driver.NamedValue{Name: "from", Value: from}, driver.NamedValue{Name: "to", Value: to})
	f.add("is_deleted = 0")
	for _, col := range []string{"category", "sentiment", "source"} {
		if v := q.Get(col); v != "" {
			f.add(fmt.Sprintf("%s = {%s:String}", col, col), driver.NamedValue{Name: col, Value: v})
		}
	}
	i := 0
	for key, vals := range q {
		p := fmt.Sprintf("p%d", i)
		switch {
		case strings.HasPrefix(key, "attr."):
			f.add(fmt.Sprintf("attrs_s[{%sk:String}] = {%sv:String}", p, p),
				driver.NamedValue{Name: p + "k", Value: strings.TrimPrefix(key, "attr.")},
				driver.NamedValue{Name: p + "v", Value: vals[0]})
		case strings.HasPrefix(key, "num.") && (strings.HasSuffix(key, ".gte") || strings.HasSuffix(key, ".lte")):
			k := strings.TrimSuffix(strings.TrimSuffix(strings.TrimPrefix(key, "num."), ".gte"), ".lte")
			n, err := strconv.ParseFloat(vals[0], 64)
			if err != nil {
				return nil, from, to, fmt.Errorf("%s: not a number", key)
			}
			op := ">="
			if strings.HasSuffix(key, ".lte") {
				op = "<="
			}
			f.add(fmt.Sprintf("mapContains(attrs_n, {%sk:String}) AND attrs_n[{%sk:String}] %s {%sv:Float64}", p, p, op, p),
				driver.NamedValue{Name: p + "k", Value: k}, driver.NamedValue{Name: p + "v", Value: n})
		case strings.HasPrefix(key, "bool."):
			b := uint8(0)
			if vals[0] == "true" {
				b = 1
			}
			f.add(fmt.Sprintf("mapContains(attrs_b, {%sk:String}) AND attrs_b[{%sk:String}] = {%sv:UInt8}", p, p, p),
				driver.NamedValue{Name: p + "k", Value: strings.TrimPrefix(key, "bool.")}, driver.NamedValue{Name: p + "v", Value: b})
		default:
			continue
		}
		i++
	}
	return f, from, to, nil
}

func parseDay(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t.UTC(), nil
	}
	return time.Parse("2006-01-02", s)
}

func interval(r *http.Request) (string, error) {
	switch r.URL.Query().Get("interval") {
	case "", "day":
		return "toStartOfDay(created_at)", nil
	case "week":
		return "toMonday(created_at)", nil
	case "hour":
		return "toStartOfHour(created_at)", nil
	case "month":
		return "toStartOfMonth(created_at)", nil
	}
	return "", errors.New("interval must be hour, day, week or month")
}

func (h *Handler) analytics(w http.ResponseWriter, r *http.Request) (*tenant.Tenant, *filter, time.Time, time.Time, bool) {
	t, ok := ingest.Authenticate(w, r, h.Tenants)
	if !ok {
		return nil, nil, time.Time{}, time.Time{}, false
	}
	if h.CH == nil {
		ingest.HTTPError(w, http.StatusServiceUnavailable, "analytics store not configured")
		return nil, nil, time.Time{}, time.Time{}, false
	}
	f, from, to, err := parseFilter(t.ID, r)
	if err != nil {
		ingest.HTTPError(w, http.StatusBadRequest, err.Error())
		return nil, nil, time.Time{}, time.Time{}, false
	}
	return t, f, from, to, true
}

func (h *Handler) volume(w http.ResponseWriter, r *http.Request) {
	_, f, _, _, ok := h.analytics(w, r)
	if !ok {
		return
	}
	bucket, err := interval(r)
	if err != nil {
		ingest.HTTPError(w, http.StatusBadRequest, err.Error())
		return
	}
	type point struct {
		Bucket   time.Time `json:"bucket"`
		Category string    `json:"category"`
		Count    uint64    `json:"count"`
	}
	var out []point
	out, err = collect(r.Context(), h.CH, fmt.Sprintf(`
		SELECT %s AS bucket, category, count() AS n
		FROM feedback FINAL WHERE %s
		GROUP BY bucket, category ORDER BY bucket, n DESC`, bucket, f.sql()), f.args,
		func(rows driver.Rows) (point, error) {
			var p point
			return p, rows.Scan(&p.Bucket, &p.Category, &p.Count)
		})
	if err != nil {
		ingest.HTTPError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ingest.WriteJSON(w, http.StatusOK, map[string]any{"series": out})
}

func (h *Handler) sentiment(w http.ResponseWriter, r *http.Request) {
	_, f, _, _, ok := h.analytics(w, r)
	if !ok {
		return
	}
	bucket, err := interval(r)
	if err != nil {
		ingest.HTTPError(w, http.StatusBadRequest, err.Error())
		return
	}
	type point struct {
		Bucket   time.Time `json:"bucket"`
		Positive uint64    `json:"positive"`
		Neutral  uint64    `json:"neutral"`
		Negative uint64    `json:"negative"`
		Net      float64   `json:"net_sentiment"` // (pos - neg) / classified, in [-1, 1]
	}
	var out []point
	out, err = collect(r.Context(), h.CH, fmt.Sprintf(`
		SELECT %s AS bucket, countIf(sentiment = 'positive') AS pos, countIf(sentiment = 'neutral') AS neu,
		       countIf(sentiment = 'negative') AS neg,
		       if(pos + neu + neg = 0, 0, (pos - neg) / (pos + neu + neg)) AS net
		FROM feedback FINAL WHERE %s
		GROUP BY bucket ORDER BY bucket`, bucket, f.sql()), f.args,
		func(rows driver.Rows) (point, error) {
			var p point
			return p, rows.Scan(&p.Bucket, &p.Positive, &p.Neutral, &p.Negative, &p.Net)
		})
	if err != nil {
		ingest.HTTPError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ingest.WriteJSON(w, http.StatusOK, map[string]any{"series": out})
}

// rising compares each category's volume in the last `window` with the window before it.
func (h *Handler) rising(w http.ResponseWriter, r *http.Request) {
	t, ok := ingest.Authenticate(w, r, h.Tenants)
	if !ok {
		return
	}
	if h.CH == nil {
		ingest.HTTPError(w, http.StatusServiceUnavailable, "analytics store not configured")
		return
	}
	window, err := time.ParseDuration(r.URL.Query().Get("window"))
	if err != nil || window <= 0 {
		window = 7 * 24 * time.Hour
	}
	end := time.Now().UTC()
	if v := r.URL.Query().Get("to"); v != "" {
		if end, err = parseDay(v); err != nil {
			ingest.HTTPError(w, http.StatusBadRequest, "to: "+err.Error())
			return
		}
	}
	mid, start := end.Add(-window), end.Add(-2*window)
	type row struct {
		Category string  `json:"category"`
		Current  uint64  `json:"current"`
		Previous uint64  `json:"previous"`
		Delta    int64   `json:"delta"`
		Growth   float64 `json:"growth"` // (current+1)/(previous+1): smoothed, so new categories don't divide by zero
	}
	var out []row
	out, err = collect(r.Context(), h.CH, `
		SELECT category,
		       countIf(created_at >= {mid:DateTime64(6, 'UTC')}) AS cur,
		       countIf(created_at <  {mid:DateTime64(6, 'UTC')}) AS prev,
		       toInt64(cur) - toInt64(prev) AS delta,
		       (cur + 1) / (prev + 1) AS growth
		FROM feedback FINAL
		WHERE tenant_id = {tenant:String} AND is_deleted = 0 AND category != ''
		  AND created_at >= {start:DateTime64(6, 'UTC')} AND created_at < {end:DateTime64(6, 'UTC')}
		GROUP BY category ORDER BY delta DESC, growth DESC LIMIT 20`,
		[]any{driver.NamedValue{Name: "tenant", Value: t.ID}, driver.NamedValue{Name: "mid", Value: mid},
			driver.NamedValue{Name: "start", Value: start}, driver.NamedValue{Name: "end", Value: end}},
		func(rows driver.Rows) (row, error) {
			var x row
			return x, rows.Scan(&x.Category, &x.Current, &x.Previous, &x.Delta, &x.Growth)
		})
	if err != nil {
		ingest.HTTPError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ingest.WriteJSON(w, http.StatusOK, map[string]any{"window": window.String(), "end": end, "categories": out})
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request) {
	_, f, _, _, ok := h.analytics(w, r)
	if !ok {
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	if limit <= 0 || limit > 500 {
		limit = 50
	}
	type item struct {
		RecordID  string             `json:"record_id"`
		CreatedAt time.Time          `json:"created_at"`
		Source    string             `json:"source"`
		Text      string             `json:"text"`
		Category  string             `json:"category"`
		Sentiment string             `json:"sentiment"`
		AttrsS    map[string]string  `json:"attrs_s"`
		AttrsN    map[string]float64 `json:"attrs_n"`
	}
	var out []item
	out, err := collect(r.Context(), h.CH, fmt.Sprintf(`
		SELECT record_id, created_at, source, text, category, sentiment, attrs_s, attrs_n
		FROM feedback FINAL WHERE %s ORDER BY created_at DESC LIMIT %d`, f.sql(), limit), f.args,
		func(rows driver.Rows) (item, error) {
			var x item
			return x, rows.Scan(&x.RecordID, &x.CreatedAt, &x.Source, &x.Text, &x.Category, &x.Sentiment, &x.AttrsS, &x.AttrsN)
		})
	if err != nil {
		ingest.HTTPError(w, http.StatusInternalServerError, err.Error())
		return
	}
	ingest.WriteJSON(w, http.StatusOK, map[string]any{"items": out})
}

func collect[T any](ctx context.Context, ch driver.Conn, sql string, args []any, scan func(driver.Rows) (T, error)) ([]T, error) {
	rows, err := ch.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []T{}
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
