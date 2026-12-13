package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"tributary/internal/model"
	"tributary/internal/obs"
	"tributary/internal/tenant"
)

const (
	maxEventBody  = 1 << 20   // 1 MiB
	maxImportBody = 256 << 20 // 256 MiB
	importChunk   = 1000
)

// Handler serves the ingest endpoints.
type Handler struct {
	Ingestor *Ingestor
	Tenants  *tenant.Store
	Limiter  *Limiter
	Metrics  *obs.Metrics
	Log      *slog.Logger
	// Shed reports whether non-Slack ingest should be refused because the pipeline is
	// overloaded (oldest realtime message too old). nil = never shed.
	Shed func() bool
	Now  func() time.Time
}

// Register mounts the routes.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/tenants/{tenant}/slack/events", h.slack)
	mux.HandleFunc("POST /v1/tenants/{tenant}/feedback", h.feedback)
	mux.HandleFunc("POST /v1/tenants/{tenant}/imports", h.importCSV)
	mux.HandleFunc("GET /v1/tenants/{tenant}/imports/{id}", h.getImport)
}

func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

func (h *Handler) observe(src model.Source, outcome string, start time.Time) {
	if h.Metrics != nil {
		h.Metrics.IngestEvents.WithLabelValues(string(src), outcome).Inc()
		h.Metrics.IngestLatency.WithLabelValues(string(src)).Observe(time.Since(start).Seconds())
	}
}

// ---------------------------------------------------------------- Slack

func (h *Handler) slack(w http.ResponseWriter, r *http.Request) {
	start := h.now()
	t, err := h.Tenants.Get(r.Context(), r.PathValue("tenant"))
	if err != nil || t.SlackSigningSecret == "" {
		httpError(w, http.StatusNotFound, "unknown tenant or Slack not configured")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxEventBody))
	if err != nil {
		httpError(w, http.StatusBadRequest, "read body")
		return
	}
	if err := VerifySlackSignature(t.SlackSigningSecret, r.Header, body, start); err != nil {
		h.observe(model.SourceSlack, "rejected", start)
		httpError(w, http.StatusUnauthorized, err.Error())
		return
	}
	res, err := ParseSlack(t.ID, body, start)
	if err != nil {
		// A malformed but authentic event will never parse: acknowledge it so Slack stops
		// retrying, and count it. (Returning 4xx would only cause retries.)
		h.observe(model.SourceSlack, "rejected", start)
		h.Log.Warn("slack event rejected", "tenant", t.ID, "err", err)
		w.WriteHeader(http.StatusOK)
		return
	}
	switch {
	case res.Challenge != "":
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, res.Challenge)
		return
	case res.Event == nil:
		h.observe(model.SourceSlack, "ignored", start)
		w.WriteHeader(http.StatusOK)
		return
	}
	// Slack is always admitted (no token bucket, no shedding): see Limiter.
	out, err := h.Ingestor.One(r.Context(), res.Event, "")
	if err != nil {
		h.Log.Error("slack ingest failed", "tenant", t.ID, "err", err)
		httpError(w, http.StatusServiceUnavailable, "temporarily unavailable") // Slack will retry
		return
	}
	h.observe(model.SourceSlack, string(out), start)
	w.WriteHeader(http.StatusOK)
}

// ---------------------------------------------------------------- generic JSON

func (h *Handler) feedback(w http.ResponseWriter, r *http.Request) {
	start := h.now()
	t, ok := h.auth(w, r)
	if !ok || !h.admit(w, t) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxEventBody))
	if err != nil {
		httpError(w, http.StatusBadRequest, "read body")
		return
	}
	ev, bodyHash, err := ParseJSON(t.ID, body, r.Header.Get("Idempotency-Key"), start)
	if err != nil {
		h.observe(model.SourceGeneric, "rejected", start)
		httpError(w, http.StatusBadRequest, err.Error())
		return
	}
	out, err := h.Ingestor.One(r.Context(), ev, bodyHash)
	switch {
	case errors.Is(err, ErrConflict):
		h.observe(model.SourceGeneric, "conflict", start)
		httpError(w, http.StatusUnprocessableEntity, err.Error())
		return
	case err != nil:
		h.Log.Error("ingest failed", "tenant", t.ID, "err", err)
		httpError(w, http.StatusInternalServerError, "ingest failed")
		return
	}
	h.observe(model.SourceGeneric, string(out), start)
	status := http.StatusAccepted
	if out == Duplicate {
		status = http.StatusOK
	}
	writeJSON(w, status, map[string]any{"record_id": ev.RecordID(), "result": out})
}

// ---------------------------------------------------------------- CSV import

// ImportSummary is the job record returned for an import.
type ImportSummary struct {
	ID            int64     `json:"id"`
	Status        string    `json:"status"`
	FileSHA       string    `json:"file_sha256"`
	RowsTotal     int       `json:"rows_total"`
	RowsEnqueued  int       `json:"rows_enqueued"`
	RowsDuplicate int       `json:"rows_duplicate"`
	RowsRejected  int       `json:"rows_rejected"`
	FirstError    string    `json:"first_error,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
}

func (h *Handler) importCSV(w http.ResponseWriter, r *http.Request) {
	start := h.now()
	t, ok := h.auth(w, r)
	if !ok || !h.admit(w, t) {
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxImportBody+1))
	if err != nil {
		httpError(w, http.StatusBadRequest, "read body")
		return
	}
	if len(body) > maxImportBody {
		httpError(w, http.StatusRequestEntityTooLarge, "import larger than 256 MiB")
		return
	}
	sum, err := h.RunImport(r.Context(), t.ID, r.URL.Query().Get("filename"), r.URL.Query().Get("version_from"), body, start)
	if err != nil {
		var ue userError
		if errors.As(err, &ue) {
			httpError(w, http.StatusBadRequest, err.Error())
			return
		}
		h.Log.Error("import failed", "tenant", t.ID, "err", err)
		httpError(w, http.StatusInternalServerError, "import failed")
		return
	}
	writeJSON(w, http.StatusOK, sum)
}

type userError struct{ error }

// RunImport ingests a CSV file. Re-uploading the same bytes returns the existing job; an
// import that crashed midway is resumed (row delivery keys make re-processing a no-op).
func (h *Handler) RunImport(ctx context.Context, tenantID, filename, versionFrom string, body []byte, now time.Time) (*ImportSummary, error) {
	digest := sha256.Sum256(body)
	fileSHA := hex.EncodeToString(digest[:])
	if versionFrom == "" {
		versionFrom = VersionFromColumn
	}
	pool := h.Ingestor.Pool
	var id int64
	var status string
	var createdAt time.Time
	err := pool.QueryRow(ctx, `
		INSERT INTO imports (tenant_id, file_sha, filename, version_from) VALUES ($1, $2, $3, $4)
		ON CONFLICT (tenant_id, file_sha) DO UPDATE SET filename = imports.filename
		RETURNING id, status, created_at`, tenantID, fileSHA, filename, versionFrom).Scan(&id, &status, &createdAt)
	if err != nil {
		return nil, err
	}
	if status == "done" {
		return h.loadImport(ctx, tenantID, id)
	}
	// Version-from-import uses the job's creation time, so a resumed import produces the
	// same versions (and delivery keys) as the first attempt.
	rd, err := NewCSVReader(bytes.NewReader(body), tenantID, fileSHA, versionFrom, createdAt.UTC())
	if err != nil {
		pool.Exec(ctx, `UPDATE imports SET status = 'failed', first_error = $2, finished_at = now() WHERE id = $1`, id, err.Error())
		return nil, userError{err}
	}
	var total, enq, dup, rej int
	firstErr := ""
	chunk := make([]*model.FeedbackEvent, 0, importChunk)
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		var e, d int
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			var err error
			e, d, err = h.Ingestor.Batch(ctx, tx, chunk)
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `UPDATE imports SET rows_enqueued = rows_enqueued + $2 WHERE id = $1`, id, e)
			return err
		})
		if err != nil {
			return err
		}
		enq, dup = enq+e, dup+d
		chunk = chunk[:0]
		return nil
	}
	for {
		row, err := rd.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		total++
		if row.Err != nil {
			rej++
			if firstErr == "" {
				firstErr = fmt.Sprintf("line %d: %v", row.Line, row.Err)
			}
			continue
		}
		chunk = append(chunk, row.Event)
		if len(chunk) == importChunk {
			if err := flush(); err != nil {
				return nil, err
			}
		}
	}
	if err := flush(); err != nil {
		return nil, err
	}
	if h.Metrics != nil {
		h.Metrics.IngestEvents.WithLabelValues("csv", "enqueued").Add(float64(enq))
		h.Metrics.IngestEvents.WithLabelValues("csv", "duplicate").Add(float64(dup))
		h.Metrics.IngestEvents.WithLabelValues("csv", "rejected").Add(float64(rej))
	}
	_, err = pool.Exec(ctx, `
		UPDATE imports SET status = 'done', rows_total = $2, rows_rejected = $3,
		       -- On a resumed import, rows enqueued by the earlier attempt come back as inbox
		       -- duplicates this time, so derive duplicates from the cumulative counters.
		       rows_duplicate = GREATEST($2 - rows_enqueued - $3, 0),
		       first_error = $4, finished_at = now()
		WHERE id = $1`, id, total, rej, firstErr)
	if err != nil {
		return nil, err
	}
	return h.loadImport(ctx, tenantID, id)
}

func (h *Handler) getImport(w http.ResponseWriter, r *http.Request) {
	t, ok := h.auth(w, r)
	if !ok {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		httpError(w, http.StatusBadRequest, "bad id")
		return
	}
	sum, err := h.loadImport(r.Context(), t.ID, id)
	if errors.Is(err, pgx.ErrNoRows) {
		httpError(w, http.StatusNotFound, "no such import")
		return
	}
	if err != nil {
		httpError(w, http.StatusInternalServerError, "lookup failed")
		return
	}
	writeJSON(w, http.StatusOK, sum)
}

func (h *Handler) loadImport(ctx context.Context, tenantID string, id int64) (*ImportSummary, error) {
	s := &ImportSummary{}
	err := h.Ingestor.Pool.QueryRow(ctx, `
		SELECT id, status, file_sha, rows_total, rows_enqueued, rows_duplicate, rows_rejected, first_error, created_at
		FROM imports WHERE tenant_id = $1 AND id = $2`, tenantID, id).Scan(&s.ID, &s.Status, &s.FileSHA,
		&s.RowsTotal, &s.RowsEnqueued, &s.RowsDuplicate, &s.RowsRejected, &s.FirstError, &s.CreatedAt)
	return s, err
}

// ---------------------------------------------------------------- shared

// auth checks "Authorization: Bearer <key>" against the tenant in the path.
func (h *Handler) auth(w http.ResponseWriter, r *http.Request) (*tenant.Tenant, bool) {
	return Authenticate(w, r, h.Tenants)
}

// Authenticate is shared with the query API.
func Authenticate(w http.ResponseWriter, r *http.Request, ts *tenant.Store) (*tenant.Tenant, bool) {
	key, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || key == "" {
		httpError(w, http.StatusUnauthorized, "missing bearer token")
		return nil, false
	}
	t, err := ts.Get(r.Context(), r.PathValue("tenant"))
	if err != nil || !t.CheckKey(key) {
		// Same response for unknown tenant and wrong key: don't leak which tenants exist.
		httpError(w, http.StatusUnauthorized, "invalid credentials")
		return nil, false
	}
	return t, true
}

func (h *Handler) admit(w http.ResponseWriter, t *tenant.Tenant) bool {
	if h.Shed != nil && h.Shed() {
		if h.Metrics != nil {
			h.Metrics.AdmissionDrops.WithLabelValues(t.ID, "shed").Inc()
		}
		w.Header().Set("Retry-After", "30")
		httpError(w, http.StatusServiceUnavailable, "pipeline overloaded; retry later")
		return false
	}
	if h.Limiter == nil {
		return true
	}
	ok, wait := h.Limiter.Allow(t.ID, t.IngestRPS, t.IngestBurst)
	if !ok {
		if h.Metrics != nil {
			h.Metrics.AdmissionDrops.WithLabelValues(t.ID, "rate_limited").Inc()
		}
		w.Header().Set("Retry-After", strconv.Itoa(int(wait.Seconds())+1))
		httpError(w, http.StatusTooManyRequests, "rate limit exceeded")
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func httpError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// WriteJSON and HTTPError are exported for the query API.
var (
	WriteJSON = writeJSON
	HTTPError = httpError
)
