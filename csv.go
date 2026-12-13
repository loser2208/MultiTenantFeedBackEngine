package ingest

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"tributary/internal/model"
)

// CSV import.
//
// Required columns: external_id, text. Optional: author, created_at, updated_at, deleted.
// Every other column becomes a dynamic attribute with inferred type (model.AttrFromString).
//
// Versioning: a row's version is its updated_at. Without that column the import is rejected
// unless VersionFrom == "import", in which case every row is versioned at the import start
// time — documented hazard: re-uploading an OLD export later overwrites newer data.
// Delivery key: <file sha256>:<row number>, so retrying the same file is a no-op (I1).

const (
	VersionFromColumn = "updated_at"
	VersionFromImport = "import"
)

var reserved = map[string]bool{"external_id": true, "text": true, "author": true, "created_at": true, "updated_at": true, "deleted": true}

// CSVRow is a parsed row, or the reason it was rejected.
type CSVRow struct {
	Line  int
	Event *model.FeedbackEvent
	Err   error
}

// CSVReader streams rows from an import.
type CSVReader struct {
	r           *csv.Reader
	cols        []string
	idx         map[string]int
	tenant      string
	fileSHA     string
	versionFrom string
	importedAt  time.Time
	line        int
}

func NewCSVReader(r io.Reader, tenant, fileSHA, versionFrom string, importedAt time.Time) (*CSVReader, error) {
	cr := csv.NewReader(r)
	cr.FieldsPerRecord = -1
	cr.ReuseRecord = false
	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}
	idx := map[string]int{}
	for i, h := range header {
		h = strings.ToLower(strings.TrimSpace(strings.TrimPrefix(h, "\ufeff")))
		header[i] = h
		idx[h] = i
	}
	for _, need := range []string{"external_id", "text"} {
		if _, ok := idx[need]; !ok {
			return nil, fmt.Errorf("missing required column %q", need)
		}
	}
	if versionFrom == "" {
		versionFrom = VersionFromColumn
	}
	switch versionFrom {
	case VersionFromColumn:
		if _, ok := idx["updated_at"]; !ok {
			return nil, errors.New(`no updated_at column: add one, or pass version_from=import (re-uploading an older export will then overwrite newer data)`)
		}
	case VersionFromImport:
	default:
		return nil, fmt.Errorf("version_from must be %q or %q", VersionFromColumn, VersionFromImport)
	}
	return &CSVReader{r: cr, cols: header, idx: idx, tenant: tenant, fileSHA: fileSHA,
		versionFrom: versionFrom, importedAt: importedAt, line: 1}, nil
}

// Next returns the next row; io.EOF at the end.
func (c *CSVReader) Next() (CSVRow, error) {
	rec, err := c.r.Read()
	c.line++
	if err == io.EOF {
		return CSVRow{}, io.EOF
	}
	if err != nil {
		var pe *csv.ParseError
		if errors.As(err, &pe) {
			return CSVRow{Line: c.line, Err: err}, nil
		}
		return CSVRow{}, err
	}
	get := func(col string) string {
		if i, ok := c.idx[col]; ok && i < len(rec) {
			return strings.TrimSpace(rec[i])
		}
		return ""
	}
	row := CSVRow{Line: c.line}
	ev := &model.FeedbackEvent{
		TenantID: c.tenant, Source: model.SourceCSV, ExternalID: get("external_id"),
		DeliveryID: c.fileSHA + ":" + strconv.Itoa(c.line), Text: get("text"), Author: get("author"),
		ReceivedAt: c.importedAt, Attrs: map[string]model.AttrValue{},
	}
	if d := strings.ToLower(get("deleted")); d == "true" || d == "1" || d == "yes" {
		ev.Deleted = true
	}
	var vts time.Time
	if c.versionFrom == VersionFromImport {
		vts = c.importedAt
	} else if vts, err = parseTime(get("updated_at")); err != nil {
		row.Err = fmt.Errorf("updated_at: %w", err)
		return row, nil
	}
	ev.CreatedAt = vts
	if s := get("created_at"); s != "" {
		if ev.CreatedAt, err = parseTime(s); err != nil {
			row.Err = fmt.Errorf("created_at: %w", err)
			return row, nil
		}
	}
	for i, col := range c.cols {
		if reserved[col] || col == "" || i >= len(rec) || rec[i] == "" {
			continue
		}
		ev.Attrs[col] = model.AttrFromString(strings.TrimSpace(rec[i]))
	}
	ev.Version = model.Version{TS: vts.UnixMicro(), TB: fnv64(strings.Join(rec, "\x1f"))}
	ev.CreatedAt = ev.CreatedAt.UTC()
	if err := ev.Validate(); err != nil {
		row.Err = err
		return row, nil
	}
	row.Event = ev
	return row, nil
}

// parseTime accepts RFC 3339, "2006-01-02 15:04:05", a date, or a unix epoch in seconds,
// milliseconds or microseconds (detected by magnitude). Results outside 1990..now+1y are
// rejected: a wrong unit would otherwise become a version far in the future, and every
// later, correct update would be discarded as stale.
func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, errors.New("empty")
	}
	var t time.Time
	parsed := false
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02 15:04:05", "2006-01-02"} {
		if v, err := time.Parse(layout, s); err == nil {
			t, parsed = v.UTC(), true
			break
		}
	}
	if !parsed {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n <= 0 {
			return time.Time{}, fmt.Errorf("unrecognised time %q", s)
		}
		switch {
		case n >= 1e14: // microseconds
			t = time.UnixMicro(n).UTC()
		case n >= 1e11: // milliseconds
			t = time.UnixMilli(n).UTC()
		default:
			t = time.Unix(n, 0).UTC()
		}
	}
	if t.Before(minPlausible) || t.After(time.Now().AddDate(1, 0, 0)) {
		return time.Time{}, fmt.Errorf("time %q is outside the plausible range (1990 to one year from now)", s)
	}
	return t, nil
}

var minPlausible = time.Date(1990, 1, 1, 0, 0, 0, 0, time.UTC)
