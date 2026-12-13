// Package model holds the canonical, source-independent types that flow through Tributary.
package model

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Source identifies where a piece of feedback came from.
type Source string

const (
	SourceSlack   Source = "slack"
	SourceCSV     Source = "csv"
	SourceGeneric Source = "api"
)

// Version is the tuple every write is ordered by (invariant I2).
// TS is the source's own notion of time in microseconds; TB breaks ties
// deterministically. A deterministic tie-break gives convergence, not "the
// right answer": if the source cannot order two writes, nobody can.
type Version struct {
	TS int64
	TB int64
}

// Less reports whether v orders strictly before o.
func (v Version) Less(o Version) bool {
	if v.TS != o.TS {
		return v.TS < o.TS
	}
	return v.TB < o.TB
}

func (v Version) String() string { return fmt.Sprintf("%d.%d", v.TS, v.TB) }

// AttrValue is a dynamic attribute value: exactly one of S, N, B is meaningful,
// selected by Kind. Values are stored under their *observed* type (invariant I9).
type AttrKind uint8

const (
	AttrString AttrKind = iota + 1
	AttrNumber
	AttrBool
)

func (k AttrKind) String() string {
	switch k {
	case AttrString:
		return "string"
	case AttrNumber:
		return "number"
	case AttrBool:
		return "bool"
	}
	return "unknown"
}

// ParseAttrKind maps a registry type name to an AttrKind.
func ParseAttrKind(s string) (AttrKind, bool) {
	switch strings.ToLower(s) {
	case "string", "s":
		return AttrString, true
	case "number", "n":
		return AttrNumber, true
	case "bool", "b":
		return AttrBool, true
	}
	return 0, false
}

type AttrValue struct {
	Kind AttrKind
	S    string
	N    float64
	B    bool
}

func StringAttr(s string) AttrValue  { return AttrValue{Kind: AttrString, S: s} }
func NumberAttr(n float64) AttrValue { return AttrValue{Kind: AttrNumber, N: n} }
func BoolAttr(b bool) AttrValue      { return AttrValue{Kind: AttrBool, B: b} }

// AttrFromAny converts a decoded JSON value into an AttrValue using its observed type.
func AttrFromAny(v any) (AttrValue, bool) {
	switch t := v.(type) {
	case string:
		return StringAttr(t), true
	case float64:
		return NumberAttr(t), true
	case int:
		return NumberAttr(float64(t)), true
	case int64:
		return NumberAttr(float64(t)), true
	case bool:
		return BoolAttr(t), true
	}
	return AttrValue{}, false
}

// MaxSafeInt is the largest integer a float64 represents exactly (2^53). Integers beyond it
// are stored as strings so IDs are never silently corrupted (I9).
const MaxSafeInt = 1 << 53

// AttrFromString infers a type for a raw string (CSV, where everything is text):
//   - "true"/"false" (any case) → bool
//   - canonical decimal numbers within ±2^53 → number ("007", "1e5", "+3", "12345678901234567890" stay strings)
//   - anything else → string
func AttrFromString(s string) AttrValue {
	switch strings.ToLower(s) {
	case "true":
		return BoolAttr(true)
	case "false":
		return BoolAttr(false)
	}
	if isCanonicalNumber(s) {
		if n, err := strconv.ParseFloat(s, 64); err == nil && n <= MaxSafeInt && n >= -MaxSafeInt {
			return NumberAttr(n)
		}
	}
	return StringAttr(s)
}

// AttrFromJSONNumber keeps integers beyond ±2^53 as strings.
func AttrFromJSONNumber(num string) AttrValue {
	if !strings.ContainsAny(num, ".eE") {
		if i, err := strconv.ParseInt(num, 10, 64); err == nil && i <= MaxSafeInt && i >= -MaxSafeInt {
			return NumberAttr(float64(i))
		}
		return StringAttr(num)
	}
	if f, err := strconv.ParseFloat(num, 64); err == nil {
		return NumberAttr(f)
	}
	return StringAttr(num)
}

func isCanonicalNumber(s string) bool {
	i := 0
	if i < len(s) && s[i] == '-' {
		i++
	}
	if i >= len(s) {
		return false
	}
	if s[i] == '0' {
		i++
	} else if s[i] >= '1' && s[i] <= '9' {
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < len(s) && s[i] == '.' {
		i++
		start := i
		for i < len(s) && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start {
			return false
		}
	}
	return i == len(s)
}

// FeedbackEvent is the canonical event every connector produces and the queue carries.
type FeedbackEvent struct {
	TenantID   string
	Source     Source
	ExternalID string // object key within (tenant, source)
	DeliveryID string // delivery key within (tenant, source) — dedups retries (I1)
	Version    Version
	Deleted    bool
	Text       string
	Author     string
	CreatedAt  time.Time // immutable per object; part of the ClickHouse sort key
	Attrs      map[string]AttrValue
	ReceivedAt time.Time
}

// RecordID is the deterministic id of the object this event writes to.
func (e *FeedbackEvent) RecordID() string { return RecordID(e.TenantID, e.Source, e.ExternalID) }

// GroupID is the queue message group: strict ordering per (tenant, object).
func (e *FeedbackEvent) GroupID() string { return e.TenantID + ":" + e.RecordID() }

// RecordID derives a stable record id from the object key.
func RecordID(tenant string, src Source, externalID string) string {
	h := sha256.Sum256([]byte(tenant + "\x00" + string(src) + "\x00" + externalID))
	return hex.EncodeToString(h[:12])
}

// ContentHash identifies the classifiable content of a record. A classification is only
// valid for the content hash it was computed from (invariant I7).
func ContentHash(text string) string {
	h := sha256.Sum256([]byte(text))
	return hex.EncodeToString(h[:16])
}

// StateHash identifies the full user-visible state (content + attrs + deleted) so that
// redundant writes can be skipped as no-ops.
func StateHash(e *FeedbackEvent) string {
	h := sha256.New()
	fmt.Fprintf(h, "%t\x00%s\x00%s\x00", e.Deleted, e.Text, e.Author)
	keys := make([]string, 0, len(e.Attrs))
	for k := range e.Attrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		v := e.Attrs[k]
		fmt.Fprintf(h, "%s=%d:%s:%g:%t\x00", k, v.Kind, v.S, v.N, v.B)
	}
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// Validate checks structural invariants every connector must uphold.
func (e *FeedbackEvent) Validate() error {
	switch {
	case e.TenantID == "":
		return fmt.Errorf("missing tenant")
	case e.Source == "":
		return fmt.Errorf("missing source")
	case e.ExternalID == "":
		return fmt.Errorf("missing external_id")
	case e.DeliveryID == "":
		return fmt.Errorf("missing delivery_id")
	case e.Version.TS <= 0:
		return fmt.Errorf("missing or non-positive version")
	case !e.Deleted && strings.TrimSpace(e.Text) == "":
		return fmt.Errorf("empty text")
	case e.CreatedAt.IsZero():
		return fmt.Errorf("missing created_at")
	case e.CreatedAt.Year() < 1970 || e.CreatedAt.Year() > 2200:
		// ClickHouse DateTime64 has a bounded range; rejecting here keeps one bad row from
		// becoming a projection-blocking insert failure downstream.
		return fmt.Errorf("created_at %s out of range (1970-2200)", e.CreatedAt.Format(time.RFC3339))
	}
	return nil
}
