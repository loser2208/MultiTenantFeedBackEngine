package ingest

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"tributary/internal/model"
)

// JSONFeedback is the generic API payload. Every request is a FULL SNAPSHOT of the object at
// `version`; partial updates (patches) are deliberately unsupported because a max-version
// guard only converges when every event carries the whole state (I2).
type JSONFeedback struct {
	ExternalID string                     `json:"external_id"`
	Version    json.Number                `json:"version"`
	Text       string                     `json:"text"`
	Author     string                     `json:"author"`
	CreatedAt  string                     `json:"created_at"`
	Deleted    bool                       `json:"deleted"`
	Attrs      map[string]json.RawMessage `json:"attrs"`
}

// ParseJSON decodes and validates a generic API request. The delivery key is the
// Idempotency-Key header if present, otherwise external_id@version (natural idempotency).
// It returns the event and a hash of the body for Idempotency-Key reuse detection.
func ParseJSON(tenant string, body []byte, idemKey string, now time.Time) (*model.FeedbackEvent, string, error) {
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	dec.DisallowUnknownFields()
	var in JSONFeedback
	if err := dec.Decode(&in); err != nil {
		return nil, "", fmt.Errorf("invalid JSON: %w", err)
	}
	if in.ExternalID == "" {
		return nil, "", errors.New("external_id is required")
	}
	ver, err := strconv.ParseInt(string(in.Version), 10, 64)
	if err != nil || ver <= 0 {
		return nil, "", errors.New("version is required: a positive integer that increases with every change to the object")
	}
	created := now
	if in.CreatedAt != "" {
		if created, err = time.Parse(time.RFC3339Nano, in.CreatedAt); err != nil {
			return nil, "", fmt.Errorf("created_at: %w", err)
		}
	}
	attrs := make(map[string]model.AttrValue, len(in.Attrs))
	for k, raw := range in.Attrs {
		v, err := attrFromRaw(raw)
		if err != nil {
			return nil, "", fmt.Errorf("attrs.%s: %w", k, err)
		}
		attrs[k] = v
	}
	delivery := idemKey
	if delivery == "" {
		delivery = in.ExternalID + "@" + strconv.FormatInt(ver, 10)
	}
	sum := sha256.Sum256(body)
	ev := &model.FeedbackEvent{
		TenantID: tenant, Source: model.SourceGeneric, ExternalID: in.ExternalID, DeliveryID: delivery,
		Version: model.Version{TS: ver}, Deleted: in.Deleted, Text: in.Text, Author: in.Author,
		CreatedAt: created.UTC(), Attrs: attrs, ReceivedAt: now,
	}
	if err := ev.Validate(); err != nil {
		return nil, "", err
	}
	return ev, hex.EncodeToString(sum[:]), nil
}

func attrFromRaw(raw json.RawMessage) (model.AttrValue, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return model.AttrValue{}, err
	}
	switch t := v.(type) {
	case string:
		return model.StringAttr(t), nil
	case bool:
		return model.BoolAttr(t), nil
	case json.Number:
		return model.AttrFromJSONNumber(t.String()), nil
	}
	return model.AttrValue{}, errors.New("attribute values must be string, number or bool")
}
