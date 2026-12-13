package model

import (
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

func sample() *FeedbackEvent {
	return &FeedbackEvent{
		TenantID: "acme", Source: SourceSlack, ExternalID: "C1:1.2", DeliveryID: "Ev1",
		Version: Version{TS: 1712345678000100, TB: 42}, Text: "the export button is broken", Author: "U1",
		CreatedAt:  time.UnixMicro(1712345678000100).UTC(),
		ReceivedAt: time.UnixMicro(1712345679000000).UTC(),
		Attrs: map[string]AttrValue{
			"channel": StringAttr("C1"), "seats": NumberAttr(25), "trial": BoolAttr(true),
		},
	}
}

func TestRoundTrip(t *testing.T) {
	in := sample()
	b, err := Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := Unmarshal(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip mismatch:\n in=%+v\nout=%+v", in, out)
	}
}

// Evolution policy: a payload written by a *newer* producer (extra field 99, unknown to this
// binary) must still decode, so a rolling deploy can't wedge the queue. The reverse
// direction (old payload, new reader) is covered by proto3 defaults for added fields.
func TestForwardCompatibleUnknownField(t *testing.T) {
	b, _ := Marshal(sample())
	b = protowire.AppendTag(b, 99, protowire.BytesType)
	b = protowire.AppendString(b, "field added by a future schema")
	out, err := Unmarshal(b)
	if err != nil {
		t.Fatalf("newer payload rejected: %v", err)
	}
	if out.Text != sample().Text {
		t.Fatal("known fields corrupted by unknown field")
	}
}

// A minimal "v0" payload (only the fields an early producer set) decodes with zero values.
func TestBackwardCompatibleMissingFields(t *testing.T) {
	var b []byte
	b = protowire.AppendTag(b, 1, protowire.BytesType)
	b = protowire.AppendString(b, "acme")
	b = protowire.AppendTag(b, 5, protowire.VarintType)
	b = protowire.AppendVarint(b, 7)
	out, err := Unmarshal(b)
	if err != nil {
		t.Fatal(err)
	}
	if out.TenantID != "acme" || out.Version.TS != 7 || out.Attrs != nil {
		t.Fatalf("unexpected decode: %+v", out)
	}
}

func TestVersionOrder(t *testing.T) {
	a, b := Version{TS: 5, TB: 9}, Version{TS: 6, TB: 0}
	if !a.Less(b) || b.Less(a) || a.Less(a) {
		t.Fatal("version order wrong")
	}
	if !(Version{TS: 5, TB: 1}).Less(Version{TS: 5, TB: 2}) {
		t.Fatal("tie-break wrong")
	}
}

func TestAttrInference(t *testing.T) {
	cases := map[string]AttrKind{
		"true": AttrBool, "FALSE": AttrBool, "42": AttrNumber, "-3.5": AttrNumber, "0": AttrNumber,
		"007": AttrString, "1e5": AttrString, "+3": AttrString, "12345678901234567890": AttrString,
		"enterprise": AttrString, "": AttrString, "3.": AttrString,
	}
	for in, want := range cases {
		if got := AttrFromString(in).Kind; got != want {
			t.Errorf("AttrFromString(%q) = %v, want %v", in, got, want)
		}
	}
	if v := AttrFromJSONNumber("9007199254740993"); v.Kind != AttrString || v.S != "9007199254740993" {
		t.Errorf("big JSON int must stay a string, got %+v", v)
	}
	if v := AttrFromJSONNumber("25"); v.Kind != AttrNumber || v.N != 25 {
		t.Errorf("small JSON int: %+v", v)
	}
}
