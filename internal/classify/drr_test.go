package classify

import (
	"math"
	"testing"
)

func items(t string, n, tokens int) []Item {
	out := make([]Item, n)
	for i := range out {
		out[i] = Item{TenantID: t, RecordID: t, EstTokens: tokens}
	}
	return out
}

// A noisy tenant with a huge backlog gets the same token share as light tenants while they
// are backlogged — not 100x more.
func TestDRRFairShareUnderBacklog(t *testing.T) {
	d := NewDRR(400, 0)
	d.Push("A", items("A", 10000, 100)...)
	d.Push("B", items("B", 50, 100)...)
	d.Push("C", items("C", 50, 100)...)
	served := map[string]int{}
	for i := 0; i < 36; i++ { // 12 full rounds: B and C (50 items) are still backlogged
		tn, b, ok := d.Next(4)
		if !ok {
			t.Fatal("nothing to serve")
		}
		d.Done(tn)
		served[tn] += len(b)
	}
	if served["A"] != served["B"] || served["B"] != served["C"] {
		t.Fatalf("unequal shares: %v", served)
	}
}

// Token weighting: a tenant with 4x longer texts gets ~1/4 the items, equal tokens.
func TestDRRTokenWeighted(t *testing.T) {
	d := NewDRR(800, 0)
	d.Push("long", items("long", 1000, 400)...)
	d.Push("short", items("short", 1000, 100)...)
	tok := map[string]int{}
	for i := 0; i < 200; i++ {
		tn, b, _ := d.Next(8)
		d.Done(tn)
		for _, it := range b {
			tok[tn] += it.EstTokens
		}
	}
	ratio := float64(tok["long"]) / float64(tok["short"])
	if math.Abs(ratio-1) > 0.1 {
		t.Fatalf("token shares not equal: %v (ratio %.2f)", tok, ratio)
	}
}

// Work conservation: once light tenants drain, the noisy tenant gets everything.
func TestDRRWorkConserving(t *testing.T) {
	d := NewDRR(100, 0)
	d.Push("A", items("A", 100, 50)...)
	d.Push("B", items("B", 2, 50)...)
	total := 0
	for {
		tn, b, ok := d.Next(2)
		if !ok {
			break
		}
		d.Done(tn)
		total += len(b)
	}
	if total != 102 {
		t.Fatalf("served %d of 102", total)
	}
}

func TestDRRInflightCap(t *testing.T) {
	d := NewDRR(1000, 1)
	d.Push("A", items("A", 10, 10)...)
	d.Push("B", items("B", 10, 10)...)
	a, _, _ := d.Next(2)
	b, _, _ := d.Next(2)
	if a == b {
		t.Fatalf("cap 1: second batch must go to the other tenant, got %s twice", a)
	}
	// Both at cap: work-conserving, a free worker still gets a batch.
	if _, _, ok := d.Next(2); !ok {
		t.Fatal("both tenants capped: cap must not idle a free worker")
	}
	// A tenant below its cap is preferred over capped ones.
	for d.inflight[a] > 0 {
		d.Done(a)
	}
	if tn, _, ok := d.Next(2); !ok || tn != a {
		t.Fatalf("after Done(%s) expected %s (below cap), got %s ok=%v", a, a, tn, ok)
	}
}

func TestDRRSoloTenantUsesAllWorkers(t *testing.T) {
	d := NewDRR(1000, 2)
	d.Push("A", items("A", 40, 10)...)
	for i := 0; i < 8; i++ {
		if tn, _, ok := d.Next(4); !ok || tn != "A" {
			t.Fatalf("batch %d: solo tenant must not be capped (got %q ok=%v)", i, tn, ok)
		}
	}
}

// An item larger than the quantum is still served (credit accumulates across visits).
func TestDRRLargeItem(t *testing.T) {
	d := NewDRR(10, 0)
	d.Push("A", items("A", 1, 95)...)
	if _, b, ok := d.Next(1); !ok || len(b) != 1 {
		t.Fatal("large item starved")
	}
}

func TestFIFOOrder(t *testing.T) {
	var f FIFO
	f.Push("A", items("A", 3, 1)...)
	f.Push("B", items("B", 1, 1)...)
	tn, b, _ := f.Next(10)
	if tn != "A" || len(b) != 3 {
		t.Fatalf("got %s %d", tn, len(b))
	}
	if tn, _, _ := f.Next(10); tn != "B" {
		t.Fatal(tn)
	}
}
