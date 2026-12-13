package classify

// DRR is a Deficit Round Robin scheduler over tenants where the "packet size" is an item's
// estimated tokens — tokens per minute is the scarce provider resource, so a tenant sending
// long texts must not get more capacity than one sending short ones.
//
// Properties:
//   - Fair: over any busy period each backlogged tenant receives ≈ quantum tokens per round.
//   - Work-conserving: an idle tenant leaves the ring; its share goes to whoever is backlogged
//     (a lone noisy tenant still gets 100% of an otherwise idle provider).
//   - Bounded: an optional per-tenant in-flight cap stops one tenant from holding every worker
//     with slow calls.
//
// DRR is not safe for concurrent use; the scheduler owns it from one goroutine.
type DRR struct {
	Quantum     int // tokens added per visit; should be ≥ a typical batch
	InflightCap int // 0 = unlimited

	ring     []string
	pos      int
	deficit  map[string]int
	queue    map[string][]Item
	inflight map[string]int
}

func NewDRR(quantum, inflightCap int) *DRR {
	return &DRR{Quantum: quantum, InflightCap: inflightCap,
		deficit: map[string]int{}, queue: map[string][]Item{}, inflight: map[string]int{}}
}

// Push appends items for a tenant (activating it if idle).
func (d *DRR) Push(tenant string, items ...Item) {
	if len(items) == 0 {
		return
	}
	if len(d.queue[tenant]) == 0 && !d.inRing(tenant) {
		d.ring = append(d.ring, tenant)
	}
	d.queue[tenant] = append(d.queue[tenant], items...)
}

// Len returns the number of queued items for a tenant.
func (d *DRR) Len(tenant string) int { return len(d.queue[tenant]) }

// Backlogged returns the number of tenants with queued items.
func (d *DRR) Backlogged() int { return len(d.ring) }

// Next picks the next batch (≤ maxItems items of one tenant). ok=false when nothing is
// eligible (empty, or every backlogged tenant is at its in-flight cap).
//
// The in-flight cap is work-conserving: it decides who goes first while several tenants
// wait, but when every backlogged tenant is at its cap a free worker still takes the next
// DRR batch instead of idling. (A hard cap measurably wasted capacity in the fairness
// experiment: one busy tenant alone could never use more than cap workers.)
func (d *DRR) Next(maxItems int) (tenant string, batch []Item, ok bool) {
	if len(d.ring) == 0 {
		return "", nil, false
	}
	if t, b, ok := d.next(maxItems, true); ok {
		return t, b, ok
	}
	return d.next(maxItems, false)
}

func (d *DRR) next(maxItems int, respectCap bool) (tenant string, batch []Item, ok bool) {
	// Each full pass adds a quantum to every eligible tenant, so within
	// ceil(maxCost/quantum)+1 passes someone is servable. Bound the loop generously.
	for visits := 0; visits < len(d.ring)*64; visits++ {
		if d.pos >= len(d.ring) {
			d.pos = 0
		}
		t := d.ring[d.pos]
		if respectCap && d.InflightCap > 0 && d.inflight[t] >= d.InflightCap {
			d.pos++ // capped tenants are skipped without earning credit
			if d.allCapped() {
				return "", nil, false
			}
			continue
		}
		q := d.queue[t]
		if d.deficit[t] < q[0].EstTokens {
			d.deficit[t] += d.Quantum
		}
		for len(batch) < maxItems && len(q) > 0 && q[0].EstTokens <= d.deficit[t] {
			d.deficit[t] -= q[0].EstTokens
			batch = append(batch, q[0])
			q = q[1:]
		}
		d.queue[t] = q
		if len(q) == 0 {
			delete(d.queue, t)
			d.deficit[t] = 0 // standard DRR: an emptied queue forfeits leftover credit
			d.ring = append(d.ring[:d.pos], d.ring[d.pos+1:]...)
		} else if len(batch) < maxItems || q[0].EstTokens > d.deficit[t] {
			d.pos++ // turn over: out of credit (or batch done) → next tenant
		}
		if len(batch) > 0 {
			d.inflight[t]++
			return t, batch, true
		}
	}
	return "", nil, false
}

// Done must be called when a batch returned by Next finishes.
func (d *DRR) Done(tenant string) {
	if d.inflight[tenant] > 0 {
		d.inflight[tenant]--
	}
}

func (d *DRR) inRing(t string) bool {
	for _, x := range d.ring {
		if x == t {
			return true
		}
	}
	return false
}

func (d *DRR) allCapped() bool {
	if d.InflightCap <= 0 {
		return false
	}
	for _, t := range d.ring {
		if d.inflight[t] < d.InflightCap {
			return false
		}
	}
	return true
}

// FIFO is the baseline: a single global queue in arrival order, no per-tenant cap.
type FIFO struct{ items []Item }

func (f *FIFO) Push(_ string, items ...Item) { f.items = append(f.items, items...) }

// Next returns up to maxItems leading items of the same tenant (a provider call is per tenant).
func (f *FIFO) Next(maxItems int) (string, []Item, bool) {
	if len(f.items) == 0 {
		return "", nil, false
	}
	t := f.items[0].TenantID
	n := 1
	for n < len(f.items) && n < maxItems && f.items[n].TenantID == t {
		n++
	}
	batch := append([]Item(nil), f.items[:n]...)
	f.items = f.items[n:]
	return t, batch, true
}
func (f *FIFO) Done(string) {}
func (f *FIFO) Len(t string) int {
	n := 0
	for _, it := range f.items {
		if it.TenantID == t {
			n++
		}
	}
	return n
}
