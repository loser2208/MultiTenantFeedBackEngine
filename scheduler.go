package classify

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"tributary/internal/obs"
	"tributary/internal/store"
	"tributary/internal/tenant"
)

// Picker is the dispatch policy (DRR or FIFO).
type Picker interface {
	Push(tenant string, items ...Item)
	Next(maxItems int) (string, []Item, bool)
	Done(tenant string)
	Len(tenant string) int
}

// Scheduler is the classifier leader. Work is derived from state (record_sync rows in
// classify_state='pending'), not from a second queue, so it is restart-safe and reconcilable:
// a crash loses only in-memory buffers, and claims expire.
//
// Loop: refill per-tenant buffers from Postgres → answer cache hits immediately (they cost
// no LLM capacity, so they cost no DRR credit) → while a worker is free, Picker chooses the
// next tenant batch → claim it (claimed_until) → reserve budget → call the provider with a
// deadline shorter than the claim → write results with the content/taxonomy guard (I7).
type Scheduler struct {
	Pool     *pgxpool.Pool
	Provider Provider
	Metrics  *obs.Metrics // optional
	Log      *slog.Logger

	Mode        string        // "drr" (default) or "fifo"
	Workers     int           // concurrent provider calls
	BatchSize   int           // items per call
	Quantum     int           // DRR tokens per visit
	InflightCap int           // DRR per-tenant concurrent calls (0 = Workers/2, <0 = unlimited)
	ClaimTTL    time.Duration // claim lifetime; provider deadline = ClaimTTL - 5s margin
	Poll        time.Duration // refill interval when idle
	BufferLow   int           // refill a tenant when its buffer drops below this
	MaxAttempts int           // provider failures before an item is marked failed

	// Observe, if set, is called for every item that reaches 'done' (experiments use it).
	Observe func(o Observation)

	picker   Picker
	buffered map[string]bool // record ids buffered or in flight (scheduler goroutine only)
	metaMu   sync.Mutex
	metaByID map[string]pendingItem // timings for in-flight items (shared with workers)
	// Single-flight: one leader per (tenant, content hash) goes to the provider; records with
	// identical content that arrive meanwhile wait as followers and reuse its result.
	// Duplicate feedback ("+1", forwarded tickets) is common, so this saves real money.
	flightMu  sync.Mutex
	leaders   map[string]bool
	followers map[string][]pendingItem
	taxes     map[string]tenant.Taxonomy
	taxAt     time.Time
	free      chan struct{}
	done      chan batchDone
	wg        sync.WaitGroup
}

// Observation is the timing of one classified item.
type Observation struct {
	Tenant                                       string
	IngestedAt, PendingSince, Dispatched, DoneAt time.Time
	CacheHit                                     bool
}

type pendingItem struct {
	Item
	pendingSince, ingestedAt time.Time
}

type batchDone struct {
	tenant string
	ids    []string
}

func (s *Scheduler) defaults() {
	if s.Workers <= 0 {
		s.Workers = 8
	}
	if s.BatchSize <= 0 {
		s.BatchSize = 10
	}
	if s.Quantum <= 0 {
		s.Quantum = 2000
	}
	if s.InflightCap == 0 {
		s.InflightCap = max(1, s.Workers/2)
	}
	if s.ClaimTTL <= 0 {
		s.ClaimTTL = 2 * time.Minute
	}
	if s.Poll <= 0 {
		s.Poll = 100 * time.Millisecond
	}
	if s.BufferLow <= 0 {
		s.BufferLow = 4 * s.BatchSize
	}
	if s.MaxAttempts <= 0 {
		s.MaxAttempts = 5
	}
	if s.Log == nil {
		s.Log = slog.Default()
	}
}

// Run leads while holding the classifier advisory lock; standbys wait.
func (s *Scheduler) Run(ctx context.Context) {
	s.defaults()
	for ctx.Err() == nil {
		lctx, release, ok, err := store.TryLeader(ctx, s.Pool, store.LockClassifier)
		if err != nil || !ok {
			sleepCtx(ctx, 2*time.Second)
			continue
		}
		s.Log.Info("classifier leader", "provider", s.Provider.Name(), "model", s.Provider.Model(), "mode", s.Mode)
		s.lead(lctx)
		release()
		if ctx.Err() == nil {
			s.Log.Warn("classifier leadership lost; standing by")
		}
	}
}

// lead is the single-goroutine scheduling loop (the Picker is not concurrency-safe).
func (s *Scheduler) lead(ctx context.Context) {
	s.defaults()
	if s.Mode == "fifo" {
		s.picker = &FIFO{}
	} else {
		s.picker = NewDRR(s.Quantum, s.InflightCap)
	}
	s.buffered = map[string]bool{}
	s.metaByID = map[string]pendingItem{}
	s.leaders = map[string]bool{}
	s.followers = map[string][]pendingItem{}
	s.taxes = map[string]tenant.Taxonomy{}
	s.free = make(chan struct{}, s.Workers)
	for i := 0; i < s.Workers; i++ {
		s.free <- struct{}{}
	}
	s.done = make(chan batchDone, s.Workers)

	// Release our in-memory view on exit; claims in the DB expire on their own.
	defer s.wg.Wait()

	lastRefill := time.Time{}
	for ctx.Err() == nil {
		// Drain completions first so the picker sees accurate in-flight counts.
	drain:
		for {
			select {
			case d := <-s.done:
				s.complete(d)
			default:
				break drain
			}
		}
		if time.Since(lastRefill) >= s.Poll {
			if err := s.refill(ctx); err != nil && ctx.Err() == nil {
				s.Log.Error("classifier refill failed", "err", err)
			}
			lastRefill = time.Now()
		}
		dispatched := false
		for s.tryDispatch(ctx) {
			dispatched = true
		}
		if !dispatched {
			select {
			case <-ctx.Done():
			case d := <-s.done:
				s.complete(d)
			case <-time.After(s.Poll):
			}
		}
	}
}

func (s *Scheduler) complete(d batchDone) {
	s.picker.Done(d.tenant)
	for _, id := range d.ids {
		delete(s.buffered, id)
	}
}

// tryDispatch sends one batch if a worker is free and the picker has eligible work.
func (s *Scheduler) tryDispatch(ctx context.Context) bool {
	select {
	case <-s.free:
	default:
		return false
	}
	tn, batch, ok := s.picker.Next(s.BatchSize)
	if !ok {
		s.free <- struct{}{}
		return false
	}
	s.dispatch(ctx, tn, batch)
	return true
}

// refill loads pending, unclaimed work into the picker.
func (s *Scheduler) refill(ctx context.Context) error {
	if time.Since(s.taxAt) > 5*time.Second {
		ids, err := tenant.List(ctx, s.Pool)
		if err != nil {
			return err
		}
		for _, id := range ids {
			tx, err := tenant.GetTaxonomy(ctx, s.Pool, id)
			if err != nil {
				return err
			}
			s.taxes[id] = tx
		}
		s.taxAt = time.Now()
	}
	limit := 4 * s.BufferLow
	var rows pgx.Rows
	var err error
	if s.Mode == "fifo" {
		if s.picker.(*FIFO).total() >= s.BufferLow*8 {
			return nil
		}
		rows, err = s.Pool.Query(ctx, `
			SELECT s.tenant_id, s.record_id, r.text, r.content_hash, s.pending_since, r.ingested_at
			FROM record_sync s JOIN records r USING (tenant_id, record_id)
			WHERE s.classify_state = 'pending' AND (s.claimed_until IS NULL OR s.claimed_until < now())
			ORDER BY s.pending_since
			LIMIT $1`, limit*4)
	} else {
		// Loose index scan: distinct tenants with pending work, via the partial index,
		// without scanning every pending row.
		active, err2 := s.activeTenants(ctx)
		if err2 != nil {
			return err2
		}
		var need []string
		for _, t := range active {
			if s.picker.Len(t) < s.BufferLow {
				need = append(need, t)
			}
		}
		if len(need) == 0 {
			return nil
		}
		rows, err = s.Pool.Query(ctx, `
			SELECT p.tenant_id, p.record_id, r.text, r.content_hash, p.pending_since, r.ingested_at
			FROM unnest($1::text[]) AS t(tenant_id)
			CROSS JOIN LATERAL (
				SELECT tenant_id, record_id, pending_since FROM record_sync
				WHERE tenant_id = t.tenant_id AND classify_state = 'pending'
				  AND (claimed_until IS NULL OR claimed_until < now())
				ORDER BY pending_since LIMIT $2
			) p
			JOIN records r ON r.tenant_id = p.tenant_id AND r.record_id = p.record_id`, need, limit)
	}
	if err != nil {
		return err
	}
	var fresh []pendingItem
	for rows.Next() {
		var p pendingItem
		if err := rows.Scan(&p.TenantID, &p.RecordID, &p.Text, &p.ContentHash, &p.pendingSince, &p.ingestedAt); err != nil {
			rows.Close()
			return err
		}
		if s.buffered[p.RecordID] || s.taxes[p.TenantID].Version == 0 {
			continue // already queued/in flight, or tenant has no taxonomy yet
		}
		p.EstTokens = EstimateTokens(p.Text)
		fresh = append(fresh, p)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if len(fresh) == 0 {
		return nil
	}
	hits, err := s.cacheHits(ctx, fresh)
	if err != nil {
		return err
	}
	var hitItems []pendingItem
	var leadersInOrder []Item
	byTenant := map[string][]Item{}
	var order []string
	for _, p := range fresh {
		s.buffered[p.RecordID] = true
		if _, ok := hits[p.TenantID+"/"+p.ContentHash]; ok {
			hitItems = append(hitItems, p)
			continue
		}
		key := p.TenantID + "/" + p.ContentHash
		s.flightMu.Lock()
		if s.leaders[key] {
			s.followers[key] = append(s.followers[key], p)
			s.flightMu.Unlock()
			continue
		}
		s.leaders[key] = true
		s.flightMu.Unlock()
		if _, ok := byTenant[p.TenantID]; !ok {
			order = append(order, p.TenantID)
		}
		byTenant[p.TenantID] = append(byTenant[p.TenantID], p.Item)
		leadersInOrder = append(leadersInOrder, p.Item)
		s.meta(p)
	}
	if s.Mode == "fifo" {
		for _, it := range leadersInOrder { // global arrival order
			s.picker.Push(it.TenantID, it)
		}
	} else {
		for _, t := range order {
			s.picker.Push(t, byTenant[t]...)
		}
	}
	if len(hitItems) > 0 {
		if err := s.completeFromCache(ctx, hitItems, hits); err != nil {
			s.Log.Error("cache completion failed", "err", err)
		}
		for _, p := range hitItems {
			delete(s.buffered, p.RecordID)
		}
	}
	return nil
}

func (f *FIFO) total() int { return len(f.items) }

func (s *Scheduler) meta(p pendingItem) {
	s.metaMu.Lock()
	s.metaByID[p.RecordID] = p
	s.metaMu.Unlock()
}

func (s *Scheduler) takeMeta(id string) (pendingItem, bool) {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	p, ok := s.metaByID[id]
	delete(s.metaByID, id)
	return p, ok
}

func (s *Scheduler) activeTenants(ctx context.Context) ([]string, error) {
	rows, err := s.Pool.Query(ctx, `
		WITH RECURSIVE t AS (
			(SELECT tenant_id FROM record_sync WHERE classify_state = 'pending' ORDER BY tenant_id LIMIT 1)
			UNION ALL
			SELECT (SELECT tenant_id FROM record_sync
			        WHERE classify_state = 'pending' AND tenant_id > t.tenant_id ORDER BY tenant_id LIMIT 1)
			FROM t WHERE t.tenant_id IS NOT NULL
		)
		SELECT tenant_id FROM t WHERE tenant_id IS NOT NULL`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

type cached struct {
	category, sentiment string
	confidence          float64
}

func (s *Scheduler) cacheHits(ctx context.Context, items []pendingItem) (map[string]cached, error) {
	tenants := make([]string, len(items))
	hashes := make([]string, len(items))
	versions := make([]int32, len(items))
	for i, p := range items {
		tenants[i], hashes[i], versions[i] = p.TenantID, p.ContentHash, int32(s.taxes[p.TenantID].Version)
	}
	rows, err := s.Pool.Query(ctx, `
		SELECT c.tenant_id, c.content_hash, c.category, c.sentiment, c.confidence
		FROM unnest($1::text[], $2::text[], $3::int[]) AS k(tenant_id, content_hash, taxonomy_version)
		JOIN classify_cache c ON c.tenant_id = k.tenant_id AND c.content_hash = k.content_hash
		  AND c.taxonomy_version = k.taxonomy_version AND c.model = $4 AND c.prompt_version = $5`,
		tenants, hashes, versions, s.Provider.Model(), s.Provider.PromptVersion())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	hits := map[string]cached{}
	for rows.Next() {
		var t, h string
		var c cached
		var conf float32
		if err := rows.Scan(&t, &h, &c.category, &c.sentiment, &conf); err != nil {
			return nil, err
		}
		c.confidence = float64(conf)
		hits[t+"/"+h] = c
	}
	return hits, rows.Err()
}

func (s *Scheduler) completeFromCache(ctx context.Context, items []pendingItem, hits map[string]cached) error {
	byTenant := map[string][]Result{}
	for _, p := range items {
		c := hits[p.TenantID+"/"+p.ContentHash]
		byTenant[p.TenantID] = append(byTenant[p.TenantID], Result{RecordID: p.RecordID, Category: c.category, Sentiment: c.sentiment, Confidence: c.confidence})
	}
	for t, results := range byTenant {
		var tItems []Item
		meta := map[string]pendingItem{}
		for _, p := range items {
			if p.TenantID == t {
				tItems = append(tItems, p.Item)
				meta[p.RecordID] = p
			}
		}
		written, err := s.write(ctx, t, s.taxes[t].Version, tItems, Response{Results: results}, true, 0)
		if err != nil {
			return err
		}
		now := time.Now()
		for _, id := range written {
			p := meta[id]
			s.count(func(m *obs.Metrics) {
				m.ClassifyItems.WithLabelValues(t, "cache_hit").Inc()
				m.ClassifyEndToEnd.WithLabelValues(t).Observe(now.Sub(p.ingestedAt).Seconds())
			})
			if s.Observe != nil {
				s.Observe(Observation{Tenant: t, IngestedAt: p.ingestedAt, PendingSince: p.pendingSince, Dispatched: now, DoneAt: now, CacheHit: true})
			}
		}
	}
	return nil
}

// dispatch claims a batch, reserves budget and hands it to a worker goroutine.
func (s *Scheduler) dispatch(ctx context.Context, tn string, batch []Item) {
	ids := make([]string, len(batch))
	for i, it := range batch {
		ids[i] = it.RecordID
	}
	var followerIDs []string
	finish := func() {
		s.done <- batchDone{tenant: tn, ids: append(ids, followerIDs...)}
		s.free <- struct{}{}
	}
	dropFollowers := func() {
		for _, f := range s.endFlight(batch) {
			followerIDs = append(followerIDs, f.RecordID)
			s.takeMeta(f.RecordID)
		}
	}
	claimed, err := s.claim(ctx, tn, ids)
	if err != nil || len(claimed) == 0 {
		if err != nil && ctx.Err() == nil {
			s.Log.Error("claim failed", "tenant", tn, "err", err)
		}
		dropFollowers()
		s.wg.Add(1)
		go func() { defer s.wg.Done(); finish() }()
		return
	}
	var items []Item
	est := 0
	for _, it := range batch {
		if claimed[it.RecordID] {
			items = append(items, it)
			est += it.EstTokens
		}
	}
	estCost := s.Provider.CostUSD(est, 12*len(items))
	ok, err := reserve(ctx, s.Pool, tn, estCost)
	if err != nil || !ok {
		if err == nil {
			s.markSkippedBudget(ctx, tn, items)
		}
		dropFollowers()
		s.wg.Add(1)
		go func() { defer s.wg.Done(); finish() }()
		return
	}
	dispatchedAt := time.Now()
	tax := s.taxes[tn]
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer finish()
		followerIDs = s.runBatch(context.WithoutCancel(ctx), tn, tax, batch, items, estCost, dispatchedAt)
	}()
}

// endFlight ends single-flight leadership for a batch's items and returns their followers.
func (s *Scheduler) endFlight(items []Item) []pendingItem {
	s.flightMu.Lock()
	defer s.flightMu.Unlock()
	var out []pendingItem
	for _, it := range items {
		key := it.TenantID + "/" + it.ContentHash
		out = append(out, s.followers[key]...)
		delete(s.followers, key)
		delete(s.leaders, key)
	}
	return out
}

// runBatch calls the provider and writes results; it returns the record ids of followers
// it handled so the scheduler can forget them.
func (s *Scheduler) runBatch(ctx context.Context, tn string, tax tenant.Taxonomy, batch, items []Item, estCost float64, dispatchedAt time.Time) (followerIDs []string) {
	var followers []pendingItem
	defer func() {
		for _, f := range followers {
			followerIDs = append(followerIDs, f.RecordID)
		}
	}()
	for _, it := range items {
		if p, ok := s.peekMeta(it.RecordID); ok {
			s.count(func(m *obs.Metrics) {
				m.ClassifyWait.WithLabelValues(tn).Observe(dispatchedAt.Sub(p.pendingSince).Seconds())
			})
		}
	}
	cctx, cancel := context.WithTimeout(ctx, s.ClaimTTL-5*time.Second)
	start := time.Now()
	resp, err := s.Provider.Classify(cctx, tax, items)
	cancel()
	s.count(func(m *obs.Metrics) { m.LLMCallLatency.Observe(time.Since(start).Seconds()) })
	if err != nil {
		// Some failures come after a billed response (refusal, truncation, undecodable
		// output): charge what was actually spent so the budget and ledger stay honest.
		spent := resp.Cost
		if spent == 0 && (resp.TokensIn > 0 || resp.TokensOut > 0) {
			spent = s.Provider.CostUSD(resp.TokensIn, resp.TokensOut)
		}
		settle(ctx, s.Pool, tn, estCost, spent)
		if spent > 0 {
			if _, werr := s.write(ctx, tn, tax.Version, nil, Response{TokensIn: resp.TokensIn, TokensOut: resp.TokensOut}, false, spent); werr != nil {
				s.Log.Error("ledger write failed", "tenant", tn, "err", werr)
			}
			s.count(func(m *obs.Metrics) { m.LLMCostUSD.WithLabelValues(tn).Add(spent) })
		}
		s.Log.Warn("provider call failed", "tenant", tn, "items", len(items), "err", err)
		s.release(ctx, tn, items, true)
		for _, it := range items {
			s.takeMeta(it.RecordID)
		}
		followers = s.endFlight(batch)
		return
	}
	cost := resp.Cost
	if cost == 0 {
		cost = s.Provider.CostUSD(resp.TokensIn, resp.TokensOut)
	}
	settle(ctx, s.Pool, tn, estCost, cost)
	written, err := s.write(ctx, tn, tax.Version, items, resp, false, cost)
	if err != nil {
		s.Log.Error("writing classifications failed", "tenant", tn, "err", err)
		s.release(ctx, tn, items, false)
		followers = s.endFlight(batch)
		return
	}
	got := map[string]bool{}
	for _, id := range written {
		got[id] = true
	}
	answered := map[string]bool{}
	for _, r := range resp.Results {
		answered[r.RecordID] = true
	}
	var missing, unanswered []Item
	now := time.Now()
	for _, it := range items {
		p, _ := s.takeMeta(it.RecordID)
		if !got[it.RecordID] {
			if answered[it.RecordID] {
				missing = append(missing, it) // stale: content or taxonomy changed meanwhile
			} else {
				unanswered = append(unanswered, it) // model skipped it or gave an invalid category
			}
			continue
		}
		s.count(func(m *obs.Metrics) {
			m.ClassifyItems.WithLabelValues(tn, "done").Inc()
			m.ClassifyEndToEnd.WithLabelValues(tn).Observe(now.Sub(p.ingestedAt).Seconds())
		})
		if s.Observe != nil {
			s.Observe(Observation{Tenant: tn, IngestedAt: p.ingestedAt, PendingSince: p.pendingSince, Dispatched: dispatchedAt, DoneAt: now})
		}
	}
	followers = s.endFlight(batch)
	if len(followers) > 0 {
		s.completeFollowers(ctx, tn, tax.Version, items, resp, followers, got)
	}
	if len(missing) > 0 {
		// No result (model skipped it) or stale (content/taxonomy changed meanwhile): release
		// the claim so the current version is picked up again.
		s.count(func(m *obs.Metrics) {
			m.ClassifyItems.WithLabelValues(tn, "stale_or_missing").Add(float64(len(missing)))
		})
		s.release(ctx, tn, missing, false)
	}
	if len(unanswered) > 0 {
		// Counts as a failed attempt: otherwise an item the model keeps skipping would be
		// re-sent (and billed) forever.
		s.count(func(m *obs.Metrics) {
			m.ClassifyItems.WithLabelValues(tn, "unanswered").Add(float64(len(unanswered)))
		})
		s.releaseAttempt(ctx, tn, unanswered)
	}
	s.count(func(m *obs.Metrics) {
		m.LLMTokens.WithLabelValues(tn, "in").Add(float64(resp.TokensIn))
		m.LLMTokens.WithLabelValues(tn, "out").Add(float64(resp.TokensOut))
		m.LLMCostUSD.WithLabelValues(tn).Add(cost)
	})
	return
}

func (s *Scheduler) peekMeta(id string) (pendingItem, bool) {
	s.metaMu.Lock()
	defer s.metaMu.Unlock()
	p, ok := s.metaByID[id]
	return p, ok
}

// completeFollowers writes the leader's result to followers with identical content. Each
// write is still guarded by the follower's own content hash and the taxonomy version.
func (s *Scheduler) completeFollowers(ctx context.Context, tn string, taxVersion int, leaders []Item, resp Response, followers []pendingItem, written map[string]bool) {
	byHash := map[string]Result{}
	for _, r := range resp.Results {
		if !written[r.RecordID] {
			continue
		}
		for _, it := range leaders {
			if it.RecordID == r.RecordID {
				byHash[it.ContentHash] = r
			}
		}
	}
	var items []Item
	var results []Result
	meta := map[string]pendingItem{}
	for _, f := range followers {
		s.takeMeta(f.RecordID)
		r, ok := byHash[f.ContentHash]
		if !ok {
			continue // leader failed or was stale: follower stays pending and is refetched
		}
		r.RecordID = f.RecordID
		items = append(items, f.Item)
		results = append(results, r)
		meta[f.RecordID] = f
	}
	if len(items) == 0 {
		return
	}
	done, err := s.write(ctx, tn, taxVersion, items, Response{Results: results}, true, 0)
	if err != nil {
		s.Log.Error("writing coalesced results failed", "tenant", tn, "err", err)
		return
	}
	now := time.Now()
	for _, id := range done {
		p := meta[id]
		s.count(func(m *obs.Metrics) {
			m.ClassifyItems.WithLabelValues(tn, "coalesced").Inc()
			m.ClassifyEndToEnd.WithLabelValues(tn).Observe(now.Sub(p.ingestedAt).Seconds())
		})
		if s.Observe != nil {
			s.Observe(Observation{Tenant: tn, IngestedAt: p.ingestedAt, PendingSince: p.pendingSince, Dispatched: now, DoneAt: now, CacheHit: true})
		}
	}
}

func (s *Scheduler) claim(ctx context.Context, tn string, ids []string) (map[string]bool, error) {
	rows, err := s.Pool.Query(ctx, `
		UPDATE record_sync SET claimed_until = now() + $3::interval
		WHERE tenant_id = $1 AND record_id = ANY($2) AND classify_state = 'pending'
		  AND (claimed_until IS NULL OR claimed_until < now())
		RETURNING record_id`, tn, ids, s.ClaimTTL.String())
	if err != nil {
		return nil, err
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	m := make(map[string]bool, len(got))
	for _, id := range got {
		m[id] = true
	}
	return m, nil
}

// release drops claims; on provider failure it counts an attempt and gives up after MaxAttempts.
// releaseAttempt releases claims and counts one attempt, without the provider_error metric.
func (s *Scheduler) releaseAttempt(ctx context.Context, tn string, items []Item) {
	s.releaseOpt(ctx, tn, items, true, true)
}

func (s *Scheduler) release(ctx context.Context, tn string, items []Item, failed bool) {
	s.releaseOpt(ctx, tn, items, failed, false)
}

func (s *Scheduler) releaseOpt(ctx context.Context, tn string, items []Item, failed, silent bool) {
	ids := make([]string, len(items))
	for i, it := range items {
		ids[i] = it.RecordID
	}
	inc := 0
	if failed {
		inc = 1
	}
	_, err := s.Pool.Exec(ctx, `
		UPDATE record_sync SET claimed_until = NULL,
			classify_attempts = classify_attempts + $3,
			classify_state = CASE WHEN classify_attempts + $3 >= $4 THEN 'failed' ELSE classify_state END
		WHERE tenant_id = $1 AND record_id = ANY($2) AND classify_state = 'pending'`, tn, ids, inc, s.MaxAttempts)
	if err != nil {
		s.Log.Error("release claims failed", "err", err)
	}
	if failed && !silent {
		s.count(func(m *obs.Metrics) { m.ClassifyItems.WithLabelValues(tn, "provider_error").Add(float64(len(items))) })
	}
}

func (s *Scheduler) markSkippedBudget(ctx context.Context, tn string, items []Item) {
	ids := make([]string, len(items))
	for i, it := range items {
		ids[i] = it.RecordID
		s.takeMeta(it.RecordID)
	}
	s.Pool.Exec(ctx, `UPDATE record_sync SET classify_state = 'skipped_budget', claimed_until = NULL
		WHERE tenant_id = $1 AND record_id = ANY($2) AND classify_state = 'pending'`, tn, ids)
	s.count(func(m *obs.Metrics) { m.ClassifyItems.WithLabelValues(tn, "skipped_budget").Add(float64(len(items))) })
	s.Log.Warn("LLM budget exhausted; items skipped until the budget is raised", "tenant", tn, "items", len(items))
}

// write stores results in one transaction. A result is applied only if the record still
// has the content we classified AND the tenant's taxonomy is still the one we used (I7);
// otherwise it is dropped (the record is already pending again for its new content).
// Returns the record ids that were marked done.
func (s *Scheduler) write(ctx context.Context, tn string, taxVersion int, items []Item, resp Response, fromCache bool, cost float64) ([]string, error) {
	hashOf := map[string]string{}
	for _, it := range items {
		hashOf[it.RecordID] = it.ContentHash
	}
	var written []string
	perItemCost := 0.0
	if len(resp.Results) > 0 {
		perItemCost = cost / float64(len(resp.Results))
	}
	perIn, perOut := 0, 0
	if n := len(resp.Results); n > 0 {
		perIn, perOut = resp.TokensIn/n, resp.TokensOut/n
	}
	err := pgx.BeginFunc(ctx, s.Pool, func(tx pgx.Tx) error {
		written = written[:0]
		// Lock the tenant row (shared) for the whole write. SetTaxonomy updates that row
		// before re-queueing records, so the two serialise: either this write sees the new
		// version and discards its results, or SetTaxonomy runs after it and re-queues them.
		var current int
		if err := tx.QueryRow(ctx, `SELECT taxonomy_version FROM tenants WHERE id = $1 FOR SHARE`, tn).Scan(&current); err != nil {
			return err
		}
		results := resp.Results
		if current != taxVersion {
			results = nil // computed against an old taxonomy: every result is stale
		}
		seen := map[string]bool{}
		for _, r := range results {
			if seen[r.RecordID] {
				continue // a duplicated id in a provider reply must not double-write
			}
			seen[r.RecordID] = true
			h, ok := hashOf[r.RecordID]
			if !ok {
				continue
			}
			tag, err := tx.Exec(ctx, `
				UPDATE records SET category = $4, sentiment = $5, confidence = $6, class_content_hash = $3,
				       class_taxonomy_version = $7, classified_at = now(), updated_at = now()
				WHERE tenant_id = $1 AND record_id = $2 AND content_hash = $3 AND NOT deleted
				  AND (SELECT taxonomy_version FROM tenants WHERE id = $1) = $7`,
				tn, r.RecordID, h, r.Category, r.Sentiment, r.Confidence, taxVersion)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue // stale result
			}
			if _, err := tx.Exec(ctx, `
				UPDATE record_sync SET classify_state = 'done', claimed_until = NULL, classify_attempts = 0,
				       row_rev = row_rev + 1, dirty_since = CASE WHEN dirty THEN dirty_since ELSE now() END, dirty = true
				WHERE tenant_id = $1 AND record_id = $2`, tn, r.RecordID); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO classifications (tenant_id, record_id, content_hash, taxonomy_version, category, sentiment,
				       confidence, provider, model, prompt_version, tokens_in, tokens_out, cost_usd, cache_hit)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
				tn, r.RecordID, h, taxVersion, r.Category, r.Sentiment, r.Confidence, s.Provider.Name(),
				s.Provider.Model(), s.Provider.PromptVersion(), perIn, perOut, perItemCost, fromCache); err != nil {
				return err
			}
			if !fromCache {
				if _, err := tx.Exec(ctx, `
					INSERT INTO classify_cache (tenant_id, content_hash, taxonomy_version, model, prompt_version, category, sentiment, confidence)
					VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING`,
					tn, h, taxVersion, s.Provider.Model(), s.Provider.PromptVersion(), r.Category, r.Sentiment, r.Confidence); err != nil {
					return err
				}
			}
			written = append(written, r.RecordID)
		}
		if !fromCache && (resp.TokensIn > 0 || cost > 0) {
			_, err := tx.Exec(ctx, `
				INSERT INTO llm_ledger (tenant_id, day, model, calls, items, tokens_in, tokens_out, cost_usd)
				VALUES ($1, current_date, $2, 1, $3, $4, $5, $6)
				ON CONFLICT (tenant_id, day, model) DO UPDATE SET calls = llm_ledger.calls + 1,
				    items = llm_ledger.items + EXCLUDED.items, tokens_in = llm_ledger.tokens_in + EXCLUDED.tokens_in,
				    tokens_out = llm_ledger.tokens_out + EXCLUDED.tokens_out, cost_usd = llm_ledger.cost_usd + EXCLUDED.cost_usd`,
				tn, s.Provider.Model(), len(resp.Results), resp.TokensIn, resp.TokensOut, cost)
			return err
		}
		return nil
	})
	return written, err
}

func (s *Scheduler) count(f func(*obs.Metrics)) {
	if s.Metrics != nil {
		f(s.Metrics)
	}
}

// ---------------------------------------------------------------- budget

// reserve implements reserve-then-settle: concurrent batches cannot overspend by more than
// the estimation error. A tenant without a budget row is unlimited.
func reserve(ctx context.Context, pool *pgxpool.Pool, tn string, est float64) (bool, error) {
	if est <= 0 {
		return true, nil
	}
	ok := false
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		// Month rollover resets spend.
		if _, err := tx.Exec(ctx, `UPDATE tenant_budget SET month = date_trunc('month', now())::date, spent_usd = 0, reserved_usd = 0
			WHERE tenant_id = $1 AND month < date_trunc('month', now())::date`, tn); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE tenant_budget SET reserved_usd = reserved_usd + $2
			WHERE tenant_id = $1 AND spent_usd + reserved_usd + $2 <= limit_usd`, tn, est)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			ok = true
			return nil
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM tenant_budget WHERE tenant_id = $1)`, tn).Scan(&exists); err != nil {
			return err
		}
		ok = !exists
		return nil
	})
	return ok, err
}

func settle(ctx context.Context, pool *pgxpool.Pool, tn string, est, actual float64) {
	if est <= 0 && actual <= 0 {
		return
	}
	pool.Exec(ctx, `UPDATE tenant_budget SET reserved_usd = GREATEST(reserved_usd - $2, 0), spent_usd = spent_usd + $3
		WHERE tenant_id = $1`, tn, est, actual)
}

// EstimateBackfill prices re-classifying a tenant's live records (reclassify --dry-run).
func EstimateBackfill(ctx context.Context, pool *pgxpool.Pool, p Provider, tn string) (items int, usd float64, err error) {
	var chars int64
	err = pool.QueryRow(ctx, `SELECT count(*), coalesce(sum(length(text)), 0) FROM records WHERE tenant_id = $1 AND NOT deleted`, tn).Scan(&items, &chars)
	if err != nil {
		return 0, 0, err
	}
	tokens := int(chars/4) + 24*items
	return items, p.CostUSD(tokens, 12*items), nil
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
