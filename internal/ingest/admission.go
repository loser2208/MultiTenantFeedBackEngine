package ingest

import (
	"math"
	"sync"
	"time"
)

// Limiter is a per-tenant token bucket. It protects Postgres from one client's burst on the
// CSV/JSON paths. It is NOT used for Slack: Slack drops events after a few retries, so
// refusing them loses data — Slack backpressure shows up as queue lag instead.
type Limiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket
	now     func() time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

func NewLimiter() *Limiter { return &Limiter{buckets: map[string]*bucket{}, now: time.Now} }

// Allow takes one token. When refused it returns how long until one is available.
func (l *Limiter) Allow(tenant string, rps float64, burst int) (bool, time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b, ok := l.buckets[tenant]
	if !ok {
		b = &bucket{tokens: float64(burst), last: now}
		l.buckets[tenant] = b
	}
	b.tokens = math.Min(float64(burst), b.tokens+now.Sub(b.last).Seconds()*rps)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	if rps <= 0 {
		return false, time.Minute
	}
	wait := time.Duration((1 - b.tokens) / rps * float64(time.Second))
	return false, wait
}
