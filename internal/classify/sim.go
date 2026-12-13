package classify

import (
	"context"
	"hash/fnv"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"tributary/internal/tenant"
)

// Sim is a simulated LLM endpoint with the constraints that make LLM capacity a shared,
// contended resource: a fixed number of concurrent requests, a tokens-per-minute limit and
// heavy-tailed (lognormal) latency. Everything is multiplied by TimeScale so experiments
// that model minutes run in seconds. Labels are deterministic (hash of text), so it is
// only for systems experiments, never accuracy claims.
type Sim struct {
	Concurrency   int           // concurrent calls accepted
	MedianLatency time.Duration // per call, before TimeScale
	Sigma         float64       // lognormal shape (0.5 ≈ p99/p50 of ~3.2x)
	PerItem       time.Duration // added latency per item in the batch
	TPM           int           // tokens per minute (0 = unlimited), in un-scaled time
	TimeScale     float64       // e.g. 0.05 → 20x faster than modelled

	once   sync.Once
	sem    chan struct{}
	mu     sync.Mutex
	tokens float64
	last   time.Time
}

func (s *Sim) Name() string          { return "sim" }
func (s *Sim) Model() string         { return "sim-1" }
func (s *Sim) PromptVersion() string { return "sim-v1" }
func (s *Sim) CostUSD(in, out int) float64 {
	return float64(in)*1.0/1e6 + float64(out)*5.0/1e6
}

func (s *Sim) init() {
	s.once.Do(func() {
		if s.Concurrency <= 0 {
			s.Concurrency = 8
		}
		if s.TimeScale <= 0 {
			s.TimeScale = 1
		}
		if s.Sigma <= 0 {
			s.Sigma = 0.5
		}
		s.sem = make(chan struct{}, s.Concurrency)
		s.tokens = float64(s.TPM)
		s.last = time.Now()
	})
}

func (s *Sim) Classify(ctx context.Context, tax tenant.Taxonomy, items []Item) (Response, error) {
	s.init()
	select {
	case s.sem <- struct{}{}:
	case <-ctx.Done():
		return Response{}, ctx.Err()
	}
	defer func() { <-s.sem }()

	in := 0
	for _, it := range items {
		in += it.EstTokens
	}
	if err := s.waitTokens(ctx, in); err != nil {
		return Response{}, err
	}
	lat := float64(s.MedianLatency+time.Duration(len(items))*s.PerItem) * math.Exp(s.Sigma*rand.NormFloat64())
	select {
	case <-time.After(time.Duration(lat * s.TimeScale)):
	case <-ctx.Done():
		return Response{}, ctx.Err()
	}
	resp := Response{TokensIn: in, TokensOut: 12 * len(items)}
	for _, it := range items {
		h := fnv.New32a()
		h.Write([]byte(it.Text))
		v := h.Sum32()
		cat := ""
		if len(tax.Categories) > 0 {
			cat = tax.Categories[int(v)%len(tax.Categories)].Name
		}
		resp.Results = append(resp.Results, Result{RecordID: it.RecordID, Category: cat,
			Sentiment: Sentiments[int(v>>8)%3], Confidence: 0.5})
	}
	return resp, nil
}

// waitTokens blocks until the TPM bucket (refilled continuously, in scaled time) has n tokens.
func (s *Sim) waitTokens(ctx context.Context, n int) error {
	if s.TPM <= 0 {
		return nil
	}
	rate := float64(s.TPM) / 60 / s.TimeScale // tokens per real second
	for {
		s.mu.Lock()
		now := time.Now()
		s.tokens = math.Min(float64(s.TPM), s.tokens+now.Sub(s.last).Seconds()*rate)
		s.last = now
		if s.tokens >= float64(n) || s.tokens >= float64(s.TPM) {
			s.tokens -= float64(n)
			s.mu.Unlock()
			return nil
		}
		need := (float64(n) - s.tokens) / rate
		s.mu.Unlock()
		select {
		case <-time.After(time.Duration(need * float64(time.Second))):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
