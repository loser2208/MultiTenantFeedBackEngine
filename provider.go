// Package classify is Tributary's inference platform: it turns records pending
// classification into (category, sentiment) under a per-tenant taxonomy, fairly across
// tenants (DRR in token units), within budget, with caching and cost accounting.
package classify

import (
	"context"
	"strings"
	"unicode/utf8"

	"tributary/internal/tenant"
)

// Item is one record to classify.
type Item struct {
	TenantID    string
	RecordID    string
	Text        string
	ContentHash string
	EstTokens   int
}

// Result is the classification of one item.
type Result struct {
	RecordID   string
	Category   string
	Sentiment  string // positive | neutral | negative
	Confidence float64
}

// Response of one provider call (one batch).
type Response struct {
	Results   []Result
	TokensIn  int
	TokensOut int
	// Cost is the exact cost when the provider knows it (e.g. prompt-cache discounts);
	// zero means "price TokensIn/TokensOut with CostUSD".
	Cost float64
}

// Provider classifies a batch of one tenant's items against its taxonomy.
type Provider interface {
	Name() string
	Model() string
	// PromptVersion changes whenever the prompt/algorithm changes; it is part of the cache key.
	PromptVersion() string
	Classify(ctx context.Context, tax tenant.Taxonomy, items []Item) (Response, error)
	// CostUSD prices a call.
	CostUSD(tokensIn, tokensOut int) float64
}

// Sentiments is the closed set every provider must emit.
var Sentiments = []string{"positive", "neutral", "negative"}

// EstimateTokens is a cheap, provider-independent size estimate (~4 chars/token, plus
// per-item framing). It drives DRR cost and budget reservation, so it only needs to be
// proportional, not exact; settle uses real usage.
func EstimateTokens(text string) int {
	return utf8.RuneCountInString(text)/4 + 24
}

func validSentiment(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	for _, v := range Sentiments {
		if s == v {
			return s
		}
	}
	return "neutral"
}
