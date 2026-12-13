package classify

import (
	"context"
	"math"
	"sort"
	"strings"
	"sync"
	"unicode"

	"tributary/internal/tenant"
)

// Baseline is an offline classifier: TF-IDF vectors and nearest centroid (cosine), plus a
// small lexicon for sentiment. It exists so the system runs, tests and evaluates with no API
// key, and as the honest bar a zero-shot LLM has to beat in the eval.
//
// Per tenant it trains on labelled examples when given (Train), otherwise on the taxonomy's
// category names + descriptions (weak, keyword-level).
type Baseline struct {
	mu     sync.Mutex
	models map[string]*TFIDF // key: tenant@taxonomyVersion
	// Examples optionally supplies labelled training text per tenant: text → category.
	Examples map[string][]Labelled
}

type Labelled struct{ Text, Label string }

func (b *Baseline) Name() string             { return "baseline" }
func (b *Baseline) Model() string            { return "tfidf-centroid" }
func (b *Baseline) PromptVersion() string    { return "tfidf-v1" }
func (b *Baseline) CostUSD(int, int) float64 { return 0 }

func (b *Baseline) Classify(_ context.Context, tax tenant.Taxonomy, items []Item) (Response, error) {
	if len(items) == 0 {
		return Response{}, nil
	}
	m := b.model(items[0].TenantID, tax)
	resp := Response{}
	for _, it := range items {
		label, score := m.Predict(it.Text)
		resp.Results = append(resp.Results, Result{RecordID: it.RecordID, Category: label,
			Sentiment: LexiconSentiment(it.Text), Confidence: score})
	}
	return resp, nil
}

func (b *Baseline) model(tenantID string, tax tenant.Taxonomy) *TFIDF {
	key := tenantID + "@" + itoa(tax.Version)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.models == nil {
		b.models = map[string]*TFIDF{}
	}
	if m, ok := b.models[key]; ok {
		return m
	}
	var train []Labelled
	if ex := b.Examples[tenantID]; len(ex) > 0 {
		train = ex
	} else {
		for _, c := range tax.Categories {
			train = append(train, Labelled{Text: strings.ReplaceAll(c.Name, "_", " ") + " " + c.Description, Label: c.Name})
		}
	}
	m := TrainTFIDF(train)
	b.models[key] = m
	return m
}

// TFIDF is a nearest-centroid classifier over L2-normalised TF-IDF vectors.
type TFIDF struct {
	idf       map[string]float64
	labels    []string
	centroids []map[string]float64
}

func TrainTFIDF(data []Labelled) *TFIDF {
	df := map[string]int{}
	docs := make([][]string, len(data))
	for i, d := range data {
		docs[i] = Tokenize(d.Text)
		seen := map[string]bool{}
		for _, w := range docs[i] {
			if !seen[w] {
				df[w]++
				seen[w] = true
			}
		}
	}
	m := &TFIDF{idf: map[string]float64{}}
	n := float64(len(data))
	for w, c := range df {
		m.idf[w] = math.Log((1+n)/(1+float64(c))) + 1
	}
	byLabel := map[string]map[string]float64{}
	for i, d := range data {
		v := m.vector(docs[i])
		c := byLabel[d.Label]
		if c == nil {
			c = map[string]float64{}
			byLabel[d.Label] = c
		}
		for w, x := range v {
			c[w] += x
		}
	}
	for l := range byLabel {
		m.labels = append(m.labels, l)
	}
	sort.Strings(m.labels)
	for _, l := range m.labels {
		m.centroids = append(m.centroids, normalise(byLabel[l]))
	}
	return m
}

func (m *TFIDF) vector(toks []string) map[string]float64 {
	tf := map[string]float64{}
	for _, w := range toks {
		if _, ok := m.idf[w]; ok {
			tf[w]++
		}
	}
	for w := range tf {
		tf[w] = (1 + math.Log(tf[w])) * m.idf[w]
	}
	return normalise(tf)
}

// Predict returns the best label and its cosine similarity.
func (m *TFIDF) Predict(text string) (string, float64) {
	if len(m.labels) == 0 {
		return "", 0
	}
	v := m.vector(Tokenize(text))
	best, bestScore := 0, -1.0
	for i, c := range m.centroids {
		s := 0.0
		for w, x := range v {
			s += x * c[w]
		}
		if s > bestScore {
			best, bestScore = i, s
		}
	}
	if bestScore <= 0 {
		// No vocabulary overlap with any class: say so instead of returning an arbitrary
		// argmax (which silently piles every unknown text into one category).
		return Uncategorized, 0
	}
	return m.labels[best], bestScore
}

// Uncategorized is the baseline's answer when a text shares no terms with any category.
const Uncategorized = "uncategorized"

func normalise(v map[string]float64) map[string]float64 {
	var n float64
	for _, x := range v {
		n += x * x
	}
	if n == 0 {
		return v
	}
	n = math.Sqrt(n)
	for w := range v {
		v[w] /= n
	}
	return v
}

var stop = map[string]bool{}

func init() {
	for _, w := range strings.Fields("a an the and or but if to of in on for with at by from is are was were be been am i me my we our you your it its this that these those do does did have has had can could would should will just so not no yes") {
		stop[w] = true
	}
}

// Tokenize lowercases and splits on non-alphanumerics, dropping stop words, and adds
// word bigrams (cheap phrase signal: "card declined" ≠ "card" + "declined").
func Tokenize(s string) []string {
	words := strings.FieldsFunc(strings.ToLower(s), func(r rune) bool { return !unicode.IsLetter(r) && !unicode.IsDigit(r) })
	var out []string
	prev := ""
	for _, w := range words {
		if stop[w] || len(w) < 2 {
			prev = ""
			continue
		}
		w = Stem(w)
		out = append(out, w)
		if prev != "" {
			out = append(out, prev+"_"+w)
		}
		prev = w
	}
	return out
}

// Stem is a tiny suffix stripper so "charged", "charges" and "charge" share a feature.
// Crude but deterministic; a Porter stemmer would be the next step if the baseline mattered.
func Stem(w string) string {
	switch {
	case len(w) > 4 && strings.HasSuffix(w, "ies"):
		w = w[:len(w)-3] + "y"
	case len(w) > 5 && strings.HasSuffix(w, "ing"):
		w = w[:len(w)-3]
	case len(w) > 4 && strings.HasSuffix(w, "ed"):
		w = w[:len(w)-2]
	case len(w) > 3 && strings.HasSuffix(w, "s") && !strings.HasSuffix(w, "ss"):
		w = w[:len(w)-1]
	}
	if len(w) > 4 && strings.HasSuffix(w, "e") {
		w = w[:len(w)-1]
	}
	return w
}

var (
	positive = map[string]bool{}
	negative = map[string]bool{}
)

func init() {
	for _, w := range strings.Fields("love great awesome amazing excellent good nice thanks thank helpful fast easy happy perfect smooth intuitive fantastic") {
		positive[w] = true
	}
	for _, w := range strings.Fields("hate bad terrible awful broken bug crash crashes slow error errors fail fails failed failing frustrating annoying confusing useless worst cannot cant wrong missing lost declined stuck refund problem issue issues") {
		negative[w] = true
	}
}

// LexiconSentiment is deliberately simple; it is a baseline, not a claim.
func LexiconSentiment(text string) string {
	score := 0
	for _, w := range strings.FieldsFunc(strings.ToLower(text), func(r rune) bool { return !unicode.IsLetter(r) }) {
		if positive[w] {
			score++
		}
		if negative[w] {
			score--
		}
	}
	switch {
	case score > 0:
		return "positive"
	case score < 0:
		return "negative"
	}
	return "neutral"
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	p := len(b)
	neg := i < 0
	if neg {
		i = -i
	}
	for i > 0 {
		p--
		b[p] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		p--
		b[p] = '-'
	}
	return string(b[p:])
}
