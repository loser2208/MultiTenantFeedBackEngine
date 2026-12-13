// Package eval measures classification quality and cost on labelled data.
package eval

import (
	"math/rand/v2"
	"sort"
)

// ClassScore is precision/recall/F1 for one label.
type ClassScore struct {
	Label     string  `json:"label"`
	Support   int     `json:"support"`
	Precision float64 `json:"precision"`
	Recall    float64 `json:"recall"`
	F1        float64 `json:"f1"`
}

// Scores computes per-class scores, macro-F1 and accuracy. Labels absent from gold but
// predicted still count against precision (they appear with support 0).
func Scores(gold, pred []string) (classes []ClassScore, macroF1, accuracy float64) {
	tp, fp, fn, sup := map[string]int{}, map[string]int{}, map[string]int{}, map[string]int{}
	correct := 0
	for i := range gold {
		sup[gold[i]]++
		if gold[i] == pred[i] {
			tp[gold[i]]++
			correct++
		} else {
			fp[pred[i]]++
			fn[gold[i]]++
		}
	}
	labels := map[string]bool{}
	for l := range sup {
		labels[l] = true
	}
	for l := range fp {
		labels[l] = true
	}
	var sum float64
	var n int
	for l := range labels {
		c := ClassScore{Label: l, Support: sup[l]}
		if d := tp[l] + fp[l]; d > 0 {
			c.Precision = float64(tp[l]) / float64(d)
		}
		if d := tp[l] + fn[l]; d > 0 {
			c.Recall = float64(tp[l]) / float64(d)
		}
		if c.Precision+c.Recall > 0 {
			c.F1 = 2 * c.Precision * c.Recall / (c.Precision + c.Recall)
		}
		classes = append(classes, c)
		if sup[l] > 0 { // macro over gold labels
			sum += c.F1
			n++
		}
	}
	sort.Slice(classes, func(i, j int) bool { return classes[i].Label < classes[j].Label })
	if n > 0 {
		macroF1 = sum / float64(n)
	}
	if len(gold) > 0 {
		accuracy = float64(correct) / float64(len(gold))
	}
	return classes, macroF1, accuracy
}

// CI is a percentile bootstrap confidence interval.
type CI struct {
	Point float64 `json:"point"`
	Lo    float64 `json:"lo"`
	Hi    float64 `json:"hi"`
}

// BootstrapMacroF1 resamples test items with replacement (95% percentile interval).
func BootstrapMacroF1(gold, pred []string, iters int, seed uint64) CI {
	_, point, _ := Scores(gold, pred)
	r := rand.New(rand.NewPCG(seed, 1))
	vals := make([]float64, iters)
	g, p := make([]string, len(gold)), make([]string, len(gold))
	for it := 0; it < iters; it++ {
		for i := range gold {
			k := r.IntN(len(gold))
			g[i], p[i] = gold[k], pred[k]
		}
		_, vals[it], _ = Scores(g, p)
	}
	return CI{Point: point, Lo: percentile(vals, 0.025), Hi: percentile(vals, 0.975)}
}

// PairedBootstrapDiff gives a CI for macroF1(B) - macroF1(A) on the SAME test items,
// resampling items jointly — the right test when two systems saw identical inputs.
func PairedBootstrapDiff(gold, predA, predB []string, iters int, seed uint64) CI {
	_, fa, _ := Scores(gold, predA)
	_, fb, _ := Scores(gold, predB)
	r := rand.New(rand.NewPCG(seed, 2))
	vals := make([]float64, iters)
	g, a, b := make([]string, len(gold)), make([]string, len(gold)), make([]string, len(gold))
	for it := 0; it < iters; it++ {
		for i := range gold {
			k := r.IntN(len(gold))
			g[i], a[i], b[i] = gold[k], predA[k], predB[k]
		}
		_, x, _ := Scores(g, a)
		_, y, _ := Scores(g, b)
		vals[it] = y - x
	}
	return CI{Point: fb - fa, Lo: percentile(vals, 0.025), Hi: percentile(vals, 0.975)}
}

func percentile(v []float64, q float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := append([]float64(nil), v...)
	sort.Float64s(s)
	i := int(q * float64(len(s)-1))
	return s[i]
}

// Percentile is exported for latency reporting.
func Percentile(v []float64, q float64) float64 { return percentile(v, q) }
