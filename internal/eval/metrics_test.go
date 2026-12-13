package eval

import (
	"math"
	"testing"
)

func TestScores(t *testing.T) {
	gold := []string{"a", "a", "b", "b"}
	pred := []string{"a", "b", "b", "b"}
	cls, macro, acc := Scores(gold, pred)
	// a: P=1 R=.5 F1=.667 ; b: P=.667 R=1 F1=.8 ; macro=.733
	if math.Abs(macro-0.7333) > 1e-3 || acc != 0.75 || len(cls) != 2 {
		t.Fatalf("macro=%v acc=%v cls=%v", macro, acc, cls)
	}
}

func TestPairedBootstrapDetectsRealDifference(t *testing.T) {
	var gold, weak, strong []string
	for i := 0; i < 400; i++ {
		l := []string{"x", "y", "z", "w"}[i%4]
		gold = append(gold, l)
		strong = append(strong, l)
		if i%3 == 0 {
			weak = append(weak, "x")
		} else {
			weak = append(weak, l)
		}
	}
	d := PairedBootstrapDiff(gold, weak, strong, 500, 1)
	if !(d.Lo > 0 && d.Point > 0) {
		t.Fatalf("expected strictly positive diff CI, got %+v", d)
	}
	same := PairedBootstrapDiff(gold, strong, strong, 200, 1)
	if same.Lo != 0 || same.Hi != 0 {
		t.Fatalf("identical systems must have zero diff, got %+v", same)
	}
}

func TestSplitStratified(t *testing.T) {
	var data []Example
	for i := 0; i < 100; i++ {
		data = append(data, Example{Text: "t", Label: []string{"a", "b"}[i%2]})
	}
	data = append(data, Example{"rare1", "c"}, Example{"rare2", "c"})
	train, test := Split(data, 0.2, 1)
	if len(train)+len(test) != len(data) {
		t.Fatal("lost items")
	}
	seen := map[string]bool{}
	for _, e := range test {
		seen[e.Label] = true
	}
	if !seen["a"] || !seen["b"] || !seen["c"] {
		t.Fatalf("not stratified: %v", seen)
	}
}
