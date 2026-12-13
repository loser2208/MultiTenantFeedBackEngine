package eval

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"tributary/internal/classify"
	"tributary/internal/config"
	"tributary/internal/synth"
	"tributary/internal/tenant"
)

// Example is one labelled text.
type Example struct{ Text, Label string }

// LoadCSV reads a CSV with `text` and `label` (or `category`) columns.
func LoadCSV(path string) ([]Example, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	head, err := r.Read()
	if err != nil {
		return nil, err
	}
	ti, li := -1, -1
	for i, h := range head {
		switch strings.ToLower(strings.TrimSpace(h)) {
		case "text":
			ti = i
		case "label", "category":
			li = i
		}
	}
	if ti < 0 || li < 0 {
		return nil, errors.New("CSV needs `text` and `label` columns")
	}
	var out []Example
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if max(ti, li) < len(rec) && rec[ti] != "" {
			out = append(out, Example{Text: rec[ti], Label: strings.TrimSpace(rec[li])})
		}
	}
	return out, nil
}

// Split shuffles with a seed and stratifies by label so every class appears in both splits.
func Split(data []Example, testFrac float64, seed uint64) (train, test []Example) {
	by := map[string][]Example{}
	var labels []string
	for _, e := range data {
		if _, ok := by[e.Label]; !ok {
			labels = append(labels, e.Label)
		}
		by[e.Label] = append(by[e.Label], e)
	}
	sort.Strings(labels)
	r := rand.New(rand.NewPCG(seed, 3))
	for _, l := range labels {
		xs := by[l]
		r.Shuffle(len(xs), func(i, j int) { xs[i], xs[j] = xs[j], xs[i] })
		k := int(float64(len(xs))*testFrac + 0.5)
		if k == 0 && len(xs) > 1 {
			k = 1
		}
		test = append(test, xs[:k]...)
		train = append(train, xs[k:]...)
	}
	r.Shuffle(len(test), func(i, j int) { test[i], test[j] = test[j], test[i] })
	return train, test
}

// RunResult is the outcome of one provider on the test set.
type RunResult struct {
	Provider    string       `json:"provider"`
	Model       string       `json:"model"`
	Items       int          `json:"items"`
	Answered    int          `json:"answered"`
	Accuracy    float64      `json:"accuracy"`
	MacroF1     CI           `json:"macro_f1"`
	CostUSD     float64      `json:"cost_usd"`
	CostPer1k   float64      `json:"cost_per_1k_items_usd"`
	TokensIn    int          `json:"tokens_in"`
	TokensOut   int          `json:"tokens_out"`
	BatchP50Sec float64      `json:"batch_latency_p50_s"`
	BatchP95Sec float64      `json:"batch_latency_p95_s"`
	Classes     []ClassScore `json:"per_class"`
	Worst       []ClassScore `json:"worst_classes"`
	Confusions  []Confusion  `json:"top_confusions"`
	predictions []string
}

type Confusion struct {
	Gold, Pred string
	Count      int
}

// Run classifies the test set in batches with bounded concurrency.
func Run(ctx context.Context, p classify.Provider, tax tenant.Taxonomy, test []Example, batch, concurrency int) (*RunResult, error) {
	res := &RunResult{Provider: p.Name(), Model: p.Model(), Items: len(test)}
	pred := make([]string, len(test))
	var mu sync.Mutex
	var lat []float64
	var firstErr error
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	for start := 0; start < len(test); start += batch {
		end := min(start+batch, len(test))
		items := make([]classify.Item, 0, end-start)
		for i := start; i < end; i++ {
			items = append(items, classify.Item{TenantID: "eval", RecordID: fmt.Sprint(i), Text: test[i].Text, EstTokens: classify.EstimateTokens(test[i].Text)})
		}
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			t0 := time.Now()
			var resp classify.Response
			var err error
			for attempt := 0; attempt < 3; attempt++ {
				if resp, err = p.Classify(ctx, tax, items); err == nil {
					break
				}
				time.Sleep(time.Duration(attempt+1) * time.Second)
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			lat = append(lat, time.Since(t0).Seconds())
			c := resp.Cost
			if c == 0 {
				c = p.CostUSD(resp.TokensIn, resp.TokensOut)
			}
			res.CostUSD += c
			res.TokensIn += resp.TokensIn
			res.TokensOut += resp.TokensOut
			for _, r := range resp.Results {
				var i int
				fmt.Sscan(r.RecordID, &i)
				pred[i] = r.Category
			}
		}()
		if ctx.Err() != nil {
			break
		}
	}
	wg.Wait()
	if firstErr != nil && len(lat) == 0 {
		return nil, firstErr
	}
	gold := make([]string, len(test))
	for i, e := range test {
		gold[i] = e.Label
		if pred[i] != "" {
			res.Answered++
		} else {
			pred[i] = "<no answer>" // unanswered counts as wrong
		}
	}
	res.predictions = pred
	res.Classes, _, res.Accuracy = Scores(gold, pred)
	res.MacroF1 = BootstrapMacroF1(gold, pred, 1000, 7)
	if res.Items > 0 {
		res.CostPer1k = res.CostUSD / float64(res.Items) * 1000
	}
	res.BatchP50Sec, res.BatchP95Sec = Percentile(lat, 0.5), Percentile(lat, 0.95)
	worst := append([]ClassScore(nil), res.Classes...)
	sort.Slice(worst, func(i, j int) bool { return worst[i].F1 < worst[j].F1 })
	for _, c := range worst {
		if c.Support > 0 && len(res.Worst) < 5 {
			res.Worst = append(res.Worst, c)
		}
	}
	conf := map[[2]string]int{}
	for i := range gold {
		if gold[i] != pred[i] {
			conf[[2]string{gold[i], pred[i]}]++
		}
	}
	for k, n := range conf {
		res.Confusions = append(res.Confusions, Confusion{k[0], k[1], n})
	}
	sort.Slice(res.Confusions, func(i, j int) bool { return res.Confusions[i].Count > res.Confusions[j].Count })
	if len(res.Confusions) > 8 {
		res.Confusions = res.Confusions[:8]
	}
	return res, firstErr
}

// Report is the full eval output.
type Report struct {
	Dataset     string       `json:"dataset"`
	Synthetic   bool         `json:"synthetic"`
	Train       int          `json:"train_items"`
	Test        int          `json:"test_items"`
	Labels      int          `json:"labels"`
	Seed        uint64       `json:"seed"`
	Runs        []*RunResult `json:"runs"`
	DiffMacroF1 *CI          `json:"diff_macro_f1_second_minus_first,omitempty"`
	Notes       []string     `json:"notes"`
}

// Cmd implements `tributary eval`.
func Cmd(ctx context.Context, cfg config.Config, args []string) error {
	fs := flag.NewFlagSet("eval", flag.ExitOnError)
	data := fs.String("data", "", "labelled CSV with text,label columns (split with --test-frac unless --test is given)")
	testFile := fs.String("test", "", "optional official test CSV; --data is then used only for training")
	synthetic := fs.Int("synthetic", 0, "instead of --data, generate N SYNTHETIC items (smoke test only)")
	providers := fs.String("provider", "baseline", "comma-separated: baseline,claude")
	testFrac := fs.Float64("test-frac", 0.2, "fraction held out for testing")
	limit := fs.Int("limit", 0, "cap the number of test items (controls LLM spend)")
	batch := fs.Int("batch", 10, "items per provider call")
	conc := fs.Int("concurrency", 4, "concurrent provider calls")
	seed := fs.Uint64("seed", 42, "split seed")
	out := fs.String("out", "", "write JSON report here")
	fs.Parse(args)

	var all []Example
	name := *data
	if *synthetic > 0 {
		g := synth.New(*seed, false)
		for i := 0; i < *synthetic; i++ {
			it := g.Next()
			all = append(all, Example{it.Text, it.Category})
		}
		name = fmt.Sprintf("synthetic(%d)", *synthetic)
	} else {
		if *data == "" {
			return errors.New("--data or --synthetic is required (see scripts/fetch_banking77.sh)")
		}
		var err error
		if all, err = LoadCSV(*data); err != nil {
			return err
		}
	}
	var train, test []Example
	if *testFile != "" {
		t, err := LoadCSV(*testFile)
		if err != nil {
			return err
		}
		train, test = all, t
		all = append(append([]Example(nil), all...), t...)
		// Deterministic, stratified subsample when --limit caps an official test set.
		if *limit > 0 && len(test) > *limit {
			_, test = Split(test, float64(*limit)/float64(len(test)), *seed)
		}
	} else {
		train, test = Split(all, *testFrac, *seed)
	}
	if *limit > 0 && len(test) > *limit {
		test = test[:*limit]
	}
	labels := map[string]bool{}
	for _, e := range all {
		labels[e.Label] = true
	}
	var tax tenant.Taxonomy
	tax.Version = 1
	var names []string
	for l := range labels {
		names = append(names, l)
	}
	sort.Strings(names)
	for _, l := range names {
		tax.Categories = append(tax.Categories, tenant.Category{Name: l, Description: humanize(l)})
	}
	if *synthetic > 0 {
		tax.Categories = synth.Taxonomy
	}

	rep := &Report{Dataset: filepath.Base(name), Synthetic: *synthetic > 0, Train: len(train), Test: len(test), Labels: len(names), Seed: *seed}
	if rep.Synthetic {
		rep.Notes = append(rep.Notes, "SYNTHETIC template data: smoke test of the harness only — not evidence of accuracy.")
	}
	for _, pn := range strings.Split(*providers, ",") {
		var p classify.Provider
		switch strings.TrimSpace(pn) {
		case "baseline":
			ex := make([]classify.Labelled, len(train))
			for i, e := range train {
				ex[i] = classify.Labelled{Text: e.Text, Label: e.Label}
			}
			p = &classify.Baseline{Examples: map[string][]classify.Labelled{"eval": ex}}
			rep.Notes = append(rep.Notes, "baseline: TF-IDF + nearest centroid, SUPERVISED on the train split.")
		case "claude":
			p = classify.NewClaude(cfg.ClaudeModel, cfg.ClaudeEffort)
			rep.Notes = append(rep.Notes, fmt.Sprintf("claude (%s, effort=%s): ZERO-SHOT from label names only; never sees the train split.", cfg.ClaudeModel, cfg.ClaudeEffort))
		default:
			return fmt.Errorf("unknown provider %q", pn)
		}
		fmt.Fprintf(os.Stderr, "running %s on %d test items…\n", p.Name(), len(test))
		res, err := Run(ctx, p, tax, test, *batch, *conc)
		if err != nil && res == nil {
			return fmt.Errorf("%s: %w", p.Name(), err)
		}
		if err != nil {
			rep.Notes = append(rep.Notes, fmt.Sprintf("%s: some batches failed (%v); unanswered items count as wrong", p.Name(), err))
		}
		rep.Runs = append(rep.Runs, res)
	}
	if len(rep.Runs) == 2 {
		gold := make([]string, len(test))
		for i, e := range test {
			gold[i] = e.Label
		}
		d := PairedBootstrapDiff(gold, rep.Runs[0].predictions, rep.Runs[1].predictions, 1000, 11)
		rep.DiffMacroF1 = &d
	}
	rep.Notes = append(rep.Notes, "Sentiment is not evaluated: the dataset has no sentiment labels.")
	printReport(os.Stdout, rep)
	if *out != "" {
		os.MkdirAll(filepath.Dir(*out), 0o755)
		b, _ := json.MarshalIndent(rep, "", "  ")
		return os.WriteFile(*out, b, 0o644)
	}
	return nil
}

func humanize(label string) string {
	return strings.ReplaceAll(strings.ReplaceAll(label, "_", " "), "-", " ")
}

func printReport(w io.Writer, r *Report) {
	fmt.Fprintf(w, "\nDataset %s: %d labels, train=%d test=%d (seed %d)\n\n", r.Dataset, r.Labels, r.Train, r.Test, r.Seed)
	fmt.Fprintf(w, "| provider | model | accuracy | macro-F1 [95%% CI] | answered | $ / 1k items | batch p50 |\n|---|---|---|---|---|---|---|\n")
	for _, x := range r.Runs {
		fmt.Fprintf(w, "| %s | %s | %.3f | %.3f [%.3f, %.3f] | %d/%d | $%.4f | %.2fs |\n", x.Provider, x.Model, x.Accuracy,
			x.MacroF1.Point, x.MacroF1.Lo, x.MacroF1.Hi, x.Answered, x.Items, x.CostPer1k, x.BatchP50Sec)
	}
	if r.DiffMacroF1 != nil {
		fmt.Fprintf(w, "\nmacro-F1 difference (%s − %s), paired bootstrap: %+.3f [%+.3f, %+.3f]\n",
			r.Runs[1].Provider, r.Runs[0].Provider, r.DiffMacroF1.Point, r.DiffMacroF1.Lo, r.DiffMacroF1.Hi)
	}
	for _, x := range r.Runs {
		fmt.Fprintf(w, "\n%s — weakest classes:", x.Provider)
		for _, c := range x.Worst {
			fmt.Fprintf(w, " %s(F1=%.2f, n=%d)", c.Label, c.F1, c.Support)
		}
		fmt.Fprintf(w, "\n%s — top confusions:", x.Provider)
		for _, c := range x.Confusions {
			fmt.Fprintf(w, " %s→%s×%d", c.Gold, c.Pred, c.Count)
		}
		fmt.Fprintln(w)
	}
	for _, n := range r.Notes {
		fmt.Fprintln(w, "note:", n)
	}
}
