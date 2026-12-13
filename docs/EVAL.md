# Classification evaluation: method and caveats

`tributary eval` measures what a classifier is worth on labelled data: quality, cost and latency.
It is built so the numbers are hard to over-read.

## What it reports

| Metric | Why |
|---|---|
| Accuracy | Familiar, but dominated by frequent classes |
| **Macro-F1 with a 95% bootstrap CI** (1,000 resamples of test items) | Every class counts equally; the CI shows how much is noise |
| Per-class P/R/F1, five weakest classes, top confusions | Where it fails, not just how much |
| **Paired bootstrap CI on the macro-F1 difference** (B − A) | Two systems scored on the *same* items: resampling items jointly is the right test. If the CI excludes 0, the difference is real at this sample size |
| $ / 1k items | From actual API token usage (cache reads and writes priced separately), not estimates |
| Batch latency p50 / p95 | One provider call per batch of `--batch` items |
| Answered / items | Unanswered items (failed batches, invalid categories) count as **wrong** |

## Fairness of the comparison (stated in every report)

- **baseline**: TF-IDF (unigrams + bigrams, light stemming) with nearest centroid. **Supervised**
  on the train split. Free, deterministic, sub-millisecond.
- **claude**: **zero-shot** from category names (and descriptions where available). It never sees
  the training data. Structured outputs force the category into the taxonomy enum.

So a "supervised cheap model vs zero-shot LLM" comparison is not apples to apples, and the
report says so. In production, the zero-shot property is the point: a customer's new taxonomy
works on day one, with no labelling.

## Data

- **Banking77** (PolyAI, CC-BY-4.0): 13,083 customer-support utterances, 77 fine-grained intents.
  It has an official train/test split. It is fetched by `scripts/fetch_banking77.sh`, not vendored.
  77 near-neighbour classes (for example `card_arrival` vs `card_delivery_estimate`) make it hard.
- **Synthetic** (`--synthetic N`): template-generated SaaS feedback. **It is a smoke test of the
  harness only**: templates are trivially separable, so any supervised model scores ~1.0. The
  report prints a warning, and no claim in this repo uses synthetic accuracy.

## Running it

```bash
./scripts/fetch_banking77.sh                      # downloads ~1 MB from GitHub (PolyAI repo)
./bin/tributary eval --data data/banking77/train.csv --test data/banking77/test.csv \
    --provider baseline --out results/eval_banking77_baseline.json
# Billed: cap the test set. --limit draws a stratified, seeded subsample.
ant auth login   # or: export ANTHROPIC_API_KEY=...
TRIBUTARY_CLAUDE_MODEL=claude-haiku-5-5 ./bin/tributary eval \
    --data data/banking77/train.csv --test data/banking77/test.csv \
    --provider baseline,claude --limit 500 --out results/eval_banking77.json
```

Cost check before running: 500 items × ~70 tokens is about 35k input + ~12k output tokens. That
is roughly a few cents on Haiku 5.5 and well under a dollar on Opus 5.5, plus the cached
taxonomy prompt.

## Not evaluated

- **Sentiment**: neither dataset has sentiment labels, so no sentiment number is reported.
- **Drift over time / taxonomy changes**: out of scope. The pipeline re-classifies on taxonomy
  change (`reclassify --dry-run` prices it first), but quality across versions is not measured.
