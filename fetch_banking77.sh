#!/usr/bin/env bash
# Downloads the Banking77 intent dataset (PolyAI, CC-BY-4.0; 13,083 customer-support
# utterances, 77 labels) into data/banking77/. Only run this yourself, deliberately.
#   Paper: Casanueva et al., "Efficient Intent Detection with Dual Sentence Encoders" (2020)
set -euo pipefail
cd "$(dirname "$0")/.."
dir=data/banking77
mkdir -p "$dir"
base=https://raw.githubusercontent.com/PolyAI-LDN/task-specific-datasets/master/banking_data
for f in train.csv test.csv; do
  curl -fsSL "$base/$f" -o "$dir/$f"
done
wc -l "$dir"/*.csv
cat <<MSG

Run the offline baseline (free):
  ./bin/tributary eval --data $dir/train.csv --test $dir/test.csv --provider baseline --out results/eval_banking77_baseline.json

Compare with Claude on a capped, stratified test subset (billed — check the cost first):
  ./bin/tributary eval --data $dir/train.csv --test $dir/test.csv --provider baseline,claude --limit 500 --out results/eval_banking77.json
MSG
