#!/usr/bin/env bash
# The streaming idea with plain Unix pipes (one mapper, one reducer).
# Run from the project root:  bash scripts/run_with_pipes.sh
set -euo pipefail
IN=${1:-data/01_cybersecurity_logs.csv}
OUT=${2:-outputs/pipes}
mkdir -p "$OUT"
# Sort on the key only (field 1), in byte order, like Hadoop.
shuffle() { LC_ALL=C sort -t "$(printf '\t')" -k1,1; }

python3 src/clean_mapper.py     < "$IN"             2>/dev/null | shuffle | python3 src/clean_reducer.py 2>/dev/null > "$OUT/clean.tsv"
python3 src/aggregate_mapper.py < "$OUT/clean.tsv"  | shuffle | python3 src/sum_reducer.py > "$OUT/counts.tsv"
python3 src/topk_mapper.py      < "$OUT/counts.tsv" | shuffle | python3 src/topk_reducer.py --k 5 > "$OUT/topk.tsv"
python3 src/basket_mapper.py    < "$OUT/clean.tsv"  | shuffle | python3 src/basket_reducer.py 2>/dev/null > "$OUT/baskets.tsv"
echo "clean records: $(grep -c '^CLEAN' "$OUT/clean.tsv")"
echo "count keys:    $(wc -l < "$OUT/counts.tsv")"
echo "top-k rows:    $(wc -l < "$OUT/topk.tsv")"
echo "baskets:       $(wc -l < "$OUT/baskets.tsv")"
