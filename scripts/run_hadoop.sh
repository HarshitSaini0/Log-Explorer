#!/usr/bin/env bash
# Run the main jobs with Hadoop Streaming. Run from the project root.
#   HADOOP_STREAMING_JAR=/path/to/hadoop-streaming.jar bash scripts/run_hadoop.sh [local_input.csv]
# NOTE: written for Hadoop 3.x. It has not been run on a real cluster by this project.
set -euo pipefail

INPUT=${1:-data/01_cybersecurity_logs.csv}
BASE=${HDFS_BASE:-cyberlog}
REDUCERS=${REDUCERS:-2}
JAR=${HADOOP_STREAMING_JAR:?Set HADOOP_STREAMING_JAR to the hadoop-streaming jar}
FILES=$(ls src/*.py | paste -sd, -)

# stream NAME INPUT MAPPER REDUCER [COMBINER] [extra side file]
stream() {
  local name=$1 input=$2 mapper=$3 reducer=$4 combiner=${5:-} side=${6:-}
  local files=$FILES
  [ -n "$side" ] && files="$files,$side"
  hdfs dfs -rm -r -f "$BASE/$name" >/dev/null
  local cmd=(hadoop jar "$JAR"
    -D "mapreduce.job.name=cyberlog-$name"
    -D "mapreduce.job.reduces=$REDUCERS"
    -files "$files"
    -input "$input" -output "$BASE/$name"
    -mapper "python3 $mapper" -reducer "python3 $reducer")
  [ -n "$combiner" ] && cmd+=(-combiner "python3 $combiner")
  "${cmd[@]}"
}

hdfs dfs -mkdir -p "$BASE/input"
hdfs dfs -put -f "$INPUT" "$BASE/input/logs.csv"

stream clean     "$BASE/input/logs.csv" "clean_mapper.py" "clean_reducer.py"
stream aggregate "$BASE/clean" "aggregate_mapper.py --window-hours 6" "sum_reducer.py" "sum_reducer.py"
stream topk      "$BASE/aggregate" "topk_mapper.py" "topk_reducer.py --k 5" "topk_reducer.py --k 5"
stream baskets   "$BASE/clean" "basket_mapper.py --window-hours 6" "basket_reducer.py" "basket_combiner.py"

N=$(hdfs dfs -cat "$BASE/baskets/part-*" | wc -l | tr -d ' ')
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
for k in 1 2 3; do
  mapper="itemset_mapper.py --k $k"
  side=""
  if [ "$k" -gt 1 ]; then
    side="$TMP/frequent_$((k-1)).tsv"
    [ -s "$side" ] || break
    mapper="$mapper --previous frequent_$((k-1)).tsv"
  fi
  stream "apriori_$k" "$BASE/baskets" "$mapper" "sum_reducer.py" "sum_reducer.py" "$side"
  hdfs dfs -cat "$BASE/apriori_$k/part-*" \
    | python3 src/filter_frequent.py --baskets "$N" --min-support 0.30 > "$TMP/frequent_$k.tsv"
  echo "--- frequent itemsets of size $k (of $N baskets)"
  cat "$TMP/frequent_$k.tsv"
done

echo "--- Top-5 results"
hdfs dfs -cat "$BASE/topk/part-*"
