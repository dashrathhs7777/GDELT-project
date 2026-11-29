#!/usr/bin/env bash
# Two-stage Hadoop Streaming job that removes duplicates before counting (task 15).
#   scripts/run_mapreduce_dedupe.sh [in] [mid] [out]           repeated event IDs
#   NEAR=1 scripts/run_mapreduce_dedupe.sh [in] [mid] [out]    near-duplicates: same day, actors,
#        event code and place (schema.NEAR_DUP_KEY); default output .../country_month_group_distinct
#   stage 1: key = GLOBALEVENTID, keep one record per ID   -> /gdelt/mr/dedupe_stage1
#   stage 2: identity map, sum per country|month|group     -> /gdelt/mr/country_month_group_dedup
# Its output has the same format as scripts/run_mapreduce.sh, so verify_engines.py can compare it
# with Spark (which also drops repeated IDs across the whole slice).
here="$(cd "$(dirname "$0")/.." && pwd)"
source "$here/scripts/stack.sh" env
work="$GP_HOME/work"; mkdir -p "$work"
mr="$here/src/gdelt_pulse/mapreduce"
cp "$mr/mapper.py" "$mr/reducer.py" "$mr/dedupe_mapper.py" "$mr/dedupe_reducer.py" "$work/"
flag=""; default_out=/gdelt/mr/country_month_group_dedup
if [ "${NEAR:-0}" = "1" ]; then flag=" --near"; default_out=/gdelt/mr/country_month_group_distinct; fi
in="${1:-/gdelt/raw}"; mid="${2:-/gdelt/mr/dedupe_stage1}"; out="${3:-$default_out}"
hdfs dfs -rm -r -f -skipTrash "$mid" "$out" >/dev/null 2>&1
export HADOOP_HEAPSIZE_MAX=1g
jar="$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-$HADOOP_V.jar"
show='Map input records|Map output records|Combine (input|output) records|Reduce (input|output) records|completed successfully|ERROR|Exception'
start=$(date +%s.%N)
hadoop jar "$jar" -D mapreduce.job.name=gdelt_dedupe_stage1 -D mapreduce.job.reduces=2 \
  -D mapreduce.task.io.sort.mb=32 \
  -files "$work/mapper.py,$work/dedupe_mapper.py,$work/dedupe_reducer.py" \
  -mapper "python3 dedupe_mapper.py$flag" -combiner "python3 dedupe_reducer.py --combine" \
  -reducer "python3 dedupe_reducer.py" -input "$in" -output "$mid" 2>&1 | grep -E "$show"
hadoop jar "$jar" -D mapreduce.job.name=gdelt_dedupe_stage2 -D mapreduce.job.reduces=2 \
  -files "$work/reducer.py" \
  -mapper cat -combiner "python3 reducer.py" -reducer "python3 reducer.py" \
  -input "$mid" -output "$out" 2>&1 | grep -E "$show"
end=$(date +%s.%N)
hdfs dfs -ls "$out" | tail -3
printf "mapreduce (two-stage dedupe) runtime: %.1fs\n" "$(echo "$end - $start" | bc)"
