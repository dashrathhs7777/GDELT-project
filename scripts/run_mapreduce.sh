#!/usr/bin/env bash
# Hadoop Streaming job over the staged files in HDFS: counts per country|month|group.
# The reducer doubles as the combiner. Prints wall-clock seconds at the end.
here="$(cd "$(dirname "$0")/.." && pwd)"
source "$here/scripts/stack.sh" env
work="$GP_HOME/work"; mkdir -p "$work"
cp "$here/src/gdelt_pulse/mapreduce/mapper.py" "$here/src/gdelt_pulse/mapreduce/reducer.py" "$work/"
in="${1:-/gdelt/raw}"; out="${2:-/gdelt/mr/country_month_group}"
hdfs dfs -rm -r -f -skipTrash "$out" >/dev/null 2>&1
# The LocalJobRunner runs 4 map tasks as threads inside this one JVM, each with its own sort
# buffer, so the client heap must hold all of them (the daemons keep their small heaps).
export HADOOP_HEAPSIZE_MAX=1g
start=$(date +%s.%N)
hadoop jar "$HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-$HADOOP_V.jar" \
  -D mapreduce.job.name=gdelt_country_month_group \
  -D mapreduce.job.reduces=2 \
  -D mapreduce.task.io.sort.mb=32 \
  -files "$work/mapper.py,$work/reducer.py" \
  -mapper "python3 mapper.py" -combiner "python3 reducer.py" -reducer "python3 reducer.py" \
  -input "$in" -output "$out" 2>&1 | grep -E "Map input records|Map output records|Combine (input|output) records|Reduce (input|output) records|completed successfully|ERROR|Exception"
end=$(date +%s.%N)
hdfs dfs -ls "$out" | tail -3
printf "mapreduce runtime: %.1fs\n" "$(echo "$end - $start" | bc)"
