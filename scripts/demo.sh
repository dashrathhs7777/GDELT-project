#!/usr/bin/env bash
# Guided live demo of Civilization Pulse. Run it in a terminal next to the browser:
#
#   scripts/demo.sh          start at the beginning (checks and starts services first)
#   scripts/demo.sh 4        jump to step 4
#
# Each step prints what to SAY, shows the command, waits for Enter, runs it live, and if the
# command fails or takes too long, shows the saved result from the earlier full run instead.
# At any prompt:  Enter = run   s = skip this step   q = quit
set -u
here="$(cd "$(dirname "$0")/.." && pwd)"
cd "$here"
source scripts/stack.sh env >/dev/null 2>&1
UI=http://localhost:8000
start_at="${1:-0}"

B=$'\e[1m'; D=$'\e[2m'; C=$'\e[36m'; Y=$'\e[33m'; G=$'\e[32m'; R=$'\e[31m'; N=$'\e[0m'
title() { printf "\n${B}${C}━━━ Step %s · %s ━━━${N}\n" "$1" "$2"; }
say()   { printf "${Y}  SAY:${N} %s\n" "$*"; }
note()  { printf "${D}  %s${N}\n" "$*"; }
ok()    { printf "${G}  ✓ %s${N}\n" "$*"; }
bad()   { printf "${R}  ✗ %s${N}\n" "$*"; }
open_ui() { printf "${B}  BROWSER:${N} %s\n" "$1"; xdg-open "$1" >/dev/null 2>&1 & }

# ask before running; returns 1 if the presenter skips
ask() {
  printf "${B}  \$ %s${N}\n" "$1"
  read -r -p "  [Enter] run · [s] skip · [q] quit > " a </dev/tty
  case "$a" in q|Q) echo "bye"; exit 0 ;; s|S) note "skipped"; return 1 ;; esac
  return 0
}
# run live with a time limit; on failure print the fallback file/command
live() {  # live <seconds> <command> <fallback command>
  local t="$1" cmd="$2" fb="${3:-}"
  ask "$cmd" || return 0
  if timeout "$t" bash -c "$cmd"; then ok "done"
  else
    bad "did not finish (or failed) — showing the saved result from the full run instead"
    [ -n "$fb" ] && { printf "${B}  \$ %s${N}\n" "$fb"; bash -c "$fb"; }
  fi
}
pause() { read -r -p "  [Enter] next step > " _ </dev/tty; }
step() { [ "$1" -ge "$start_at" ]; }

up() { ss -ltn 2>/dev/null | grep -q ":$1 "; }

# ───────────────────────────── 0. preflight ─────────────────────────────
if step 0; then
  title 0 "Preflight: start anything that is not running"
  up 9000 && ok "HDFS running" || { note "starting HDFS…"; scripts/stack.sh hdfs-start >/dev/null 2>&1; up 9000 && ok "HDFS started" || bad "HDFS failed"; }
  up 9092 && ok "Kafka running" || { note "starting Kafka…"; scripts/stack.sh kafka-start; sleep 8; up 9092 && ok "Kafka started" || bad "Kafka failed"; }
  if up 9042; then ok "Cassandra running"
  else note "starting Cassandra (about 30 s)…"; scripts/stack.sh cassandra-start
       for _ in $(seq 1 18); do sleep 5; up 9042 && break; done; up 9042 && ok "Cassandra started" || bad "Cassandra failed"; fi
  if up 8000; then ok "Web interface running"
  else setsid nohup python -m uvicorn app.server:app --port 8000 > "$GP_HOME/logs/ui.log" 2>&1 < /dev/null &
       sleep 5; up 8000 && ok "Web interface started" || bad "Web interface failed"; fi
  free -h | awk 'NR==2{printf "  memory available: %s   ", $7} NR==3{printf "swap free: %s\n", $4}'
  note "Tip: close Jupyter and spare Chrome tabs before the live MapReduce step."
  pause
fi

# ───────────────────────────── 1. globe ─────────────────────────────
if step 1; then
  title 1 "The hook: one week of world news on a globe (1 min)"
  open_ui "$UI/globe"
  say "GDELT reads world news every day and turns each report into an event: who did what to whom, where, when."
  say "This is one week, 24 June 2024: 818,000 events, each at the coordinate GDELT took from the article."
  say "No map image: the continents appear from where news happens."
  note "Click 'Kenya +20.5' in the list on the left; the globe turns and the real articles open."
  say "Kenya's protest share was 20 robust standard deviations above its OWN normal: the finance-bill protests."
  pause
fi

# ───────────────────────────── 2. data + architecture ─────────────────────────────
if step 2; then
  title 2 "The data and the architecture (2 min)"
  open_ui "$UI/eda"
  say "One raw day: 58 columns per event. 713 daily files over 2024-2025, 86.2 million rows, about 30 GB of text."
  say "Raw counts mislead (the US is covered most), so every figure is a place's share compared with its own usual level."
  pause
  open_ui "$UI/pipeline"
  say "Lambda architecture. Batch: HDFS, MapReduce, Spark, Hive. Speed: Kafka, Spark Streaming, Cassandra. Serving: this web app."
  note "Use the arrow keys to step through the diagram."
  pause
fi

# ───────────────────────────── 3. HDFS ─────────────────────────────
if step 3; then
  title 3 "HDFS: the data lake (1 min, live)"
  live 60 "hdfs dfs -ls /gdelt" ""
  live 60 "hdfs dfs -count -h /gdelt/raw /gdelt/silver /gdelt/gold /gdelt/models" ""
  say "713 daily files in raw, cleaned Parquet in silver, aggregated tables in gold, trained models in models."
  say "Zip is not splittable, so files are re-compressed to gzip; one day fits one 128 MB block = one map task."
  say "One machine, so replication factor 1; a 3-node cluster is the next phase."
  pause
fi

# ───────────────────────────── 4. MapReduce ─────────────────────────────
if step 4; then
  title 4 "MapReduce: a real Hadoop job, live on one month (1-2 min)"
  say "Hadoop Streaming: the mapper emits country|month|group, the reducer sums, and also runs as the combiner."
  live 300 "scripts/run_mapreduce.sh '/gdelt/raw/202404*.gz' /gdelt/mr/demo_april && hdfs dfs -cat /gdelt/mr/demo_april/part-* | grep '^KE|' | head" \
       "grep -iE 'mapreduce|spark|pandas' docs/results/benchmarks.md | head -12"
  say "Look at the counters: combine output is far smaller than combine input, so the shuffle moves thousands of keys, not millions of rows."
  say "On all 86.2 million rows the same job took 288 seconds."
  pause
fi

# ───────────────────────────── 5. Spark ─────────────────────────────
if step 5; then
  title 5 "Spark: the main batch pipeline, and proof the engines agree (2 min)"
  say "The full Spark pipeline over two years takes about an hour on this laptop, so here is its output."
  live 20 "python -c \"import json;d=json.load(open('data/processed/quality.json'));print(json.dumps(d,indent=1)[:900])\"" "cat data/processed/quality.json | head -30"
  say "Cleaning funnel: 86,241,542 rows in, 82,734,220 kept (no place, bad date, or reported more than 7 days late)."
  live 20 "cat data/processed/engine_check.json | head -25" ""
  say "MapReduce and Spark agree on all 22,632 keys; pandas agrees on all 158,144 place-days. Same answer, three engines."
  note "Optional, live Spark + Hive (about 1-2 min, uses memory): Spark SQL over the gold tables in HDFS."
  live 300 "python scripts/hive_tables.py 2>&1 | grep -vE 'WARN|INFO' | tail -25" "head -40 docs/results/findings.md"
  pause
fi

# ───────────────────────────── 6. Streaming ─────────────────────────────
if step 6; then
  title 6 "Speed layer: Kafka → Spark Structured Streaming → Cassandra (2 min, live)"
  live 30 "kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic gdelt.events | head -5" ""
  live 30 "kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic gdelt.events" ""
  say "About 960,000 events from 8 days of July 2025 are in the topic, in 4 partitions."
  note "Live Spark Structured Streaming run (about 1 min). Spark's own UI is at http://localhost:4040 while it runs."
  live 240 "python scripts/run_stream.py 2>&1 | grep -vE 'WARN|INFO' | tail -30" "cat data/processed/stream_check.json | head -40"
  live 40 "cqlsh -e \"SELECT date, total_events, protest FROM gdelt.country_day_stream WHERE country='KE' LIMIT 8;\"" ""
  say "GDELT reports events up to 7 days late, so a day is complete only after 7 more files; on the complete day the stream matches batch exactly: 0 cells differ."
  say "Cassandra key = place, clustering = date, because the interface asks 'every day of one place': one partition read, a few milliseconds."
  pause
fi

# ───────────────────────────── 7. Interface ─────────────────────────────
if step 7; then
  title 7 "The interface: where the world departed from its normal (2 min)"
  open_ui "$UI/"
  say "The headline is generated from the data: the single largest departure."
  note "Switch to Protest → click Kenya → click the red week in June 2024 → the actual articles."
  say "Coverage for its size: Kenya gets 2.5x the coverage per person of a typical Sub-Saharan country; DR Congo 0.08x."
  say "Grey means usual, red means more than usual — always against the place's own past."
  pause
fi

# ───────────────────────────── 8. Models ─────────────────────────────
if step 8; then
  title 8 "Models and honesty (2 min)"
  live 30 "hdfs dfs -ls /gdelt/models" ""
  say "Spark MLlib models trained on HDFS and saved there, alongside LightGBM."
  live 20 "sed -n '1,30p' docs/results/forward_test_2026.md" ""
  say "M1 predicts next week's level. It beats all three simple baselines, and still does on 47 weeks of 2026 it never saw."
  say "M2, the early warning, does NOT beat the rule 'it was already rising last week'. We report that: the warning sign is momentum."
  pause
fi

# ───────────────────────────── 9. close ─────────────────────────────
if step 9; then
  title 9 "Close (30 s)"
  say "86 million news events, processed with MapReduce and Spark on HDFS, a live Kafka-Spark-Cassandra stream, and one page that shows where the world departed from its own normal — checked three ways."
  say "Next: a 3-node cluster with a node-failure demo, live alerts, and checking alarms against ACLED verified data."
  note "Questions: docs/how-to/give-the-demo.md has the likely examiner questions and short answers."
  note "After the demo:  pkill -f 'uvicorn app.server'; scripts/stack.sh cassandra-stop; scripts/stack.sh kafka-stop; scripts/stack.sh hdfs-stop"
fi
