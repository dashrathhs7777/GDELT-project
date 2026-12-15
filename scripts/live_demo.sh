#!/usr/bin/env bash
# Real-time demo: everything needed to query live GDELT data, started in the right order.
#
#   scripts/live_demo.sh start [--no-hdfs]   HDFS, Kafka, Cassandra, live producer, web page
#   scripts/live_demo.sh status              what is running, producer log, Kafka offsets
#   scripts/live_demo.sh stop                stop all of it
#
# Then, in a second terminal:  python scripts/live_sql.py      (Spark SQL on the live stream)
# and in the browser:          http://localhost:8000/live      (Cassandra, refreshed every 10 s)
#
# Memory (7 GB laptop): HDFS ~0.7 GB, Kafka ~0.5, Cassandra ~1.2, Spark console ~1.8, web ~0.2.
# Close other browsers first. --no-hdfs skips HDFS; history then comes from local Parquet.
here="$(cd "$(dirname "$0")/.." && pwd)"
source "$here/scripts/stack.sh" env
TOPIC=gdelt.live
LOGS="$GP_HOME/logs"; mkdir -p "$LOGS" "$GP_HOME/run"
PRODUCER_PID="$GP_HOME/run/live_producer.pid"
WEB_PID="$GP_HOME/run/live_web.pid"

wait_port() {  # wait_port PORT NAME SECONDS
  for _ in $(seq "$3"); do ss -ltn | grep -q ":$1 " && { echo "  $2 is up (port $1)"; return 0; }; sleep 1; done
  echo "  $2 did not open port $1 in $3 s; see $LOGS" >&2; return 1
}
alive() { [ -f "$1" ] && kill -0 "$(cat "$1")" 2>/dev/null; }

case "$1" in
  start)
    if [ "$2" != "--no-hdfs" ]; then
      echo "1/5 HDFS (history: two years of gold tables)"
      ss -ltn | grep -q ":9000 " && echo "  already running" || { "$here/scripts/stack.sh" hdfs-start >/dev/null; wait_port 9000 NameNode 60; }
    fi
    echo "2/5 Kafka"
    ss -ltn | grep -q ":9092 " && echo "  already running" || { "$here/scripts/stack.sh" kafka-start; wait_port 9092 Kafka 60 || exit 1; }
    kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic "$TOPIC" \
      --partitions 2 --replication-factor 1 >/dev/null 2>&1
    echo "3/5 Cassandra (about 30 s)"
    ss -ltn | grep -q ":9042 " && echo "  already running" || { "$here/scripts/stack.sh" cassandra-start; wait_port 9042 Cassandra 120 || exit 1; }
    echo "4/5 Live producer: GDELT 2.0 -> Kafka topic $TOPIC (checks every 60 s; new file every 15 min)"
    if alive "$PRODUCER_PID"; then echo "  already running"; else
      # First start: backfill the previous 2 hours so there is something to query at once.
      bf=8; [ -f "$GP_HOME/run/live_state.json" ] && bf=0
      # cd first, then start in the background, so $! is the producer itself (not a subshell)
      cd "$here" || exit 1
      nohup python scripts/gdelt_live.py --topic "$TOPIC" --backfill "$bf" \
         --state "$GP_HOME/run/live_state.json" >> "$LOGS/live_producer.log" 2>&1 < /dev/null &
      echo $! > "$PRODUCER_PID"
      echo "  started (log: $LOGS/live_producer.log)"
    fi
    echo "5/5 Web page"
    if ss -ltn | grep -q ":8000 "; then echo "  already running: http://localhost:8000/live"; else
      cd "$here" || exit 1
      nohup python -m uvicorn app.server:app --port 8000 >> "$LOGS/app.log" 2>&1 < /dev/null &
      echo $! > "$WEB_PID"
      wait_port 8000 "Web page" 30 && echo "  http://localhost:8000/live"
    fi
    echo; echo "Now, in a second terminal:  cd $here && source scripts/stack.sh env && python scripts/live_sql.py"
    ;;
  status)
    for pn in "9000 HDFS NameNode" "9092 Kafka" "9042 Cassandra" "8000 Web page"; do
      set -- $pn; port=$1; shift; ss -ltn | grep -q ":$port " && echo "$*: up" || echo "$*: down"
    done
    alive "$PRODUCER_PID" && echo "producer: running (pid $(cat "$PRODUCER_PID"))" || echo "producer: stopped"
    tail -n 3 "$LOGS/live_producer.log" 2>/dev/null | sed 's/^/  /'
    ss -ltn | grep -q ":9092 " && kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$TOPIC" 2>/dev/null \
      | awk -F: '{s+=$3} END {print "Kafka topic '"$TOPIC"': " s " messages"}'
    ;;
  stop)
    alive "$PRODUCER_PID" && kill "$(cat "$PRODUCER_PID")" && echo "producer stopped"
    alive "$WEB_PID" && kill "$(cat "$WEB_PID")" && echo "web page stopped"
    rm -f "$PRODUCER_PID" "$WEB_PID"
    "$here/scripts/stack.sh" cassandra-stop 2>/dev/null && echo "cassandra stopped"
    "$here/scripts/stack.sh" kafka-stop >/dev/null 2>&1 && echo "kafka stopped"
    "$here/scripts/stack.sh" hdfs-stop >/dev/null 2>&1 && echo "hdfs stopped"
    ;;
  *) sed -n 2,12p "$0" ;;
esac
