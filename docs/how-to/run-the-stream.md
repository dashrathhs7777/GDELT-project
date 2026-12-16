# How to run the speed layer (Kafka → Spark Streaming → Cassandra)

Design: `../adr/0007-lambda-architecture-kafka-streaming.md`. Stop HDFS first on a 7 GB machine.

```bash
source scripts/stack.sh env
scripts/stack.sh cassandra-start           # about 30 s
scripts/stack.sh kafka-start
PYTHONPATH=src python -m gdelt_pulse.serving.cassandra_load      # batch table into Cassandra (20 s)
```

## Replay (repeatable, checkable)

```bash
python scripts/kafka_replay.py --days 20250707 20250708 20250709 20250710 20250711 20250712 20250713 20250714
python scripts/run_stream.py               # processes the topic, compares with batch, stops
```

Expect: a day with its next 7 files replayed matches the batch table exactly (7 Jul 2025:
223 places x 4 counts, 0 differ). Later days are short only by late reports not yet replayed.

## Live

```bash
python scripts/gdelt_live.py &             # polls GDELT 2.0 every 60 s
python scripts/run_stream.py --live        # runs until Ctrl+C -> gdelt.country_day_live
```

## Look at the result

```bash
~/.local/share/gdelt-pulse/apache-cassandra-*/bin/cqlsh -e \
  "SELECT date, protest, total_events FROM gdelt.country_day_stream WHERE country='KE' LIMIT 5;"
scripts/stack.sh kafka-stop; scripts/stack.sh cassandra-stop
```
