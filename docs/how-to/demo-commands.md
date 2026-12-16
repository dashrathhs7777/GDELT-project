# Demo command sheet (copy and paste, in order)

The short version of [give-the-demo.md](give-the-demo.md): only the commands, with what to say
in one line. Checked on 16 Dec 2026 with every service running.

**Easiest: `scripts/demo.sh` runs this whole sheet step by step** (start at a step with `scripts/demo.sh 4`).

## Before you start (one terminal, stays open)

```bash
cd ~/dev/gdelt-pulse && source scripts/stack.sh env
scripts/stack.sh status          # expect NameNode, DataNode, kafka.Kafka (+ Cassandra java process)
```

If anything is down:

```bash
scripts/stack.sh hdfs-start                                    # ~20 s
scripts/stack.sh kafka-start && scripts/stack.sh cassandra-start   # Cassandra ~30 s
nohup python -m uvicorn app.server:app --port 8000 > ~/.local/share/gdelt-pulse/logs/ui.log 2>&1 &
```

Memory: close Jupyter and spare Chrome tabs first. The laptop has 7 GB, and the services need about 2 GB.

## 1. The problem (browser)

- http://localhost:8000/eda: one raw day (25 Jun 2024), the 58 columns, Kenya 8% protests vs 0.9% worldwide
- http://localhost:8000/pipeline: architecture, step by step (arrow keys)

## 2. HDFS (the data lake)

```bash
hdfs dfs -ls /gdelt                          # raw, silver, gold, mr, hive, ml, models
hdfs dfs -count /gdelt/raw                   # 713 daily files
hdfs dfs -du -s -h /gdelt/raw                # ~5.4 GB gzip
hdfs fsck /gdelt/raw -files -blocks | tail -12
```
Say: one day = one 128 MB block = one map task; replication 1 because it is one node.

## 3. MapReduce (live, under a minute)

```bash
scripts/run_mapreduce.sh '/gdelt/raw/202404*.gz' /gdelt/mr/demo_april
hdfs dfs -cat /gdelt/mr/demo_april/part-* | grep '^IN|' | head
```
Say: combine output is much smaller than combine input (the reducer is also the combiner).

## 4. Spark and Hive (show results, do not rerun: about 1 h)

```bash
cat data/processed/quality.json        # 86,241,542 rows -> 82,734,220 kept
cat data/processed/engine_check.json   # MapReduce vs Spark: 22,632 keys, 0 differ
python scripts/hive_tables.py          # Hive tables over the Parquet gold layer
```

## 5. Kafka → Spark Streaming → Cassandra

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic gdelt.events
kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic gdelt.events    # ~960k messages, 4 partitions
python scripts/run_stream.py           # topic -> Spark Structured Streaming -> Cassandra
cqlsh -e "SELECT date, total_events, protest FROM gdelt.country_day_stream WHERE country='KE' LIMIT 5;"
cat data/processed/stream_check.json   # stream = batch on the complete day (0 cells differ)
```
Live feed (needs internet): `python scripts/gdelt_live.py --once` then `python scripts/run_stream.py --live`.

## 6. The interface

http://localhost:8000. Protest view → Kenya → the red week in June 2024 → the news articles behind it.

**Globe** (http://localhost:8000/globe): the week of 24 Jun 2024, 818,493 events at the coordinates
GDELT geocoded from each article (`ActionGeo_Lat/Long`, not placed by hand). The continents appear
from where news happens. Click **Kenya +20.5** in the list → it turns to Kenya and shows the real
articles (police firing on finance-bill protesters, Nairobi). Toggle **Conflict**. Rebuild for
another week: `python scripts/build_globe.py --start 2025-07-07` (about 6 s).

## 7. Models

```bash
hdfs dfs -ls /gdelt/models             # Spark MLlib models saved on HDFS
cat docs/results/m1_model.md | head -40
cat docs/results/forward_test_2026.md | head -30
cat docs/results/mllib.md | head -40
```
Say: M1 beats all baselines, including on 47 unseen weeks of 2026. M2 does not beat "already rising last week".

## After the demo

```bash
pkill -f "uvicorn app.server" ; scripts/stack.sh cassandra-stop ; scripts/stack.sh kafka-stop ; scripts/stack.sh hdfs-stop
```
