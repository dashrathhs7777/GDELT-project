# Demo script: Civilization Pulse (about 12 minutes)

The story in one line: **"Global news reports 100,000+ events a day. We built a pipeline on
HDFS, MapReduce, Spark, Hive, Kafka and Cassandra that turns 86 million of them into a
page showing where the world departed from its own normal, and we checked every number
two ways."**

Every number below comes from `docs/results/benchmarks.md`, `docs/results/findings.md`,
`docs/results/near_duplicates.md` or `docs/results/m1_model.md`. If you rerun on more data, the numbers
change; the commands do not.

---

## 0. The day before (30 minutes, do not skip)

On the laptop you will present from (Linux or WSL, 7 GB RAM is enough if you start services
one at a time):

```bash
cd "GDELT project" && . .venv/bin/activate && source scripts/stack.sh env
python -m pytest -q                       # expect all green (Spark tests need Java 17+)
scripts/stack.sh hdfs-start && hdfs dfs -ls /gdelt/raw | head -3   # files are there
scripts/stack.sh kafka-start && scripts/stack.sh cassandra-start   # Cassandra takes ~30 s
scripts/stack.sh status                   # NameNode, DataNode, Kafka, CassandraDaemon
python -m uvicorn app.server:app --port 8000   # open http://localhost:8000, then stop it
```

- Take screenshots of every step below as a fallback (`docs/assets/img/`), in case a service will
  not start in the room. Saying "here is the run from last night" is fine; freezing is not.
- Close the browser tabs you do not need; the JVMs want the memory.
- Pre-create the Kafka topic with two days already replayed (step 5), so the live part only
  shows the stream job.

---

## 1. The problem (1 min, slides or README)

- GDELT codes world news into events (who did what to whom, where, when): 58 columns, one
  file per day. Our slice: 713 daily files, 1 Jan 2024 to 31 Dec 2025, **86.2 million rows,
  about 30 GB of text** (5.2 GB zipped; 18 days missing in a GDELT outage).
- Raw counts mislead: the US and Israel dominate because they are covered most. So every figure
  is **a share of a place's own events, compared with that place's own usual level**.
- Open **http://localhost:8000/eda** first: one raw day (pick 25 June 2024), the 58 columns, one
  row read as a sentence, and the quality problems the pipeline cleans. Point out Kenya: 1.3% of
  rows, but 8% of its events are protests vs 0.9% worldwide.
- Open **http://localhost:8000/pipeline** and walk the architecture diagram (step buttons or
  arrow keys); `docs/explanation/architecture.md` explains each box.

## 2. HDFS: the data lake (1 min, live)

```bash
hdfs dfs -ls /gdelt/raw | head -5
hdfs dfs -du -s -h /gdelt/raw              # ~5.4 GB of gzip, 713 files
hdfs fsck /gdelt/raw -files -blocks | tail -12   # one block per daily file; replication 1 on one node
```

Say: zip is not splittable and Hadoop cannot read it, so the zips are re-compressed to gzip
(`scripts/stage.py`); one day fits in one 128 MB block, so one day = one map task.
Honest line: single node, so replication factor 1; multi-node is phase 4 of the plan.

## 3. MapReduce: counting with Hadoop Streaming (2 min, live on one month)

```bash
scripts/run_mapreduce.sh '/gdelt/raw/202404*.gz' /gdelt/mr/demo_april    # one month: well under a minute
hdfs dfs -cat /gdelt/mr/demo_april/part-* | grep '^IN|' | head
```

Point at the counters it prints: map input records, map output, **combine output much
smaller than combine input** (the reducer doubles as the combiner, so the shuffle carries
thousands of keys, not millions of records).

Then the research-backed part (from `docs/explanation/related-work.md`):

```bash
NEAR=1 scripts/run_mapreduce_dedupe.sh '/gdelt/raw/202404*.gz' /gdelt/mr/nd_stage1 /gdelt/mr/demo_distinct
```

Say: GDELT codes the same real-world event once per article. A two-stage MapReduce job keys
stage 1 by (day, actors, event type, place) and keeps one record per key; stage 2 counts.
Result: **see `docs/results/near_duplicates.md` for the share of records that are near-duplicates**
(published research measured about 20% on a US sample).

## 4. Spark + Hive: the main pipeline, and proof the engines agree (2 min, show, do not rerun)

The full Spark job takes about an hour on two years, so show its output rather than running it:

```bash
cat data/processed/quality.json            # the cleaning funnel, one pass
cat data/processed/engine_check.json       # MapReduce vs Spark: 22,632 keys, 0 differ
```

Say the three facts:
1. Funnel: 86,241,542 rows → 82,734,220 kept (no place, bad date, or reported > 7 days late).
2. **MapReduce and Spark agree on all 22,632 keys; pandas agrees on all 158,144 place-days.**
3. Same count on one machine: MapReduce 288 s, Spark 301 s, pandas 397 s. On one laptop there is
   nothing to distribute; the scaling experiment (plan phase 3) is where Spark should pull away.

Hive (live, a few seconds per query):

```bash
python scripts/hive_tables.py              # registers external tables over Parquet, runs findings
```
Show one table from `docs/results/findings.md` (highest protest share).

## 5. Kafka → Spark Structured Streaming → Cassandra (2 min, live)

> **If the examiners ask for real-time querying**, use [show-real-time-querying.md](show-real-time-querying.md) for this step instead: live GDELT files, Spark SQL on the stream joined with HDFS history, and the `/live` page on Cassandra.

```bash
# already in the topic (9 Dec): 8 days, 7-14 Jul 2025, 960,005 rows. To redo it:
# python scripts/kafka_replay.py --days 20250707 20250708 20250709 20250710 20250711 20250712 20250713 20250714
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic gdelt.events
python scripts/run_stream.py               # reads the topic, upserts running counts into Cassandra
cqlsh -e "SELECT date, total_events, protest FROM gdelt.country_day_stream WHERE country='KE' LIMIT 5;"
```

Say: 960,005 rows, 10 micro-batches, 34 s. GDELT reports events up to 7 days late, so a day is
complete only when its next 7 files have arrived: **7 July 2025 was complete, and 223 places x 4
counts match the batch table exactly (0 cells differ)**; later days are still waiting for late
reports, as in a real stream (`data/processed/stream_check.json`). The stream now drops repeated event IDs, so sending
the same file twice does not double count (tested in `tests/test_spark.py`).

If the network allows, the real live feed (GDELT 2.0, a new file every 15 minutes):

```bash
python scripts/gdelt_live.py --once        # pulls the newest 15-minute file into Kafka
python scripts/run_stream.py --live        # keeps running; one micro-batch a minute
```

Cassandra design in one sentence: partition key = place, clustering key = date, because the
interface asks "every day of one place"; all 158,144 place-days of 2 years loaded in 20 s; reading one place (730 days) takes a median
4.7 ms, p95 8.0 ms.

## 6. The interface (3 min, the payoff)

`python -m uvicorn app.server:app --port 8000` → http://localhost:8000

1. The headline is generated from the data: the single largest departure.
2. Conflict view: grid of the 30 busiest places by week; grey = normal, red = more than usual.
3. Switch to **Protest** → click **Kenya**: the finance-bill protests in June stand out; click
   the red week → the actual news articles behind it.
4. Point at **Coverage for its size**: Kenya gets 2.5× the coverage per person of the typical
   Sub-Saharan African country; DR Congo gets 0.08× (`docs/results/attention.md`).
5. Scroll to the bottom: the limits, in plain sentences.

## 7. Models and honesty (2 min)

Open http://localhost:8000/pipeline, step 9, then "Does it scale?".

- **M1** (`docs/results/m1_model.md`): gradient-boosted trees vs three simple baselines, rolling origin.
  On 6 months it did not beat "the place's own usual level"; **on 2 years it beats all three
  baselines on all three measures** (sign test p < 0.001).
- **Forward test** (`docs/results/forward_test_2026.md`): frozen at 31 Dec 2025 and scored on 47 weeks
  of 2026 it never saw: **still beats every baseline** (conflict, cooperation p < 1e-11; protest
  p = 0.046). This is the strongest evidence in the project.
- **M2 early warning** (`docs/results/m2_warning.md`): spikes are caught 6 to 9 times better than
  chance (about 1 in 5 protest alarms is real), but the trees do not beat the rule "it was
  already rising last week". Say it as a finding: warning signs in news counts are momentum.
- **Scaling** (`docs/results/scaling.md`): runtime grows in a straight line, about 60 s per GB; 4 cores
  give 1.57x; plain files beat HDFS by about 11% on one machine, which is why HDFS is about
  many machines, not speed on one.

## 8. Close (30 s)

What we would do next = `docs/project/PLAN.md` phases 2 to 5: real-time feed with alerts,
a 3-node cluster with a node failure demo, and validating the early-warning alarms against
ACLED (verified unrest data) instead of GDELT's own reporting.

---

## Likely examiner questions

| Question | Short answer |
| --- | --- |
| Why both MapReduce and Spark? | Same count two ways is the correctness check (0 of 22,632 keys differ); MapReduce shows the shuffle explicitly; Spark does the multi-table pipeline in one job with far less code. |
| Why is Spark not faster? | One machine, one 30 GB scan: all three engines are bound by gunzip + parsing. Measured: runtime is linear in data (about 60 s/GB) and 4 cores give only 1.57x on a shared laptop; Spark's advantage is multi-stage work and more machines. |
| Does HDFS make it faster? | No, plain files were about 11% faster on one machine (`docs/results/scaling.md`). HDFS is for many machines: blocks spread with copies, tasks run where the data is. |
| Is the model real or overfitted? | Frozen at the end of 2025 and scored on 47 weeks of 2026 it never saw: it still beats every baseline. |
| Why Cassandra, not just Parquet? | The serving query is "all days of one place": one partition read, 2 ms, and it takes the streaming upserts. Parquet is the analytical store; Cassandra the serving store. |
| What does Kafka add over reading files? | Decouples producers from consumers; replay from any offset; the same stream job runs on a replay or on the live 15-minute GDELT 2.0 feed. |
| Is GDELT ground truth? | No: it is news-reported, machine-coded events. About 55% field accuracy and ~20% redundancy have been measured (Hong et al. 2025); we report shares against a place's own normal, collapse near-duplicates, and state the limits on the page. |
| How do you know the numbers are right? | Three engines agree; 30+ automated tests; every gold table reconciles with the funnel; stream matches batch on complete days. |
| What if a node dies? | Not demonstrated yet (single node). Phase 4 runs 3 nodes with HDFS replication 3 and Cassandra RF 3, and kills one. |
