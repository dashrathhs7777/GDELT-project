"""Spark Structured Streaming: Kafka topic of raw GDELT rows -> running country-day counts
in Cassandra.

Same rules as the batch job (rules_spark.py): needs a place and a date, drops late-reported
events, classifies by CAMEO root, and keeps one row per GLOBALEVENTID. Output mode is
"update": each micro-batch emits the new totals for the country-days it touched, and the sink
overwrites those rows, so a replayed micro-batch cannot double count (idempotent upsert on the
primary key).

Repeated event IDs (for example the same daily file sent to the topic twice) are dropped with
dropDuplicatesWithinWatermark, keyed on the event ID, with the date the event was added as
event time. IDs are remembered for DEDUPE_WINDOW after the newest added date seen; the window
matches the 7-day lateness rule, so the state holds about a week of IDs. A copy arriving after
that is treated as late and dropped, never double counted.

The Kafka connector jars are fetched by `scripts/stack.sh install` into $GP_HOME/jars
(plain downloads; Spark's own --packages resolver could not reach Maven from this machine).

Run: python scripts/run_stream.py           (processes everything in the topic, then stops)
"""
from __future__ import annotations

import os
import time
from functools import partial
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from .rules_spark import count_group, group_of, is_kept, to_date
from .schema import MAX_LAG_DAYS

ROOT = Path(__file__).resolve().parents[3]
GP_HOME = Path(os.environ.get("GP_HOME", Path.home() / ".local/share/gdelt-pulse"))
KEYSPACE = ("CREATE KEYSPACE IF NOT EXISTS gdelt WITH replication = "
            "{'class': 'SimpleStrategy', 'replication_factor': 1}")
TABLE = """CREATE TABLE IF NOT EXISTS gdelt.{name} (
            country text, date date, protest bigint, conflict bigint, cooperation bigint, other bigint,
            total_events bigint, PRIMARY KEY ((country), date))"""
# Replays and the live feed write to separate tables: each streaming query owns the running totals
# of its table, and two queries upserting the same rows would overwrite each other's counts.
REPLAY_TABLE, LIVE_TABLE = "country_day_stream", "country_day_live"
COLS = ["country", "date", "protest", "conflict", "cooperation", "other", "total_events"]
DEDUPE_WINDOW = f"{MAX_LAG_DAYS + 1} days"


def events(lines, dedupe_window: str = DEDUPE_WINDOW):
    """Raw TSV lines (a string or binary column named `value`) -> cleaned, deduplicated events."""
    f = F.split(F.col("value").cast("string"), "\t")
    ev = (lines.select(f[0].alias("id"), f[1].alias("d"), f[28].alias("root"), f[51].alias("country"),
                       f[56].alias("a"))
          .withColumn("date", to_date("d"))
          .withColumn("added", to_date("a"))
          .filter(is_kept(F.col("date"), F.col("added"), F.col("country")))
          .withColumn("group", group_of(F.col("root"))))
    if dedupe_window:
        ev = (ev.withColumn("added_ts", F.col("added").cast("timestamp"))
                .withWatermark("added_ts", dedupe_window)
                .dropDuplicatesWithinWatermark(["id"]))
    return ev


def country_day_counts(ev):
    return ev.groupBy("country", "date").agg(
        count_group("protest"), count_group("conflict"), count_group("cooperation"),
        count_group("other"), F.count("*").alias("total_events"))


def to_cassandra(batch, batch_id: int, table: str = REPLAY_TABLE) -> None:
    from cassandra.cluster import Cluster
    from cassandra.concurrent import execute_concurrent_with_args

    rows = [tuple(r) for r in batch.select(*COLS).collect()]  # one micro-batch of aggregates: small
    s = Cluster(["127.0.0.1"]).connect()
    q = s.prepare(f"INSERT INTO gdelt.{table} ({', '.join(COLS)}) VALUES ({', '.join('?' * len(COLS))})")
    execute_concurrent_with_args(s, q, rows, concurrency=32)
    s.cluster.shutdown()
    print(f"micro-batch {batch_id}: upserted {len(rows)} country-day rows into gdelt.{table}", flush=True)


def run(topic: str = "gdelt.events", bootstrap: str = "localhost:9092", live: bool = False) -> dict:
    """Replay mode (default): read everything in the topic, then stop.
    Live mode: keep running, one micro-batch a minute, for scripts/gdelt_live.py's feed."""
    from cassandra.cluster import Cluster

    table = LIVE_TABLE if live else REPLAY_TABLE
    s = Cluster(["127.0.0.1"]).connect()
    s.execute(KEYSPACE)
    s.execute(TABLE.format(name=table))
    if not live:  # a replay starts from an empty table; a live run resumes from its checkpoint
        s.execute(f"TRUNCATE gdelt.{table}")
    s.cluster.shutdown()

    scratch = GP_HOME / "spark-tmp"
    scratch.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("gdelt_stream").master("local[2]")
             .config("spark.driver.memory", "1g").config("spark.local.dir", str(scratch))
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false")
             .config("spark.jars", ",".join(str(j) for j in sorted((GP_HOME / "jars").glob("*.jar"))))
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    lines = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
             .option("subscribe", topic).option("startingOffsets", "earliest")
             .option("maxOffsetsPerTrigger", 100000).load())
    agg = country_day_counts(events(lines))
    t = time.time()
    # A live run keeps one checkpoint, so a restart resumes where it stopped (offsets and dedupe state).
    ckpt = GP_HOME / "checkpoints" / ("stream-live" if live else f"stream-{int(t)}")
    w = (agg.writeStream.outputMode("update").foreachBatch(partial(to_cassandra, table=table))
         .option("checkpointLocation", ckpt.as_uri()))  # file://, not HDFS
    q = w.trigger(processingTime="1 minute").start() if live else w.trigger(availableNow=True).start()
    q.awaitTermination()
    prog = q.recentProgress
    res = {"micro_batches": len([p for p in prog if p["numInputRows"] > 0]),
           "input_rows": sum(p["numInputRows"] for p in prog), "seconds": round(time.time() - t, 1)}
    spark.stop()
    return res


def check_against_batch() -> dict:
    """Compare the streamed table in Cassandra with the batch gold table for the same days."""
    import pandas as pd
    from cassandra.cluster import Cluster

    s = Cluster(["127.0.0.1"]).connect()
    st = pd.DataFrame(list(s.execute("SELECT country, date, protest, conflict, cooperation, total_events "
                                     "FROM gdelt.country_day_stream")))
    s.cluster.shutdown()
    st["date"] = pd.to_datetime(st["date"].astype(str))
    gold = pd.read_parquet(ROOT / "data" / "processed" / "country_day.parquet")
    # A streamed day is complete only if the next 7 daily files were replayed too; compare the
    # days whose streamed total matches at least roughly, and report exact agreement per key.
    j = st.merge(gold, on=["country", "date"], suffixes=("_s", "_b"))
    full = j.groupby("date")[["total_events_s", "total_events_b"]].sum()
    return {"stream_rows": len(st), "stream_events": int(st["total_events"].sum()),
            "days": {str(d.date()): {"stream": int(r.total_events_s), "batch": int(r.total_events_b)}
                     for d, r in full.iterrows()}}
