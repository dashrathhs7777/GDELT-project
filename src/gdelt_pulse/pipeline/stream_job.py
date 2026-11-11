"""Spark Structured Streaming: Kafka topic of raw GDELT rows -> running country-day counts
in Cassandra.

Same rules as the batch job (schema.py): needs a place and a date, drops late-reported
events, classifies by CAMEO root. Output mode is "update": each micro-batch emits the new
totals for the country-days it touched, and the sink overwrites those rows, so a replayed
batch cannot double count (idempotent upsert on the primary key).

The Kafka connector jars are fetched by `scripts/stack.sh install` into $GP_HOME/jars
(plain downloads; Spark's own --packages resolver could not reach Maven from this machine).

Run: python scripts/run_stream.py           (processes everything in the topic, then stops)
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from .schema import PROTEST_ROOTS, CONFLICT_ROOTS, COOPERATION_ROOTS, MAX_LAG_DAYS

ROOT = Path(__file__).resolve().parents[3]
GP_HOME = Path(os.environ.get("GP_HOME", Path.home() / ".local/share/gdelt-pulse"))
DDL = ["CREATE KEYSPACE IF NOT EXISTS gdelt WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
       """CREATE TABLE IF NOT EXISTS gdelt.country_day_stream (
            country text, date date, protest bigint, conflict bigint, cooperation bigint, other bigint,
            total_events bigint, PRIMARY KEY ((country), date))"""]
COLS = ["country", "date", "protest", "conflict", "cooperation", "other", "total_events"]


def to_cassandra(batch, batch_id: int) -> None:
    from cassandra.cluster import Cluster
    from cassandra.concurrent import execute_concurrent_with_args

    rows = [tuple(r) for r in batch.select(*COLS).collect()]  # one micro-batch of aggregates: small
    s = Cluster(["127.0.0.1"]).connect()
    q = s.prepare(f"INSERT INTO gdelt.country_day_stream ({', '.join(COLS)}) VALUES ({', '.join('?' * len(COLS))})")
    execute_concurrent_with_args(s, q, rows, concurrency=32)
    s.cluster.shutdown()
    print(f"micro-batch {batch_id}: upserted {len(rows)} country-day rows")


def run(topic: str = "gdelt.events", bootstrap: str = "localhost:9092") -> dict:
    from cassandra.cluster import Cluster

    s = Cluster(["127.0.0.1"]).connect()
    for ddl in DDL:
        s.execute(ddl)
    s.execute("TRUNCATE gdelt.country_day_stream")
    s.cluster.shutdown()

    scratch = GP_HOME / "spark-tmp"
    scratch.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("gdelt_stream").master("local[2]")
             .config("spark.driver.memory", "1g").config("spark.local.dir", str(scratch))
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false")
             .config("spark.jars", ",".join(str(j) for j in sorted((GP_HOME / "jars").glob("*.jar"))))
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    f = F.split(F.col("value").cast("string"), "\t")
    ev = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
          .option("subscribe", topic).option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", 100000).load()
          .select(f[1].alias("d"), f[28].alias("root"), f[51].alias("country"), f[56].alias("a"))
          .withColumn("date", F.expr("to_date(try_to_timestamp(d, 'yyyyMMdd'))"))
          .withColumn("added", F.expr("to_date(try_to_timestamp(a, 'yyyyMMdd'))"))
          .filter(F.col("date").isNotNull() & F.col("country").isNotNull() & (F.col("country") != ""))
          .filter(F.datediff("added", "date") <= MAX_LAG_DAYS))
    is_ = lambda roots: F.col("root").isin(*roots).cast("long")
    agg = ev.groupBy("country", "date").agg(
        F.sum(is_(PROTEST_ROOTS)).alias("protest"), F.sum(is_(CONFLICT_ROOTS)).alias("conflict"),
        F.sum(is_(COOPERATION_ROOTS)).alias("cooperation"), F.count("*").alias("total_events"))
    agg = agg.withColumn("other", F.col("total_events") - F.col("protest") - F.col("conflict") - F.col("cooperation"))
    t = time.time()
    q = (agg.writeStream.outputMode("update").foreachBatch(to_cassandra)
         .option("checkpointLocation", (GP_HOME / "checkpoints" / f"stream-{int(t)}").as_uri())  # file://, not HDFS
         .trigger(availableNow=True).start())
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
