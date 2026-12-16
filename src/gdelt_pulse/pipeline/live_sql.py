"""Live SQL: query the real-time GDELT stream and two years of history in one Spark session.

One SparkSession runs two streaming queries on the same Kafka topic and answers SQL:

  stream `live_events`   Kafka -> cleaned events -> Spark's in-memory table, queryable with SQL
                         seconds after each 15-minute GDELT file arrives (append mode)
  stream `to_cassandra`  Kafka -> running place-day counts -> Cassandra gdelt.country_day_live,
                         the serving store the web page reads (update mode, idempotent upserts)
  history                Hive tables over the gold Parquet on HDFS (two years), or the local gold
                         Parquet copy if HDFS is not running

Views defined on top (all plain Spark SQL, see VIEWS):
  live_events   one row per event received from the live feed
  live_places   live_events counted per place, with shares
  history       gold country_day for 2024-2025 (HDFS via Hive, or local Parquet)
  usual         each place's median daily shares over the two years, computed from `history`

Both streams apply the batch job's rules (rules_spark.py) and drop repeated event IDs, so the
live numbers mean the same thing as the two-year numbers they are compared with.

The in-memory table is rebuilt from Kafka on every start (startingOffsets=earliest): the topic is
the durable log, the table is a view of it. The Cassandra stream keeps a checkpoint and resumes.
"""
from __future__ import annotations

import os
import time
from functools import partial
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from .rules_spark import group_of, is_kept, to_date
from .stream_job import KEYSPACE, LIVE_TABLE, TABLE, country_day_counts, events, to_cassandra

ROOT = Path(__file__).resolve().parents[3]
GP_HOME = Path(os.environ.get("GP_HOME", Path.home() / ".local/share/gdelt-pulse"))
LIVE_TOPIC = "gdelt.live"
HDFS = "hdfs://localhost:9000/gdelt"

# GDELT 1.0 column positions used here (schema.ALL_COLUMNS)
COLS = {"id": 0, "d": 1, "actor1": 6, "actor2": 16, "event_code": 26, "root": 28, "goldstein": 30,
        "mentions": 31, "tone": 34, "place_name": 50, "country": 51, "a": 56, "url": 57}


def session(memory: str = "1500m") -> SparkSession:
    """Spark with the Kafka connector and Hive support (the project's Derby metastore)."""
    scratch = GP_HOME / "spark-tmp"
    scratch.mkdir(parents=True, exist_ok=True)
    spark = (SparkSession.builder.appName("gdelt_live_sql").master("local[2]")
             .config("spark.driver.memory", memory).config("spark.local.dir", str(scratch))
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.jars", ",".join(str(j) for j in sorted((GP_HOME / "jars").glob("*.jar"))))
             .config("spark.sql.warehouse.dir", f"{HDFS}/hive")
             .config("spark.driver.extraJavaOptions", f"-Dderby.system.home={GP_HOME / 'metastore'}")
             .enableHiveSupport().getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def parse_live(lines):
    """Kafka rows (value, timestamp) -> cleaned events with the fields a person asks about."""
    f = F.split(F.col("value").cast("string"), "\t")
    ev = lines.select(*[f[i].alias(n) for n, i in COLS.items()], F.col("timestamp").alias("received"))
    ev = (ev.withColumn("date", to_date("d")).withColumn("added", to_date("a"))
            .filter(is_kept(F.col("date"), F.col("added"), F.col("country")))
            .withColumn("group", group_of(F.col("root")))
            .withColumn("goldstein", F.expr("try_cast(goldstein AS double)"))
            .withColumn("mentions", F.expr("try_cast(mentions AS int)"))
            .withColumn("tone", F.expr("try_cast(tone AS double)"))
            .withColumn("added_ts", F.col("added").cast("timestamp")))
    # A stream remembers IDs for 8 days (the lateness rule + 1); a fixed table just drops repeats.
    ev = (ev.withWatermark("added_ts", "8 days").dropDuplicatesWithinWatermark(["id"]) if ev.isStreaming
          else ev.dropDuplicates(["id"]))
    return ev.select("id", "received", "date", "country", "place_name", "group", "root", "event_code",
                     "actor1", "actor2", "goldstein", "mentions", "tone", "url")


def start_streams(spark: SparkSession, topic: str = LIVE_TOPIC, bootstrap: str = "localhost:9092",
                  every: str = "10 seconds", cassandra: bool = True) -> dict:
    """Start the in-memory stream (and the Cassandra stream). Returns {name: StreamingQuery}."""
    def kafka():
        return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
                .option("subscribe", topic).option("startingOffsets", "earliest")
                .option("failOnDataLoss", "false").load())

    qs = {"live_events": (parse_live(kafka()).writeStream.format("memory").queryName("live_events")
                          .outputMode("append").trigger(processingTime=every).start())}
    if cassandra:
        from cassandra.cluster import Cluster

        s = Cluster(["127.0.0.1"]).connect()
        s.execute(KEYSPACE)
        s.execute(TABLE.format(name=LIVE_TABLE))
        s.cluster.shutdown()
        ckpt = GP_HOME / "checkpoints" / f"live-sql-{topic}"
        qs["to_cassandra"] = (country_day_counts(events(kafka())).writeStream.outputMode("update")
                              .foreachBatch(partial(to_cassandra, table=LIVE_TABLE))
                              .option("checkpointLocation", ckpt.as_uri())
                              .queryName("to_cassandra").trigger(processingTime=every).start())
    return qs


def register_history(spark: SparkSession) -> str:
    """`history` = gold country_day. Hive table on HDFS if reachable, else the local Parquet copy.
    Returns a sentence saying which one was used."""
    try:
        if spark.catalog.tableExists("gdelt.country_day"):
            spark.sql("SELECT 1 FROM gdelt.country_day LIMIT 1").collect()  # fails fast if HDFS is down
            spark.sql("CREATE OR REPLACE TEMP VIEW history AS SELECT * FROM gdelt.country_day")
            return "history = Hive table gdelt.country_day on HDFS (two years of gold data)"
    except Exception:  # noqa: BLE001 - HDFS stopped: fall back to the local copy below
        pass
    local = ROOT / "data" / "processed" / "country_day.parquet"
    spark.read.parquet(str(local)).createOrReplaceTempView("history")
    return f"history = local Parquet copy {local.relative_to(ROOT)} (HDFS not reachable)"


VIEWS = {
    # each place's normal day over 2024-2025, from the two-year history (days with enough events)
    "usual": """
        SELECT country, count(*) AS days, round(avg(total_events)) AS events_per_day,
               percentile_approx(conflict / total_events, 0.5) AS conflict_usual,
               percentile_approx(protest / total_events, 0.5) AS protest_usual,
               percentile_approx(cooperation / total_events, 0.5) AS cooperation_usual
        FROM history WHERE total_events >= 20 GROUP BY country""",
    "live_places": """
        SELECT country, first(place_name) AS example_place, count(*) AS events,
               sum(CASE WHEN `group` = 'conflict' THEN 1 ELSE 0 END) AS conflict,
               sum(CASE WHEN `group` = 'protest' THEN 1 ELSE 0 END) AS protest,
               sum(CASE WHEN `group` = 'cooperation' THEN 1 ELSE 0 END) AS cooperation,
               round(avg(tone), 2) AS avg_tone, max(received) AS last_received
        FROM live_events GROUP BY country""",
}


def define_views(spark: SparkSession) -> None:
    for name, sql in VIEWS.items():
        spark.sql(f"CREATE OR REPLACE TEMP VIEW {name} AS {sql}")
    spark.table("usual").cache().count()  # computed once from history, reused by every live query


# Ready-made questions for the demo. Each is ordinary Spark SQL; `\\show N` prints it.
QUERIES = [
    ("What has arrived so far, minute by minute (Kafka -> Spark)?", """
        SELECT date_format(date_trunc('minute', received), 'HH:mm') AS received_utc,
               count(*) AS events, count(DISTINCT country) AS places
        FROM live_events GROUP BY 1 ORDER BY 1 DESC LIMIT 12"""),
    ("Busiest places in the live feed", """
        SELECT country, example_place, events, conflict, protest, cooperation, avg_tone
        FROM live_places ORDER BY events DESC LIMIT 10"""),
    ("Where are protests being reported right now?", """
        SELECT country, example_place, protest, events,
               round(100 * protest / events, 1) AS protest_pct
        FROM live_places WHERE protest > 0 ORDER BY protest DESC LIMIT 10"""),
    ("Live vs usual: where is conflict above that place's own two-year normal? (stream JOIN history)", """
        SELECT l.country, l.example_place, l.events,
               round(100 * l.conflict / l.events, 1) AS conflict_now_pct,
               round(100 * u.conflict_usual, 1) AS conflict_usual_pct,
               round((l.conflict / l.events) / u.conflict_usual, 1) AS times_usual
        FROM live_places l JOIN usual u ON l.country = u.country
        WHERE l.events >= 25 AND u.conflict_usual > 0
        ORDER BY times_usual DESC LIMIT 10"""),
    ("Most-covered stories in the live feed", """
        SELECT country, `group`, mentions, actor1, actor2, substr(url, 1, 90) AS url
        FROM (SELECT *, row_number() OVER (PARTITION BY url ORDER BY mentions DESC) AS k FROM live_events)
        WHERE k = 1 ORDER BY mentions DESC LIMIT 8"""),
    ("History on HDFS: one place's conflict share by month, 2024-2025 (Hive table)", """
        SELECT date_format(date, 'yyyy-MM') AS month, sum(total_events) AS events,
               round(100 * sum(conflict) / sum(total_events), 1) AS conflict_pct,
               round(100 * sum(protest) / sum(total_events), 2) AS protest_pct
        FROM history WHERE country = '{place}' GROUP BY 1 ORDER BY 1"""),
    ("Spark plan: how the live-vs-usual join is executed", "EXPLAIN FORMATTED " + "{q4}"),
]


def timed_sql(spark: SparkSession, sql: str, limit: int = 40):
    """Run SQL, return (pandas DataFrame, seconds)."""
    t = time.perf_counter()
    pdf = spark.sql(sql).limit(limit).toPandas() if not sql.lstrip().upper().startswith(("EXPLAIN", "SET", "CREATE", "DROP")) \
        else spark.sql(sql).toPandas()
    return pdf, time.perf_counter() - t


def stream_status(qs: dict) -> list[str]:
    out = []
    for name, q in qs.items():
        p = q.lastProgress or {}
        src = (p.get("sources") or [{}])[0]
        end = src.get("endOffset") or {}
        if isinstance(end, str):  # Spark 4 reports Kafka offsets as JSON text: {"topic": {"0": 123}}
            import json
            end = json.loads(end or "{}")
        offsets = sum(int(v) for part in end.values() for v in part.values()) if end else 0
        out.append(f"{name:<13} {'running' if q.isActive else 'STOPPED':<8} batch {p.get('batchId', '-'):>4}  "
                   f"rows in last batch {p.get('numInputRows', 0):>6,}  "
                   f"batch took {(p.get('durationMs') or {}).get('triggerExecution', 0):>6,} ms  "
                   f"Kafka offset {offsets}")
    return out
