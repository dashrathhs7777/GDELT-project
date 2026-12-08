"""Spark batch job: staged GDELT TSV(.gz) -> cleaned events (silver) -> aggregates (gold).

Layout under the warehouse URI (local path or hdfs://...):
  silver/events/month=YYYY-MM/   one row per kept event, Parquet, partitioned by month
  gold/country_day               counts per group + sums, one row per country and day, plus
                                 distinct-event counts after collapsing near-duplicates
  gold/country_month             same per month, with shares
  gold/dyad_month                who acts on whom: actor1 country -> actor2 country
  gold/root_month                counts per CAMEO root code
  gold/top_events                the 3 most-mentioned events per country and day, with URL

Sums are stored instead of averages so any coarser grain (month, world) can be derived
exactly by adding rows; shares and means are computed at read time.

Run: python scripts/run_pipeline.py [--raw URI] [--warehouse URI]
"""
from __future__ import annotations

import json
import os
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from .rules_spark import count_group, group_of, has_place_and_date, is_kept, to_date
from .schema import NEAR_DUP_KEY, USED

ROOT = Path(__file__).resolve().parents[3]
PROCESSED = ROOT / "data" / "processed"
GOLD_TABLES = ("country_day", "country_month", "dyad_month", "root_month", "top_events")


def get_spark(app: str = "gdelt_pulse", master: str = "local[*]", shuffle: int = 8) -> SparkSession:
    # Shuffle spill goes to real disk. The default (/tmp) is RAM-backed on many Linux desktops
    # and a 25M-row shuffle fills it ("Disk quota exceeded").
    scratch = os.environ.get("SPARK_LOCAL_DIRS") or str(
        Path(os.environ.get("GP_HOME", Path.home() / ".local/share/gdelt-pulse")) / "spark-tmp")
    Path(scratch).mkdir(parents=True, exist_ok=True)
    # Small machines: GP_SPARK_MASTER=local[2] GP_SPARK_MEM=1500m GP_SHUFFLE=32 caps parallelism and
    # heap so a multi-year run does not trip the OS out-of-memory killer (systemd-oomd).
    master = os.environ.get("GP_SPARK_MASTER", master)
    shuffle = int(os.environ.get("GP_SHUFFLE", shuffle))
    return (SparkSession.builder.appName(app).master(master)
            .config("spark.local.dir", scratch)
            .config("spark.driver.memory", os.environ.get("GP_SPARK_MEM", "2g"))
            .config("spark.sql.shuffle.partitions", str(shuffle))  # 4 cores, ~25M rows: 8 is plenty
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.showConsoleProgress", "false")
            # Parquet buffers one row group per open file in heap; 128 MB default is too big for a ~1 GB heap.
            .config("spark.hadoop.parquet.block.size", os.environ.get("GP_PARQUET_BLOCK", str(128 * 1024 * 1024)))
            .getOrCreate())


def read_raw(spark: SparkSession, raw_glob: str) -> DataFrame:
    df = spark.read.csv(raw_glob, sep="\t", header=False, inferSchema=False)
    return df.select(*[F.col(f"_c{i}").alias(name) for i, name in USED.items()])


def clean(df: DataFrame) -> DataFrame:
    """Dedupe, type, filter and classify. Lazy: no action is triggered here."""
    def num(c: str, t: str):  # malformed numbers -> NULL, not a failed job
        return F.expr(f"try_cast({c} as {t})")

    df = (df.dropDuplicates(["GLOBALEVENTID"])
            .withColumn("date", to_date("SQLDATE"))
            .withColumn("added", to_date("DATEADDED"))
            .withColumn("country", F.col("ActionGeo_CountryCode"))
            .filter(is_kept(F.col("date"), F.col("added"), F.col("country"))))
    return df.select(
        F.col("GLOBALEVENTID").alias("id"), "date", "added",
        F.date_format("date", "yyyy-MM").alias("month"), "country",
        F.col("Actor1Name").alias("actor1_name"), F.col("Actor1CountryCode").alias("actor1"),
        F.col("Actor2Name").alias("actor2_name"), F.col("Actor2CountryCode").alias("actor2"),
        F.col("EventCode").alias("event_code"), F.col("EventRootCode").alias("root"),
        group_of(F.col("EventRootCode")).alias("group"), num("GoldsteinScale", "double").alias("goldstein"),
        num("NumMentions", "int").alias("mentions"), num("NumArticles", "int").alias("articles"),
        num("AvgTone", "double").alias("tone"), F.col("SOURCEURL").alias("url"),
        near_dup_key().alias("event_key"))


def near_dup_key():
    """Same day, actors, event code and place = one real-world event (schema.NEAR_DUP_KEY).

    Each part is coalesced to "" so that a missing actor cannot shift the others: concat_ws
    skips NULLs, which would make (NULL, "GOV") and ("GOV", NULL) the same key.
    """
    return F.concat_ws("|", *[F.coalesce(F.col(c), F.lit("")) for c in NEAR_DUP_KEY])


def funnel(raw: DataFrame) -> dict:
    """Row counts at each cleaning step, in one pass (one shuffle on the event id)."""
    date, added, place = to_date("SQLDATE"), to_date("DATEADDED"), F.col("ActionGeo_CountryCode")
    # first() over a pair, not two separate first() calls: Spark does not promise that two
    # first() aggregates pick the same row, so "kept" could come from a different copy than "valid".
    per_id = (raw.groupBy("GLOBALEVENTID")
                 .agg(F.count("*").alias("n"),
                      F.first(F.struct(has_place_and_date(date, place).alias("valid"),
                                       is_kept(date, added, place).alias("kept"))).alias("f"))
                 .select("n", F.col("f.valid").alias("valid"), F.col("f.kept").alias("kept")))
    r = per_id.agg(F.sum("n").alias("raw_rows"), F.count("*").alias("after_dedupe"),
                   F.sum(F.col("valid").cast("int")).alias("with_country_and_date"),
                   F.sum(F.col("kept").cast("int")).alias("kept")).first()
    return {k: int(r[k] or 0) for k in r.asDict()}


def _distinct(name: str):
    return F.countDistinct(F.when(F.col("group") == name, F.col("event_key"))).alias(f"{name}_distinct")


def _counts() -> list:
    return [count_group("protest"), count_group("conflict"), count_group("cooperation"), count_group("other"),
            F.count("*").alias("total_events"), F.sum("goldstein").alias("sum_goldstein"),
            F.sum("tone").alias("sum_tone"), F.sum("articles").cast("long").alias("sum_articles")]


def build_gold(ev: DataFrame, first_day: str, last_day: str) -> dict[str, DataFrame]:
    """All gold tables. `ev` is the silver events table.

    Days before `first_day` appear only through the 7-day lag window of the first file, so
    they are partial and are cut here (they stay in silver).
    """
    ev = ev.filter((F.col("date") >= first_day) & (F.col("date") <= last_day))
    cd = ev.groupBy("country", "date").agg(
        *_counts(), *[_distinct(g) for g in ("protest", "conflict", "cooperation", "other")],
        F.countDistinct("event_key").alias("distinct_events"))
    cm = ev.groupBy("country", "month").agg(*_counts())
    for k in ("protest", "conflict", "cooperation"):
        cm = cm.withColumn(f"{k}_share", F.col(k) / F.col("total_events"))
    dy = (ev.filter(F.col("actor1").isNotNull() & F.col("actor2").isNotNull() & (F.col("actor1") != F.col("actor2")))
            .groupBy("actor1", "actor2", "month")
            .agg(F.count("*").alias("events"), F.sum("goldstein").alias("sum_goldstein"),
                 count_group("conflict"), count_group("cooperation")))
    rm = ev.groupBy("country", "month", "root").agg(F.count("*").alias("events"))
    # One row per (country, day, url): several coded events often come from the same article.
    by_url = (ev.filter(F.col("url").isNotNull())
                .groupBy("country", "date", "url")
                .agg(F.max("mentions").alias("mentions"), F.count("*").alias("events"),
                     F.max_by("root", "mentions").alias("root"), F.max_by("group", "mentions").alias("group"),
                     F.max_by("actor1_name", "mentions").alias("actor1_name"),
                     F.max_by("actor2_name", "mentions").alias("actor2_name")))
    w = Window.partitionBy("country", "date").orderBy(F.desc("mentions"), F.desc("events"), "url")
    top = by_url.withColumn("rank", F.row_number().over(w)).filter("rank <= 3")
    return {"country_day": cd, "country_month": cm, "dyad_month": dy, "root_month": rm, "top_events": top}


def run(raw_glob: str | None = None, warehouse: str | None = None, export: Path = PROCESSED) -> dict:
    raw_glob = raw_glob or str(ROOT / "data" / "staged" / "*.CSV.gz")
    warehouse = (warehouse or str(ROOT / "data" / "warehouse")).rstrip("/")
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    t0 = time.time()
    raw = read_raw(spark, raw_glob)
    q = funnel(raw)
    t1 = time.time()

    silver = f"{warehouse}/silver/events"
    # Hashing on month alone puts a whole month in one task: fine for 6 months, out of heap for
    # 2 years (~11M rows per task). Adding country spreads each month over many small tasks.
    parts = int(os.environ.get("GP_SILVER_PARTS", 8))
    keys = ["month", "country"] if parts > 8 else ["month"]
    clean(raw).repartition(parts, *keys).write.mode("overwrite").partitionBy("month").parquet(silver)
    t2 = time.time()

    ev = spark.read.parquet(silver)
    span = ev.agg(F.min("added").alias("a"), F.max("added").alias("b")).first()
    first_day, last_day = str(span["a"]), str(span["b"])
    export.mkdir(parents=True, exist_ok=True)
    gold_rows = {}
    for name, df in build_gold(ev, first_day, last_day).items():
        df.coalesce(1).write.mode("overwrite").parquet(f"{warehouse}/gold/{name}")
        pdf = spark.read.parquet(f"{warehouse}/gold/{name}").toPandas()  # gold is small by design
        if "date" in pdf:
            pdf["date"] = pdf["date"].astype("datetime64[ns]")
        pdf.to_parquet(export / f"{name}.parquet", index=False)
        gold_rows[name] = len(pdf)
    t3 = time.time()

    q.update({
        "engine": f"Spark {spark.version} local[{spark.sparkContext.defaultParallelism}]",
        "raw": raw_glob, "warehouse": warehouse, "first_day": first_day, "last_day": last_day,
        "input_files": len(raw.inputFiles()), "shuffle_partitions": int(spark.conf.get("spark.sql.shuffle.partitions")),
        "seconds": {"funnel": round(t1 - t0, 1), "silver": round(t2 - t1, 1), "gold": round(t3 - t2, 1),
                    "total": round(t3 - t0, 1)},
        "gold_rows": gold_rows,
    })
    (export / "quality.json").write_text(json.dumps(q, indent=2))
    print(json.dumps(q, indent=2))
    spark.stop()
    return q
