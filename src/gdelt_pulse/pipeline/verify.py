"""Equivalence check: MapReduce output vs the Spark silver table, key by key.

Both engines implement the same rule (schema.py); if their country|month|group counts
differ, one of them is wrong. Run: python scripts/verify_engines.py
"""
from __future__ import annotations

from pyspark.sql import functions as F

from .clean_aggregate import get_spark


def run(mr_out: str, silver: str) -> dict:
    spark = get_spark("gdelt_verify")
    spark.sparkContext.setLogLevel("ERROR")
    mr = (spark.read.csv(mr_out, sep="\t").toDF("key", "mr")
          .withColumn("mr", F.col("mr").cast("long")))
    sp = (spark.read.parquet(silver)
          .groupBy(F.concat_ws("|", "country", F.date_format("date", "yyyyMM"), "group").alias("key"))
          .agg(F.count("*").alias("spark")))
    j = mr.join(sp, "key", "full_outer").fillna(0)
    r = j.agg(F.count("*").alias("keys"), F.sum("mr").alias("mr_events"), F.sum("spark").alias("spark_events"),
              F.sum((F.col("mr") != F.col("spark")).cast("int")).alias("mismatched_keys")).first().asDict()
    worst = [x.asDict() for x in j.filter("mr != spark").orderBy(F.desc(F.abs(F.col("mr") - F.col("spark")))).limit(5).collect()]
    spark.stop()
    return {**{k: int(v) for k, v in r.items()}, "largest_differences": worst}


def spark_same_count(raw_glob: str) -> tuple[int, float]:
    """Time Spark doing exactly what the MapReduce job does: raw files -> filtered counts per
    country|month|group, no dedupe, nothing written. For a like-for-like runtime comparison."""
    import time

    from .clean_aggregate import read_raw
    from .schema import CONFLICT_ROOTS, COOPERATION_ROOTS, MAX_LAG_DAYS, PROTEST_ROOTS

    spark = get_spark("gdelt_same_count")
    spark.sparkContext.setLogLevel("ERROR")
    t = time.time()
    df = (read_raw(spark, raw_glob)
          .withColumn("date", F.expr("to_date(try_to_timestamp(SQLDATE, 'yyyyMMdd'))"))
          .withColumn("added", F.expr("to_date(try_to_timestamp(DATEADDED, 'yyyyMMdd'))"))
          .filter(F.col("date").isNotNull() & (F.col("ActionGeo_CountryCode") != ""))
          .filter(F.datediff("added", "date") <= MAX_LAG_DAYS)
          .withColumn("group", F.when(F.col("EventRootCode").isin(*PROTEST_ROOTS), "protest")
                      .when(F.col("EventRootCode").isin(*CONFLICT_ROOTS), "conflict")
                      .when(F.col("EventRootCode").isin(*COOPERATION_ROOTS), "cooperation").otherwise("other")))
    out = df.groupBy("ActionGeo_CountryCode", F.date_format("date", "yyyyMM"), "group").count().collect()
    secs = time.time() - t
    spark.stop()
    return len(out), secs
