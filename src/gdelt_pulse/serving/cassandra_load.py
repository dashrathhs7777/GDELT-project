"""Load the gold country-day table into Cassandra and time a dashboard-style read.

Table design follows the query, not the data: the interface asks for "every day of one
place", so the place is the partition key and the date the clustering column. One
partition holds at most one row per day (182 here), far below Cassandra's comfort limit.

Run: python -m gdelt_pulse.serving.cassandra_load   (with src on PYTHONPATH)
"""
from __future__ import annotations

import json
import time
from pathlib import Path

import pandas as pd
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

ROOT = Path(__file__).resolve().parents[3]
COLS = ["country", "date", "protest", "conflict", "cooperation", "other", "total_events",
        "sum_goldstein", "sum_tone", "sum_articles"]
DDL_KS = ("CREATE KEYSPACE IF NOT EXISTS gdelt WITH replication = "
          "{'class': 'SimpleStrategy', 'replication_factor': 1}")
DDL_T = """CREATE TABLE IF NOT EXISTS gdelt.country_day (
  country text, date date, protest bigint, conflict bigint, cooperation bigint, other bigint,
  total_events bigint, sum_goldstein double, sum_tone double, sum_articles bigint,
  PRIMARY KEY ((country), date)) WITH CLUSTERING ORDER BY (date ASC)"""


def main(host: str = "127.0.0.1") -> dict:
    s = Cluster([host]).connect()
    s.execute(DDL_KS)
    s.execute(DDL_T)
    df = pd.read_parquet(ROOT / "data" / "processed" / "country_day.parquet")
    q = s.prepare(f"INSERT INTO gdelt.country_day ({', '.join(COLS)}) VALUES ({', '.join('?' * len(COLS))})")
    rows = [(r.country, r.date.date(), int(r.protest), int(r.conflict), int(r.cooperation), int(r.other),
             int(r.total_events), float(r.sum_goldstein), float(r.sum_tone), int(r.sum_articles))
            for r in df.itertuples()]
    t = time.time()
    execute_concurrent_with_args(s, q, rows, concurrency=64)  # async pipelining, not one round trip per row
    load_s = time.time() - t
    n = s.execute("SELECT count(*) FROM gdelt.country_day").one()[0]
    read = s.prepare("SELECT date, conflict, total_events FROM gdelt.country_day WHERE country = ?")
    lat = []
    for code in ["US", "IN", "UK", "RS", "IS", "IR", "CH", "UP", "FR", "NI"] * 20:
        t = time.perf_counter()
        list(s.execute(read, [code]))
        lat.append((time.perf_counter() - t) * 1000)
    lat.sort()
    res = {"rows_loaded": len(rows), "rows_in_table": int(n), "load_seconds": round(load_s, 2),
           "rows_per_second": round(len(rows) / load_s), "read_ms_median": round(lat[len(lat) // 2], 2),
           "read_ms_p95": round(lat[int(len(lat) * 0.95)], 2), "reads": len(lat)}
    s.cluster.shutdown()
    (ROOT / "data" / "processed" / "cassandra_check.json").write_text(json.dumps(res, indent=2))
    print(json.dumps(res, indent=2))
    return res


if __name__ == "__main__":
    main()
