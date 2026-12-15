"""Live SQL console: ask questions of the real-time GDELT stream (and two years of history).

  source scripts/stack.sh env && scripts/live_demo.sh start     # services + live producer
  python scripts/live_sql.py                                    # this console

At the prompt:
  1 .. 7          run a ready-made question (list with `help`)
  any SQL;        run your own Spark SQL (end with ;) over live_events, live_places, usual,
                  history, and the Hive tables gdelt.* on HDFS
  status          the two streaming queries: last batch, rows, Kafka offset
  cass KE         read one place from Cassandra (the serving store) and time it
  place KE        set the place used by question 6
  show 4          print the SQL of a question
  watch 2         rerun a question every 15 s until Ctrl+C (shows the table growing)
  quit
"""
import argparse
import os
import readline  # noqa: F401 - arrow keys and history at the prompt
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

import logging  # noqa: E402

import pandas as pd  # noqa: E402

logging.getLogger("SQLQueryContextLogger").setLevel(logging.CRITICAL)  # errors are printed in one line below

from gdelt_pulse.pipeline import live_sql as L  # noqa: E402
from gdelt_pulse.reference import countries  # noqa: E402

pd.set_option("display.width", 200, "display.max_columns", 20, "display.max_colwidth", 60)
BOLD, DIM, OFF = ("\033[1m", "\033[2m", "\033[0m") if sys.stdout.isatty() else ("", "", "")


def show(pdf: pd.DataFrame, secs: float) -> None:
    if "country" in pdf.columns:  # FIPS codes are easy to misread (CH is China): add names
        pdf.insert(1, "name", pdf["country"].map(countries.name))
    print(pdf.to_string(index=False) if len(pdf) else "(no rows yet: the stream may still be starting)")
    print(f"{DIM}{len(pdf)} rows in {secs:.2f} s{OFF}\n")


def question_sql(i: int, place: str) -> str:
    sql = L.QUERIES[i][1]
    return sql.replace("{place}", place).replace("{q4}", L.QUERIES[3][1])


def cassandra(code: str) -> None:
    from cassandra.cluster import Cluster

    s = Cluster(["127.0.0.1"]).connect()
    q = s.prepare(f"SELECT date, total_events, conflict, protest, cooperation FROM gdelt.{L.LIVE_TABLE} WHERE country = ?")
    t = time.perf_counter()
    rows = list(s.execute(q, [code]))
    ms = (time.perf_counter() - t) * 1000
    s.cluster.shutdown()
    print(f"{DIM}CQL: SELECT ... FROM gdelt.{L.LIVE_TABLE} WHERE country = '{code}'   (one partition){OFF}")
    show(pd.DataFrame([r._asdict() for r in rows]), ms / 1000)
    print(f"{DIM}Cassandra answered in {ms:.1f} ms{OFF}\n")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--topic", default=L.LIVE_TOPIC)
    p.add_argument("--no-cassandra", action="store_true", help="only the in-memory stream")
    a = p.parse_args()

    print("Starting Spark (Kafka connector, Hive metastore) ...", flush=True)
    spark = L.session()
    print(L.register_history(spark))
    qs = L.start_streams(spark, a.topic, cassandra=not a.no_cassandra)  # creates live_events
    L.define_views(spark)
    print(f"usual = medians per place, computed by Spark from history ({spark.table('usual').count()} places)")
    print(f"streams started on Kafka topic '{a.topic}': {', '.join(qs)}  (micro-batch every 10 s)")
    print("reading what is already in Kafka ...", flush=True)
    t = time.time()
    qs["live_events"].processAllAvailable()  # so the first question is not asked of an empty table
    n = spark.table("live_events").count()
    print(f"live_events: {n:,} events after cleaning, in {time.time() - t:.0f} s; new files keep arriving\n")
    print(__doc__.split("At the prompt:")[1])
    place = "KE"

    while True:
        try:
            line = input(f"{BOLD}spark-live>{OFF} ").strip()
            while line and not line.endswith(";") and line.split()[0].lower() not in {
                    "status", "cass", "place", "show", "watch", "help", "quit", "exit"} and not line.isdigit():
                line += " " + input("        ...> ").strip()
            if not line:
                continue
            cmd, *rest = line.rstrip(";").split()
            cmd = cmd.lower()
            if cmd in {"quit", "exit"}:
                break
            if cmd == "help":
                for i, (title, _) in enumerate(L.QUERIES, 1):
                    print(f"  {i}  {title}")
                print()
            elif cmd == "status":
                print("\n".join(L.stream_status(qs)) + "\n")
            elif cmd == "cass":
                cassandra((rest or [place])[0].upper())
            elif cmd == "place":
                place = (rest or [place])[0].upper()
                print(f"place = {place} ({countries.name(place)})\n")
            elif cmd == "show":
                print(question_sql(int(rest[0]) - 1, place).strip() + "\n")
            elif cmd == "watch":
                i = int(rest[0]) - 1
                print(f"{BOLD}{L.QUERIES[i][0]}{OFF}  (every 15 s, Ctrl+C to stop)")
                try:
                    while True:
                        print(f"{DIM}{time.strftime('%H:%M:%S')}{OFF}")
                        show(*L.timed_sql(spark, question_sql(i, place)))
                        time.sleep(15)
                except KeyboardInterrupt:
                    print()
            elif cmd.isdigit():
                i = int(cmd) - 1
                print(f"{BOLD}{L.QUERIES[i][0]}{OFF}")
                if i == len(L.QUERIES) - 1:
                    plan = spark.sql(question_sql(i, place)).collect()[0][0]
                    print(plan.split("\n\n(1)")[0])  # the tree; the per-node details run to pages
                    print(f"{DIM}live stream = LocalTableScan; two-year Hive table on HDFS = Scan parquet "
                          f"gdelt.country_day; joined by BroadcastHashJoin (the small side is copied to every task){OFF}\n")
                else:
                    show(*L.timed_sql(spark, question_sql(i, place)))
            else:
                show(*L.timed_sql(spark, line.rstrip(";")))
        except (KeyboardInterrupt, EOFError):
            print()
            break
        except Exception as e:  # noqa: BLE001 - a bad query must not end the demo
            print(f"error: {str(e).splitlines()[0][:300]}\n")
    for q in qs.values():
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
