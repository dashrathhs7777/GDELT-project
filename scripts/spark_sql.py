"""Batch Spark SQL console: query the processed two-year GDELT data on HDFS through the Hive metastore.

  source scripts/stack.sh env && scripts/stack.sh hdfs-start     # only HDFS is needed
  python scripts/spark_sql.py

Tables (Hive, external, Parquet on HDFS):
  gdelt.events         silver: one row per cleaned event, 82.7M rows, partitioned by month (7 GB)
  gdelt.country_day    gold: per place per day counts (protest, conflict, cooperation, tone ...)
  gdelt.country_month  gold: per place per month, with shares
  gdelt.dyad_month     gold: actor pair per month
  gdelt.root_month     gold: CAMEO root code per place per month
  gdelt.top_events     gold: most-covered stories per place-day
  predictions          MLlib model output on HDFS (/gdelt/ml/predictions/m2)

At the prompt:
  1 .. 11         run a ready-made question (list with `help`)
  any SQL;        run your own Spark SQL (end with ;)
  show 6          print the SQL of a question
  place KE        set the place used by questions 2, 4 and 9
  tables          list the tables and their columns
  quit
"""
import argparse
import logging
import os
import readline  # noqa: F401 - arrow keys and history at the prompt
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

import pandas as pd  # noqa: E402

from gdelt_pulse.pipeline import live_sql as L  # noqa: E402
from gdelt_pulse.reference import countries  # noqa: E402

logging.getLogger("SQLQueryContextLogger").setLevel(logging.CRITICAL)
pd.set_option("display.width", 200, "display.max_columns", 20, "display.max_colwidth", 70)
BOLD, DIM, OFF = ("\033[1m", "\033[2m", "\033[0m") if sys.stdout.isatty() else ("", "", "")

QUERIES = [
    ("Full scan: all 82.7M silver events on HDFS, by month (reads every partition)", """
        SELECT month, count(*) AS events, sum(articles) AS articles, round(avg(tone), 2) AS avg_tone
        FROM gdelt.events GROUP BY month ORDER BY month"""),
    ("Partition pruning: one place, one month (reads 1 of 25 partitions)", """
        SELECT `group`, count(*) AS events, round(avg(tone), 2) AS avg_tone,
               round(avg(goldstein), 2) AS avg_goldstein
        FROM gdelt.events WHERE month = '2024-06' AND country = '{place}'
        GROUP BY `group` ORDER BY events DESC"""),
    ("Spark plan for question 2: partition and filter pushdown", "EXPLAIN {q2}"),
    ("Silver vs gold: the aggregate matches the raw rows (same place, same month)", """
        SELECT 'silver gdelt.events' AS layer, count(*) AS events
        FROM gdelt.events WHERE month = '2024-06' AND country = '{place}'
        UNION ALL
        SELECT 'gold gdelt.country_day', sum(total_events)
        FROM gdelt.country_day WHERE country = '{place}' AND date_format(date, 'yyyy-MM') = '2024-06'"""),
    ("Busiest places over two years, with conflict and protest shares", """
        SELECT country, sum(total_events) AS events,
               round(100 * sum(conflict) / sum(total_events), 1) AS conflict_pct,
               round(100 * sum(protest) / sum(total_events), 1) AS protest_pct,
               round(sum(sum_tone) / sum(total_events), 2) AS avg_tone
        FROM gdelt.country_day GROUP BY country ORDER BY events DESC LIMIT 10"""),
    ("Protest spikes: days far above the place's own normal (CTE + median + join)", """
        WITH d AS (SELECT country, date, total_events, protest / total_events AS p
                   FROM gdelt.country_day WHERE total_events >= 500),
             m AS (SELECT country, percentile_approx(p, 0.5) AS usual FROM d GROUP BY country)
        SELECT d.country, d.date, d.total_events, round(100 * d.p, 1) AS protest_pct,
               round(100 * m.usual, 1) AS usual_pct, round(d.p / m.usual, 1) AS times_usual
        FROM d JOIN m USING (country) WHERE m.usual > 0
        ORDER BY times_usual DESC LIMIT 10"""),
    ("Biggest month-on-month jumps in conflict share (window function LAG)", """
        SELECT country, month, round(100 * conflict_share, 1) AS conflict_pct,
               round(100 * (conflict_share - lag(conflict_share) OVER (PARTITION BY country ORDER BY month)), 1)
                 AS change_pts
        FROM gdelt.country_month WHERE total_events >= 2000
        ORDER BY change_pts DESC NULLS LAST LIMIT 10"""),
    ("Who fights whom: actor pairs with the most conflict events", """
        SELECT actor1, actor2, sum(events) AS events, sum(conflict) AS conflict,
               round(sum(sum_goldstein) / sum(events), 2) AS avg_goldstein
        FROM gdelt.dyad_month WHERE actor1 <> actor2
        GROUP BY actor1, actor2 ORDER BY conflict DESC LIMIT 10"""),
    ("Most-covered stories for one place, 18-30 June 2024", """
        SELECT date, mentions, `group`, actor1_name, actor2_name, substr(url, 1, 80) AS url
        FROM gdelt.top_events
        WHERE country = '{place}' AND date BETWEEN '2024-06-18' AND '2024-06-30'
        ORDER BY mentions DESC LIMIT 8"""),
    ("World mood by month: average tone and Goldstein score", """
        SELECT month, sum(total_events) AS events,
               round(sum(sum_tone) / sum(total_events), 2) AS avg_tone,
               round(sum(sum_goldstein) / sum(total_events), 2) AS avg_goldstein
        FROM gdelt.country_month GROUP BY month ORDER BY month"""),
    ("MLlib output on HDFS: places most likely to see protests rise next week", """
        SELECT country, week, round(gbt, 3) AS gbt_probability, round(logistic, 3) AS logistic_probability,
               y AS actually_rose
        FROM predictions
        WHERE measure = 'protest' AND week = (SELECT max(week) FROM predictions)
        ORDER BY gbt DESC LIMIT 10"""),
]


def question_sql(i: int, place: str) -> str:
    return QUERIES[i][1].replace("{q2}", QUERIES[1][1]).replace("{place}", place)


def show(pdf: pd.DataFrame, secs: float) -> None:
    if "country" in pdf.columns:  # FIPS codes are easy to misread (CH is China): add names
        pdf.insert(1, "name", pdf["country"].map(countries.name))
    print(pdf.to_string(index=False) if len(pdf) else "(no rows)")
    print(f"{DIM}{len(pdf)} rows in {secs:.2f} s{OFF}\n")


def main() -> None:
    argparse.ArgumentParser(description=__doc__.split("\n")[0]).parse_args()
    print("Starting Spark (Hive metastore, HDFS) ...", flush=True)
    t = time.time()
    spark = L.session()
    tables = [r.tableName for r in spark.sql("SHOW TABLES IN gdelt").collect()]
    spark.read.parquet(f"{L.HDFS}/ml/predictions/m2").createOrReplaceTempView("predictions")
    print(f"Spark {spark.version} up in {time.time() - t:.0f} s; Hive tables: "
          f"{', '.join('gdelt.' + n for n in tables)}; view: predictions\n")
    print(__doc__.split("At the prompt:")[1])
    place = "KE"

    while True:
        try:
            line = input(f"{BOLD}spark-sql>{OFF} ").strip()
            while line and not line.endswith(";") and not line.isdigit() and line.split()[0].lower() not in {
                    "show", "place", "tables", "help", "quit", "exit"}:
                line += " " + input("       ...> ").strip()
            if not line:
                continue
            cmd, *rest = line.rstrip(";").split()
            cmd = cmd.lower()
            if cmd in {"quit", "exit"}:
                break
            if cmd == "help":
                for i, (title, _) in enumerate(QUERIES, 1):
                    print(f"  {i:>2}  {title}")
                print()
            elif cmd == "tables":
                for n in tables + ["predictions"]:
                    df = spark.table(n if n == "predictions" else f"gdelt.{n}")
                    print(f"{BOLD}{n}{OFF}: {', '.join(df.columns)}")
                print()
            elif cmd == "place":
                place = (rest or [place])[0].upper()
                print(f"place = {place} ({countries.name(place)})\n")
            elif cmd == "show" and rest:
                print(question_sql(int(rest[0]) - 1, place).strip() + "\n")
            elif cmd.isdigit():
                i = int(cmd) - 1
                print(f"{BOLD}{QUERIES[i][0]}{OFF}")
                if QUERIES[i][1].startswith("EXPLAIN"):
                    plan = spark.sql(question_sql(i, place)).collect()[0][0]
                    print(plan)
                    print(f"{DIM}PartitionFilters: Spark opens only month=2024-06 on HDFS; PushedFilters: the "
                          f"country test goes down to the Parquet reader; ReadSchema: only 3 of 18 columns are read{OFF}\n")
                else:
                    show(*L.timed_sql(spark, question_sql(i, place)))
            else:
                show(*L.timed_sql(spark, line.rstrip(";")))
        except (KeyboardInterrupt, EOFError):
            print()
            break
        except Exception as e:  # noqa: BLE001 - a bad query must not end the demo
            print(f"error: {str(e).splitlines()[0][:300]}\n")
    spark.stop()


if __name__ == "__main__":
    main()
