"""Collect the measured runs into docs/results/benchmarks.md and data/processed/benchmarks.json.

Reads only files written by real runs (quality.json, engine_check.json, timings.json, ...).
A run that has not happened is left out, never filled in.
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
P = ROOT / "data" / "processed"


def load(name):
    p = P / name
    return json.loads(p.read_text()) if p.exists() else None


if __name__ == "__main__":
    q, ec, tm = load("quality.json"), load("engine_check.json"), load("timings.json") or {}
    cas, st = load("cassandra_check.json"), load("stream_check.json")
    engine = q["engine"].split()[-1] if q else "local[*]"
    rows, md = [], ["# Benchmarks (measured)", "",
                    "Machine: 4 cores, 7 GB RAM, laptop running a desktop session at the same time. "
                    f"Single node: HDFS with one DataNode, Spark `{engine}`, MapReduce LocalJobRunner. "
                    "These are wall-clock times of single runs, not averages.", ""]
    if q:
        md += ["## Input and cleaning funnel", "", "| Step | Rows |", "| --- | ---: |",
               f"| Daily files read | {q['input_files']} |",
               f"| Raw rows | {q['raw_rows']:,} |", f"| After removing duplicate event IDs | {q['after_dedupe']:,} |",
               f"| With a place and a valid date | {q['with_country_and_date']:,} |",
               f"| Reported within 7 days (kept) | {q['kept']:,} |", "",
               f"Span of file dates: {q['first_day']} to {q['last_day']}. "
               f"Gold tables: " + ", ".join(f"`{k}` {v:,} rows" for k, v in q["gold_rows"].items()) + ".", ""]
        s = q["seconds"]
        rows += [{"engine": "Spark", "task": "Count the cleaning funnel (one pass, shuffle on event ID)", "seconds": s["funnel"]},
                 {"engine": "Spark", "task": "Clean, deduplicate, write event table to HDFS", "seconds": s["silver"]},
                 {"engine": "Spark", "task": "Build five aggregate tables from the event table", "seconds": s["gold"]}]
    if "mapreduce" in tm:
        rows.append({"engine": "MapReduce", "task": "Count by place, month and kind (Hadoop Streaming, HDFS input)", "seconds": tm["mapreduce"]})
    if "spark_same_count" in tm:
        rows.append({"engine": "Spark", "task": "The same count as MapReduce, from the raw files", "seconds": tm["spark_same_count"]})
    if "pandas" in tm:
        rows.append({"engine": "pandas", "task": "Place-day counts, one core, file by file", "seconds": tm["pandas"]})
    if "stage" in tm:
        rows.append({"engine": "Python", "task": "Re-compress 182 zips as gzip (4 processes)", "seconds": tm["stage"]})
    if "hdfs_put" in tm:
        rows.append({"engine": "HDFS", "task": "Copy 182 staged files into HDFS", "seconds": tm["hdfs_put"]})
    md += ["## Runtimes", "", "| Engine | Task | Seconds |", "| --- | --- | ---: |"]
    md += [f"| {r['engine']} | {r['task']} | {r['seconds']:.1f} |" for r in rows] + [""]
    like = {k: tm[k] for k in ("mapreduce", "spark_same_count", "pandas") if k in tm}
    names = {"mapreduce": "MapReduce", "spark_same_count": "Spark", "pandas": "pandas"}
    md += ["### How to read the runtimes", ""]
    if like:
        md.append("- Like-for-like counts over the same files: "
                  + ", ".join(f"{names[k]} {v:.0f} s" for k, v in like.items()) + ". "
                  "On one machine there is little to distribute across: each is limited by gunzipping and "
                  "parsing the text, and a few cores shared with a desktop do not beat one core reading local "
                  "files by much once JVM start-up, HDFS and Python-JVM pipes are paid for.")
    md += ["- The case for Spark and HDFS here is what pandas cannot do (the full event table does not fit "
           "in 7 GB of memory, so pandas has to work file by file and cannot deduplicate across files) and "
           "how each behaves as data and machines are added, which a single run does not measure. See "
           "docs/explanation/proposal.md, section 2.1."]
    if q:
        md.append(f"- Spark's long step ({q['seconds']['silver']:.0f} s) is the only one that shuffles and "
                  f"writes all {q['kept'] / 1e6:.1f} million kept rows (with URLs) as Parquet.")
    md.append("")
    if ec:
        md += ["## Do the engines agree?", "",
               f"MapReduce and Spark were compared on every place, month and kind key: {ec['keys']:,} keys, "
               f"{ec['mismatched_keys']:,} differ. MapReduce counted {ec['mr_events']:,} events, Spark {ec['spark_events']:,}.", ""]
        if ec["mismatched_keys"]:
            md += ["The difference is expected: the mapper does not remove repeated event IDs, the Spark job does. "
                   "Largest differences:", "", "```json", json.dumps(ec["largest_differences"], indent=1), "```", ""]
    if "pandas_vs_spark" in tm:
        md += [f"pandas and Spark place-day tables: {tm['pandas_vs_spark']}", ""]
    if cas or st:
        md += ["## Serving and streaming", "",
               "The Cassandra and Kafka checks below come from their own runs (`cassandra_check.json`, "
               "`stream_check.json`). If `country_day` above has more rows than Cassandra loaded, they "
               "were measured on an earlier, smaller slice and have not been rerun.", ""]
    if cas:
        md += ["## Cassandra", "", f"Loaded {cas['rows_loaded']:,} place-day rows in {cas['load_seconds']} s "
               f"({cas['rows_per_second']:,} rows/s, pipelined inserts). Reading every day of one place "
               f"(one partition): median {cas['read_ms_median']} ms, 95th percentile {cas['read_ms_p95']} ms over {cas['reads']} reads.", ""]
    if st:
        md += ["## Kafka and Structured Streaming", "",
               f"Replayed {st['input_rows']:,} event rows through Kafka; Spark processed them in {st['micro_batches']} "
               f"micro-batches in {st['seconds']} s and upserted running place-day counts into Cassandra.", "",
               "| Day | Streamed events | Batch events |", "| --- | ---: | ---: |"]
        md += [f"| {d} | {v['stream']:,} | {v['batch']:,} |" for d, v in st["check"]["days"].items()] + [""]
        if st.get("note"):
            md += [st["note"], ""]
    (ROOT / "docs" / "results" / "benchmarks.md").write_text("\n".join(md), encoding="utf-8")
    (P / "benchmarks.json").write_text(json.dumps(rows, indent=1))
    print("\n".join(md))
