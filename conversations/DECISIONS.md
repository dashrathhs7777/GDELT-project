# Decisions log

| Date | Decision | Why |
| --- | --- | --- |
| 2026-11-05 | Tools: HDFS, MapReduce, Spark, Hive, Kafka, Cassandra (skip HBase/Pig/Sqoop unless examiner requires) | Syllabus lists all; each chosen tool has a distinct job |
| 2026-11-05 | Spark runs in a container, not local JDK | Local Java is 23, Spark 3.5 needs 8/11/17 |
| 2026-11-06 | Drop events with DATEADDED - SQLDATE > 7 days (MAX_LAG_DAYS) in Spark, MapReduce and local code | Pilot daily files contained events dated back to 2014; they create fake low-volume history |
| 2026-11-06 | Local pandas aggregator = fallback + correctness oracle, not the BDA deliverable | Docker engine was down; lets dashboard run on real data |
| 2026-11-11 | Stack runs from tarballs under `~/.local/share/gdelt-pulse` (JDK 17, Hadoop 3.4.2, Kafka 4.3.2, Cassandra 5.0.9, PySpark 4.0.1), no Docker (`scripts/stack.sh`) | Docker is not installed on this machine and needs root; tarballs need neither. Supersedes the 2026-11-05 "Spark in a container" decision for now; `infra/docker-compose.yml` stays untested |
| 2026-11-11 | Working slice: 1 Jan to 30 Jun 2024, 182 daily files, 1.5 GB zipped, 23,395,578 rows (proposed final span is still OPEN, see `docs/PROPOSAL.md`) | Large enough for real weekly patterns and a 3-engine benchmark; small enough for a 7 GB laptop |
| 2026-11-11 | Raw zips are re-compressed to gzip in `data/staged` before HDFS | Hadoop and Spark cannot read .zip; gzip is read natively and one day fits in one block |
| 2026-11-11 | Tables store sums, not averages; shares and means are computed at read time | Sums can be added exactly to any coarser grain (week, month, world); averages cannot |
| 2026-11-11 | Gold tables keep only dates inside the span of the files (silver keeps everything) | Days before the first file appear only through the 7-day lag window and are partial; this caused the "India 100% protest" artifact in the pilot dashboard |
| 2026-11-11 | Unit of analysis in the interface is the week; a week is scored only with at least 1,000 events, and a place needs 12 such weeks | Daily and small-country shares are noise. At a 200-event cutoff the top "anomalies" were Grenada and Luxembourg; at 1,000 they are Kenya's finance-bill protests and the US campus protests |
| 2026-11-11 | "Unusual" = robust z-score against the place's own median week (MAD, with a binomial floor) | Compares each place with itself, so heavily covered countries do not dominate; no trained model needed |
| 2026-11-11 | Interface is a FastAPI + DuckDB read API with a hand-written page (`app/`); Streamlit dashboard kept but no longer the main interface | Reasons in `docs/DESIGN.md` |
| 2026-11-11 | Spark shuffle scratch goes to disk under `$GP_HOME/spark-tmp`, not `/tmp` | `/tmp` is RAM-backed here; the first full run died with "Disk quota exceeded" |
| | Course rubric / required tech? | Partly answered: show several tools |
| | Deadline, team size, hardware? | OPEN |
| | Date span + geography for GDELT slice | OPEN (after pilot) |
