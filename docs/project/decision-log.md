# Decisions log

| Date | Decision | Why |
| --- | --- | --- |
| 2026-11-05 | Tools: HDFS, MapReduce, Spark, Hive, Kafka, Cassandra (skip HBase/Pig/Sqoop unless examiner requires) | Syllabus lists all; each chosen tool has a distinct job |
| 2026-11-05 | Spark runs in a container, not local JDK | Local Java is 23, Spark 3.5 needs 8/11/17 |
| 2026-11-06 | Drop events with DATEADDED - SQLDATE > 7 days (MAX_LAG_DAYS) in Spark, MapReduce and local code | Pilot daily files contained events dated back to 2014; they create fake low-volume history |
| 2026-11-06 | Local pandas aggregator = fallback + correctness oracle, not the BDA deliverable | Docker engine was down; lets dashboard run on real data |
| 2026-11-11 | Stack runs from tarballs under `~/.local/share/gdelt-pulse` (JDK 17, Hadoop 3.4.2, Kafka 4.3.2, Cassandra 5.0.9, PySpark 4.0.1), no Docker (`scripts/stack.sh`) | Docker is not installed on this machine and needs root; tarballs need neither. Supersedes the 2026-11-05 "Spark in a container" decision for now; `infra/docker-compose.yml` stays untested |
| 2026-11-11 | Working slice: 1 Jan to 30 Jun 2024, 182 daily files, 1.5 GB zipped, 23,395,578 rows (proposed final span is still OPEN, see `docs/explanation/proposal.md`) | Large enough for real weekly patterns and a 3-engine benchmark; small enough for a 7 GB laptop |
| 2026-11-11 | Raw zips are re-compressed to gzip in `data/staged` before HDFS | Hadoop and Spark cannot read .zip; gzip is read natively and one day fits in one block |
| 2026-11-11 | Tables store sums, not averages; shares and means are computed at read time | Sums can be added exactly to any coarser grain (week, month, world); averages cannot |
| 2026-11-11 | Gold tables keep only dates inside the span of the files (silver keeps everything) | Days before the first file appear only through the 7-day lag window and are partial; this caused the "India 100% protest" artifact in the pilot dashboard |
| 2026-11-11 | Unit of analysis in the interface is the week; a week is scored only with at least 1,000 events, and a place needs 12 such weeks | Daily and small-country shares are noise. At a 200-event cutoff the top "anomalies" were Grenada and Luxembourg; at 1,000 they are Kenya's finance-bill protests and the US campus protests |
| 2026-11-11 | "Unusual" = robust z-score against the place's own median week (MAD, with a binomial floor) | Compares each place with itself, so heavily covered countries do not dominate; no trained model needed |
| 2026-11-11 | Interface is a FastAPI + DuckDB read API with a hand-written page (`app/`); Streamlit dashboard kept but no longer the main interface | Reasons in `docs/explanation/interface-design.md` |
| 2026-11-11 | Spark shuffle scratch goes to disk under `$GP_HOME/spark-tmp`, not `/tmp` | `/tmp` is RAM-backed here; the first full run died with "Disk quota exceeded" |
| 2026-11-24 | Proposed final span: 2 years, 1 Jan 2024 to 31 Dec 2025 (the proposal's recommendation), pending your confirmation | 104 weeks per place is the minimum for M1/M2; fits the laptop. The GDELT host is blocked from the cloud build sandbox, so the download runs on your machine |
| 2026-11-24 | Outside context data from GitHub mirrors of World Bank and ISO tables, joined by FIPS code (not by name); indicators use the previous year's value | Code-based joins avoid name mismatches; previous-year values keep model features backward-looking |
| 2026-11-24 | Forecast evaluation is by week with a rolling origin and three baselines (last week, 4-week mean, own past median); a model "works" only if it beats all three | The own-median baseline turned out to be the strongest for protest; leaving it out would have flattered the model |
| 2026-11-24 | Attention atlas compares places only within their UN region and only above 1 million people | Per-capita rates for micro-states and cross-region comparisons are dominated by capitals and media markets |
| | Course rubric / required tech? | Partly answered: show several tools |
| | Deadline, team size, hardware? | OPEN |
| | Date span + geography for GDELT slice | OPEN (after pilot) |
| 2026-11-24 | Near-duplicate rule: same day, both actor codes, CAMEO event code, place name = one event (Hong et al. 2025, at day resolution). Reported alongside record counts; the interface still shows records | 13.2% of records collapse, but weekly shares correlate 0.99+ and the top anomalies do not change, so it is a quality measure, not a change to every figure |
| 2026-11-24 | Live and replayed streams write to separate Cassandra tables (`country_day_live`, `country_day_stream`) | Each streaming query owns its running totals; two writers on the same rows would overwrite each other |
| 2026-11-25 | Working slice is now 1 Jan 2024 to 31 Dec 2025: 713 daily files. The 18 days 14 Jun to 1 Jul 2025 do not exist at the source (GDELT outage) and are reported as a gap, not filled | Filling from GDELT 2.0 would mix two coding pipelines inside one series |
