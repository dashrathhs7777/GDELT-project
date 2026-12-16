# Build tasks

Done and run on real data (11 Nov 2026: 182 days, 23,395,578 rows; numbers in `docs/results/benchmarks.md`):

- [x] 1. Fix MapReduce mapper/reducer (single composite key, combiner-compatible)
- [x] 2. Fix report headings in docs/explanation/component-justification.md
- [x] 3. Local unit test of MapReduce logic
- [x] 4. Pilot download (3 days), then full slice: 1 Jan to 30 Jun 2024, 182 files, 1.5 GB zipped
- [x] 5. Verify schema.py column indices against real data
- [x] 5b. Local pandas aggregator (now file by file; matches Spark on all 40,419 place-day rows)
- [x] 6. Stack up without Docker: `scripts/stack.sh` (JDK 17, HDFS, Kafka, Cassandra from tarballs). Docker Compose file still untested
- [x] 7. Spark pipeline on HDFS: silver event table + 5 gold tables, benchmark recorded
- [x] 8. MapReduce (Hadoop Streaming) on HDFS, compared with Spark: 5,858 keys, 0 differ. Runs in LocalJobRunner mode, **no YARN**
- [x] 9. Hive external tables over Parquet + findings queries (`docs/results/findings.md`). Through Spark's Hive support and a Derby metastore, **not a HiveServer2 process**
- [x] 10. Cassandra load (pipelined) + read latency measured. The interface reads DuckDB/Parquet, **not Cassandra**
- [x] 11. Kafka replay (9 days, 1.17 M messages) + Spark Structured Streaming into Cassandra; complete days match batch exactly
- [x] 12a. Baselines vs one small ridge model, chronological split (method check only; 26 weeks is too little)
- [x] 13. Weekly deviation scores + new interface (`app/`, design notes in `docs/explanation/interface-design.md`)

Done 24 Nov 2026:

- [x] 15. MapReduce dedupe as a two-stage job: `scripts/run_mapreduce_dedupe.sh` (stage 1 keyed on GLOBALEVENTID, dedupe combiner; stage 2 the original count). Same counts as one-stage on a real day file, and on that file fed in twice. Not yet timed on Hadoop
- [x] 16. `docs/report/*.md` updated with the measured numbers (remaining TBDs are things not yet measured). The PDF guide is still the 3-day pilot version
- [x] 17. CI: `.github/workflows/tests.yml` (pytest on Python 3.10 and 3.12, plus the MapReduce scripts run through a pipe). Runs once the repo is pushed to GitHub
- [x] 19. Outside context data: World Bank population and GDP, FIPS/ISO crosswalk, land borders (`scripts/fetch_context.py`, `reference/context.py`)
- [x] 20. Attention atlas, first cut (proposal A5): coverage per million people against the region median (`docs/results/attention.md`, `/api/attention`, a "Coverage for its size" figure in the interface)
- [x] 21. Code review fixes: one source of Spark cleaning rules, stream drops repeated IDs, downloads verified, API input limits, installable package + ruff (`docs/project/log/2026-11-24.md`)
- [x] 22. Near-duplicates (research: Hong et al. 2025) in Spark, MapReduce (`NEAR=1`) and pandas: 13.2% of records (`docs/results/near_duplicates.md`)
- [x] 23. GDELT 2.0 live feed into Kafka (`scripts/gdelt_live.py`, `run_stream.py --live`); tested offline, not yet run live
- [x] 12b (part). M1 (LightGBM) with rolling-origin evaluation against three baselines and ridge (`scripts/train_m1.py`, `docs/results/m1_model.md`). Run on the 6-month slice only

Open:

- [ ] 12b. Rerun M1 on 2+ years, then M2 (`docs/explanation/proposal.md`). Blocked on data: download 2024-07-01 to 2025-12-31 (`python scripts/pilot_download.py --start 2024-01-01 --end 2025-12-31`), then rerun the pipeline, `build_analytics.py` and `train_m1.py`
- [ ] 14. Multi-node run (YARN or Docker Compose or cloud VMs) and a scaling experiment (input size x cores)
- [ ] 16b. Regenerate the PDF guide from the updated report
- [ ] 18. Decide final date span, rubric, deadline (see `docs/explanation/proposal.md` section 5)
