# Build tasks

Done and run on real data (11 Nov 2026: 182 days, 23,395,578 rows; numbers in `reports/benchmarks.md`):

- [x] 1. Fix MapReduce mapper/reducer (single composite key, combiner-compatible)
- [x] 2. Fix report headings in docs/REPORT_component_justification.md
- [x] 3. Local unit test of MapReduce logic
- [x] 4. Pilot download (3 days), then full slice: 1 Jan to 30 Jun 2024, 182 files, 1.5 GB zipped
- [x] 5. Verify schema.py column indices against real data
- [x] 5b. Local pandas aggregator (now file by file; matches Spark on all 40,419 place-day rows)
- [x] 6. Stack up without Docker: `scripts/stack.sh` (JDK 17, HDFS, Kafka, Cassandra from tarballs). Docker Compose file still untested
- [x] 7. Spark pipeline on HDFS: silver event table + 5 gold tables, benchmark recorded
- [x] 8. MapReduce (Hadoop Streaming) on HDFS, compared with Spark: 5,858 keys, 0 differ. Runs in LocalJobRunner mode, **no YARN**
- [x] 9. Hive external tables over Parquet + findings queries (`reports/findings.md`). Through Spark's Hive support and a Derby metastore, **not a HiveServer2 process**
- [x] 10. Cassandra load (pipelined) + read latency measured. The interface reads DuckDB/Parquet, **not Cassandra**
- [x] 11. Kafka replay (9 days, 1.17 M messages) + Spark Structured Streaming into Cassandra; complete days match batch exactly
- [x] 12a. Baselines vs one small ridge model, chronological split (method check only; 26 weeks is too little)
- [x] 13. Weekly deviation scores + new interface (`app/`, design notes in `docs/DESIGN.md`)

Open:

- [ ] 12b. A real model on 2+ years of data (proposals M1, M2 in `docs/PROPOSAL.md`; nothing trained yet)
- [ ] 14. Multi-node run (YARN or Docker Compose or cloud VMs) and a scaling experiment (input size x cores)
- [ ] 15. MapReduce dedupe as a two-stage job (this slice has zero duplicate IDs, so it has not mattered yet)
- [ ] 16. Update `docs/report/*.md` and the PDF guide: both still describe the 3-day pilot and say TBD where numbers now exist
- [ ] 17. `git init` + CI
- [ ] 18. Decide final date span, rubric, deadline (see `docs/PROPOSAL.md` section 5)
