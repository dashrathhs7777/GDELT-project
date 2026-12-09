# Architecture Decision Records

Why the system is built the way it is. Each record: context, options considered, decision,
consequences. Format: MADR (see `template.md`). Older one-line entries:
`../project/decision-log.md`.

| ADR | Decision | Status | Date |
| --- | --- | --- | --- |
| [0001](0001-record-architecture-decisions.md) | Record architecture decisions as ADRs | Accepted | 2026-12-09 |
| [0002](0002-gdelt-1-two-year-slice.md) | GDELT 1.0 daily files, 2024 to 2025 | Accepted | 2026-11-25 |
| [0003](0003-tarball-stack-without-docker.md) | Hadoop stack from tarballs, no Docker | Accepted | 2026-11-11 |
| [0004](0004-stage-zip-as-gzip.md) | Stage zips as gzip before HDFS | Accepted | 2026-11-11 |
| [0005](0005-medallion-layers-sums-not-averages.md) | Medallion layers; gold stores sums | Accepted | 2026-11-11 |
| [0006](0006-shared-cleaning-rules-and-engine-checks.md) | One rule set, verified across engines | Accepted | 2026-11-11 |
| [0007](0007-lambda-architecture-kafka-streaming.md) | Lambda: Kafka + Structured Streaming | Accepted | 2026-11-24 |
| [0008](0008-cassandra-partition-by-country.md) | Cassandra, partition by country | Accepted | 2026-11-24 |
| [0009](0009-fastapi-duckdb-interface.md) | FastAPI + DuckDB interface | Accepted | 2026-11-11 |
| [0010](0010-unusual-means-robust-z-against-own-past.md) | "Unusual" = robust z vs own past | Accepted | 2026-11-11 |
| [0011](0011-rolling-origin-evaluation-and-baselines.md) | Rolling origin, three baselines, forward test | Accepted | 2026-12-09 |
| [0012](0012-measure-near-duplicates-not-remove.md) | Measure near-duplicates, keep records | Accepted | 2026-11-24 |
| [0013](0013-train-with-spark-mllib-on-hdfs.md) | Train with Spark MLlib on HDFS too | Accepted | 2026-12-09 |
| [0014](0014-keep-2026-as-forward-test.md) | Keep 2026 as forward test only | **Proposed** | 2026-12-09 |
| [0015](0015-documentation-structure.md) | One docs folder: Diátaxis + ADR + Mermaid | Accepted | 2026-12-09 |

## Adding one

1. Copy `template.md` to the next number, e.g. `0016-short-title.md`.
2. Fill it in; keep it to one page; include the options you rejected.
3. Add a row above. Never rewrite an accepted ADR: supersede it with a new one.
