# Part 1: Introduction, Requirements and End-to-End Data Flow

## 1. Introduction and the Big Data Problem

### 1.1 Motivation and project question

News media provide a continuous, machine-readable record of how societies behave: where people protest, where armed conflict is reported, and where governments and groups cooperate. The Global Database of Events, Language and Tone (GDELT) converts worldwide news coverage into structured event records (Leetaru & Schrodt, 2013). This project, titled *Civilization Pulse / Global Event Analytics*, analyses a real slice of the GDELT 1.0 daily event archive in order to answer one question: **how do reported protest, conflict and cooperation change across countries and months?**

Each GDELT 1.0 record is a line in a tab-separated file of roughly 58 columns. A record identifies two actors, a CAMEO-coded action (including a root category and a Goldstein conflict-cooperation score), the geographic location of the action, the number of mentions, sources and articles, and an average tone. The project reduces this stream to three analytical event groups (protest, conflict, cooperation), aggregates them by country and month, normalizes them by overall event volume, and compares a time-based holdout model with a persistence baseline. A Streamlit dashboard presents the results as a secondary layer. The data are *reported* events, not ground truth: coverage, translation and automated coding errors limit interpretation, and this limitation is a design input rather than a footnote.

### 1.2 The four Vs applied to GDELT

The classical characterization of big data uses volume, velocity, variety and veracity. Each applies to this project in a specific way.

| Dimension | Manifestation in GDELT 1.0 | Consequence for design |
| --- | --- | --- |
| Volume | The archive accumulates one file per day, each containing every event extracted that day. The total across years is large; the actual row count and size of the chosen slice are measured for the working slice at 182 daily files, 1.5 GB zipped (9.2 GB as text) and 23,395,578 rows for 1 January to 30 June 2024 (`docs/results/benchmarks.md`). | Storage and processing must scale horizontally; HDFS and distributed engines are used instead of a single file system. |
| Velocity | New files appear daily in version 1 (and every 15 minutes in version 2, which this project does not use). A news-driven source is naturally a stream. | A replay of days as a stream (Kafka and Spark Structured Streaming) demonstrates incremental ingestion alongside batch processing. |
| Variety | Tab-separated text with about 58 columns, mixed types, coded categorical fields (CAMEO, country codes), free-form fields, and many empty values. | An explicit schema, documented column selection and a columnar storage format are needed. |
| Veracity | Events are machine-extracted from news; duplicates, geocoding errors and strong dependence on media attention are known. A rise in counts can reflect more reporting, not more events. | Deduplication, quality counts and normalization by total event volume are mandatory requirements. |

### 1.3 Why a single machine and pandas are insufficient

A single-machine pandas workflow is adequate for a pilot of a few days and is in fact used for the baseline module. It becomes unsuitable as the slice grows, for four reasons.

1. **Memory.** Pandas materializes a table in memory, typically with an overhead that is a multiple of the on-disk size of the text. A multi-year event-level slice is expected to exceed the memory of a student laptop; on the 7 GB development laptop the half-year event table (22.4 million kept rows, with source URLs) already does not fit, which is why the pandas oracle works file by file and cannot deduplicate across files (`docs/results/benchmarks.md`).
2. **Single-threaded execution and I/O.** Parsing hundreds or thousands of small daily files serially wastes available cores and disk bandwidth. Distributed engines read file blocks in parallel and process partitions concurrently.
3. **No fault tolerance or data locality.** A failure in a long single-process job loses all progress. HDFS replicates blocks, and MapReduce (Dean & Ghemawat, 2004) and Spark (Zaharia et al., 2012) re-execute failed tasks from stored or lineage-recoverable data.
4. **Reproducibility of scaling claims.** The course requires evidence of how processing behaves as input grows. This evidence can only be produced by a system whose parallelism and partitioning can be varied and measured.

### 1.4 Scale estimates

The following figures are planning **estimates**, not measurements, and will be replaced by observed values in the evaluation part of the report.

| Quantity | Estimate or status |
| --- | --- |
| Rows per daily file | Order of 10^5 (estimate; to be measured) |
| Raw size per daily file | Order of tens of megabytes uncompressed (estimate; to be measured) |
| Date span of final slice | Working slice: 1 January to 30 June 2024 (182 files). Proposed final span: 1 January 2024 to 31 December 2025 (`docs/explanation/proposal.md`), fetched with `scripts/pilot_download.py --start 2024-01-01 --end 2025-12-31` |
| Total rows, compressed and processed size | Working slice: 23,395,578 raw rows, 22,399,030 kept after cleaning; 1.5 GB zipped, 9.2 GB as text; gold tables a few MB of Parquet |
| Cluster | Single host running containers; a pseudo-distributed deployment, not a production cluster |

An honest limitation follows from the last row. Because the deployment is containerized on one host, wall-clock speed-ups will be modest and are not a proof of cluster-scale performance. The project therefore reports measured runtimes, partition counts and output sizes, and discusses extrapolation as reasoning rather than as a result.

## 2. Requirements

Requirements are derived from the project brief (`docs/project/history/BRAINSTORM.md`), the success criteria stated there, and the tool decisions recorded in `docs/project/decision-log.md`. Identifiers are used for traceability in Section 5.

### 2.1 Functional requirements

| ID | Requirement | Primary component(s) |
| --- | --- | --- |
| FR1 | Download a defined slice of the raw GDELT 1.0 daily files, preserving source dates and provenance (file name, size, row count, download time). | `ingest/download.py`, HDFS |
| FR2 | Store the raw files unmodified in a distributed file system. | HDFS |
| FR3 | Parse the tab-separated records against a documented schema and retain only the documented columns. | `pipeline/schema.py`, Spark, MapReduce mapper |
| FR4 | Clean the data: remove duplicate events by `GLOBALEVENTID`, parse dates, discard records lacking date or country, and record the raw and retained row counts. | Spark (`clean_aggregate.py`) |
| FR5 | Classify events into three groups (protest, conflict, cooperation, with a residual "other") from the CAMEO root code. | Spark, MapReduce mapper |
| FR6 | Aggregate by country and month: counts per group, total events, mean Goldstein score and mean tone. | Spark, MapReduce, Hive |
| FR7 | Normalize group counts by total event volume (group shares) so that changes in media coverage are not read as changes in behaviour. | Spark, Hive |
| FR8 | Provide a MapReduce (Hadoop Streaming) implementation and a Spark implementation of the same aggregation on the same data, and compare their runtimes and outputs. | MapReduce, Spark |
| FR9 | Persist cleaned events and aggregates in a columnar format on HDFS and expose them for ad hoc SQL analysis. | Parquet, Hive |
| FR10 | Replay days of data as a message stream and consume it incrementally, producing running country-month aggregates. | Kafka, Spark Structured Streaming |
| FR11 | Serve country-month aggregates for low-latency retrieval of all months for one country. | Cassandra |
| FR12 | Train a model for next-month event levels using a time-based split, and compare it with a persistence baseline. | `models/baseline.py`, Spark or pandas |
| FR13 | Present historical trends, a country selector and the model comparison, distinguishing observations from model output. | Streamlit |

### 2.2 Non-functional requirements

| ID | Requirement | Interpretation and verification |
| --- | --- | --- |
| NFR1 | Scalability | Parallelism and partition counts can be varied; runtime versus input size is measured on growing slices. |
| NFR2 | Fault tolerance | Raw data are replicated in HDFS (replication factor is a configuration choice, stated in the infrastructure part); failed tasks are re-executed by the engines. In a one-DataNode deployment the replication benefit is limited, which is reported honestly. |
| NFR3 | Reproducibility | One documented set of commands recreates the environment (containers with pinned image tags) and the outputs; the compose file is currently marked untested and is validated before results are reported. |
| NFR4 | Data quality and veracity | Quality counts (raw rows, duplicates removed, rows lacking country or date) are logged and reported; normalization is applied before findings are stated. |
| NFR5 | Query efficiency | Columnar storage with column pruning; partitioning aligned with the dominant access pattern (Section 5.4). |
| NFR6 | Temporal validity | No future information in features; evaluation by chronological split only (FR12). |
| NFR7 | Honest scope | Results are labelled as *reported* events; model output is labelled exploratory, not causal. |
| NFR8 | Portability | Services run in containers because the local Java version (23) is incompatible with Spark 3.5, which requires Java 8, 11 or 17. |
| NFR9 | Cost | Only open-source software and freely available data; no paid services. |

### 2.3 Scope boundaries

The initial brainstorm excluded live ingestion and Kafka from a minimum version. The later decision log (2026-11-05) reinstated Kafka because the course syllabus lists a set of tools and the examiners are expected to look for several of them. Streaming is therefore present, but it is a demonstration of incremental ingestion over replayed historical days, not a claim of real-time monitoring. Climate and World Bank joins, policy claims and 3D visualization remain outside the core scope.

## 3. End-to-End Data Flow and Design Rationale

### 3.1 Architecture

```mermaid
flowchart LR
    SRC[GDELT 1.0 daily files<br/>TSV, ~58 columns] --> DL[Download and provenance log]
    DL --> HRAW[(HDFS raw zone)]
    HRAW --> MR[Hadoop Streaming<br/>MapReduce job]
    HRAW --> SP[Spark batch job<br/>clean, classify, aggregate]
    MR --> CMP{Runtime and output<br/>comparison}
    SP --> CMP
    SP --> PQ[(Parquet on HDFS<br/>events + country_month)]
    PQ --> HV[Hive SQL<br/>external tables]
    PQ --> ML[Baseline vs model<br/>time-based holdout]
    HRAW -. replay days .-> KF[[Kafka topic]]
    KF --> SS[Spark Structured<br/>Streaming]
    SS --> CA[(Cassandra<br/>PK country, month)]
    PQ --> CA
    CA --> ST[Streamlit dashboard]
    HV --> ST
    ML --> ST
```

### 3.2 Lambda-style reasoning

The design follows the reasoning of the lambda architecture (Marz & Warren, 2015 [verify edition details]) without claiming a full production implementation. A **batch layer** (HDFS, MapReduce and Spark) recomputes accurate aggregates from the immutable raw data. A **speed layer** (Kafka and Spark Structured Streaming) maintains incremental aggregates for newly arriving days. A **serving layer** (Cassandra, with Hive for analytical queries) exposes both to the dashboard. The key principle retained is that raw data are immutable and every derived table can be regenerated from them, so errors in cleaning logic are corrected by recomputation rather than by patching results. Because both layers must produce the same country-month definitions, the classification rules live in one schema module (`pipeline/schema.py`) and the MapReduce mapper mirrors them; an agreement check between the two outputs is part of FR8. The known cost of the lambda pattern, maintaining two code paths, is acknowledged and is the very reason the equivalence check is required.

### 3.3 Data lifecycle

| Stage | Location | Content | Mutability |
| --- | --- | --- | --- |
| Raw | `data/raw`, then HDFS raw zone | Unmodified downloaded files | Immutable |
| Interim | `data/interim/events`, Parquet | Deduplicated, typed, classified event rows | Regenerated by the Spark job |
| Processed | `data/processed/country_month`, Parquet | Country-month counts, shares, mean Goldstein and tone | Regenerated |
| Serving | Cassandra `gdelt.country_month` | Same aggregates, keyed for retrieval | Upserted; idempotent by primary key |
| Presentation | Streamlit | Charts, findings, model comparison | Read-only |

Cassandra writes are upserts keyed by `(country, month)`, so reloading the same batch is idempotent. This property matters when a streaming update and a batch recomputation both write the same key: the batch result is treated as authoritative for closed months and the stream result for the current, incomplete month (policy to be confirmed during implementation).

### 3.4 Design rationale for key choices

**Parquet instead of text.** The raw format is row-oriented text in which every query pays to parse all 58 columns. The analysis touches roughly ten of them. Parquet stores data column by column, applies per-column compression and encodings, and lets engines read only the required columns and skip row groups using statistics; the ideas descend from the nested columnar storage described for Dremel (Melnik et al., 2010 [verify]). Parquet is also supported natively by Spark and Hive, so the same files serve both. The expected size reduction is an **estimate to be measured** and will be reported from the actual raw and Parquet sizes.

**Partitioning.** Two different partitioning decisions exist. In HDFS and Hive, the event-level Parquet is a candidate for partitioning by month, which matches time-range filters and the monthly aggregation grain; over-partitioning (for example by day over a short span) would create many small files and burden the NameNode, so the choice is finalized after measuring file sizes. In Spark, shuffle partitions are set explicitly (currently 64) and varied during the scalability experiment. In Cassandra, the primary key `((country), month)` uses country as the partition key and month as the clustering column. The dashboard's dominant query is "all months for one country", which is then a single-partition, time-ordered read. The trade-off is that a cross-country query for one month is not efficient in this table; those queries are answered through Hive instead.

**Two engines on the same data.** MapReduce writes intermediate results to disk between stages, whereas Spark keeps working sets in memory and expresses multi-step logic in one job (Dean & Ghemawat, 2004; Zaharia et al., 2012). For a single group-by-and-count, the difference may be small, so the comparison is reported as measured, and no speed-up ratio is assumed in advance.

**Cassandra as the serving store.** Its query-first data modelling and partition-level reads suit a fixed dashboard access pattern; it is not used for analytics.

### 3.5 Excluded components

| Tool | Reason for exclusion |
| --- | --- |
| HBase | Provides random, row-level reads and writes on HDFS. That role is already filled by Cassandra for serving, and the access pattern here (per-country time series) does not need a second wide-column store. |
| Pig | A dataflow scripting language over MapReduce. Spark and Hive already cover transformation and SQL; adding Pig would duplicate function without a new analytical capability. |
| Sqoop | Transfers data between Hadoop and relational databases. No relational source or sink exists in this project, because input is files and output is Cassandra. |

The decision log notes that these may be reconsidered if the examiner requires them. This is a scoping decision made for focus and cost, not a statement that the tools are inferior.

### 3.6 Requirements traceability

| Requirement | HDFS | MapReduce | Spark | Parquet | Hive | Kafka | Spark Streaming | Cassandra | Streamlit |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| FR1, FR2 | X | | | | | | | | |
| FR3, FR4, FR5 | | X | X | | | | | | |
| FR6, FR7 | | X | X | X | X | | | | |
| FR8 | | X | X | | | | | | |
| FR9 | X | | | X | X | | | | |
| FR10 | | | | | | X | X | | |
| FR11 | | | | | | | | X | |
| FR12 | | | X | X | | | | | |
| FR13 | | | | | X | | | X | X |
| NFR1, NFR2 | X | X | X | | | X | | X | |
| NFR3, NFR8 | X | X | X | | X | X | X | X | |
| NFR4, NFR6, NFR7 | | | X | | | | | | X |
| NFR5 | | | X | X | X | | | X | |

### 3.7 References

- Dean, J., & Ghemawat, S. (2004). MapReduce: Simplified data processing on large clusters. *OSDI '04*.
- Leetaru, K., & Schrodt, P. A. (2013). GDELT: Global Data on Events, Location and Tone, 1979-2012. *ISA Annual Convention*.
- Marz, N., & Warren, J. (2015). *Big Data: Principles and Best Practices of Scalable Real-Time Data Systems*. Manning. [verify details]
- Melnik, S., et al. (2010). Dremel: Interactive analysis of web-scale datasets. *PVLDB*, 3(1). [verify]
- Zaharia, M., et al. (2012). Resilient distributed datasets: A fault-tolerant abstraction for in-memory cluster computing. *NSDI '12*.
