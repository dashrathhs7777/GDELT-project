# Civilization Pulse: Justification of Big Data Components

*Academic component report for the Big Data Analytics subject project (GDELT Global Event Analytics). Merged from five parts in docs/report/. Citations marked [verify] and all TBD figures must be checked or measured before submission.*

**Contents:** Part 1 Introduction, requirements, data flow | Part 2 HDFS and MapReduce | Part 3 Spark and Hive | Part 4 Kafka, Cassandra, Streamlit | Part 5 Data quality, evaluation, limitations, references

---
# Part 1: Introduction, Requirements and End-to-End Data Flow

## 1. Introduction and the Big Data Problem

### 1.1 Motivation and project question

News media provide a continuous, machine-readable record of how societies behave: where people protest, where armed conflict is reported, and where governments and groups cooperate. The Global Database of Events, Language and Tone (GDELT) converts worldwide news coverage into structured event records (Leetaru & Schrodt, 2013). This project, titled *Civilization Pulse / Global Event Analytics*, analyses a real slice of the GDELT 1.0 daily event archive in order to answer one question: **how do reported protest, conflict and cooperation change across countries and months?**

Each GDELT 1.0 record is a line in a tab-separated file of roughly 58 columns. A record identifies two actors, a CAMEO-coded action (including a root category and a Goldstein conflict-cooperation score), the geographic location of the action, the number of mentions, sources and articles, and an average tone. The project reduces this stream to three analytical event groups (protest, conflict, cooperation), aggregates them by country and month, normalizes them by overall event volume, and compares a time-based holdout model with a persistence baseline. A Streamlit dashboard presents the results as a secondary layer. The data are *reported* events, not ground truth: coverage, translation and automated coding errors limit interpretation, and this limitation is a design input rather than a footnote.

### 1.2 The four Vs applied to GDELT

The classical characterization of big data uses volume, velocity, variety and veracity. Each applies to this project in a specific way.

| Dimension | Manifestation in GDELT 1.0 | Consequence for design |
| --- | --- | --- |
| Volume | The archive accumulates one file per day, each containing every event extracted that day. The total across years is large; the actual row count and size of the chosen slice are **TBD (to be measured in the pilot)**. | Storage and processing must scale horizontally; HDFS and distributed engines are used instead of a single file system. |
| Velocity | New files appear daily in version 1 (and every 15 minutes in version 2, which this project does not use). A news-driven source is naturally a stream. | A replay of days as a stream (Kafka and Spark Structured Streaming) demonstrates incremental ingestion alongside batch processing. |
| Variety | Tab-separated text with about 58 columns, mixed types, coded categorical fields (CAMEO, country codes), free-form fields, and many empty values. | An explicit schema, documented column selection and a columnar storage format are needed. |
| Veracity | Events are machine-extracted from news; duplicates, geocoding errors and strong dependence on media attention are known. A rise in counts can reflect more reporting, not more events. | Deduplication, quality counts and normalization by total event volume are mandatory requirements. |

### 1.3 Why a single machine and pandas are insufficient

A single-machine pandas workflow is adequate for a pilot of a few days and is in fact used for the baseline module. It becomes unsuitable as the slice grows, for four reasons.

1. **Memory.** Pandas materializes a table in memory, typically with an overhead that is a multiple of the on-disk size of the text. A multi-year event-level slice is expected to exceed the memory of a student laptop; the precise threshold is **TBD** and will be reported from measurement.
2. **Single-threaded execution and I/O.** Parsing hundreds or thousands of small daily files serially wastes available cores and disk bandwidth. Distributed engines read file blocks in parallel and process partitions concurrently.
3. **No fault tolerance or data locality.** A failure in a long single-process job loses all progress. HDFS replicates blocks, and MapReduce (Dean & Ghemawat, 2004) and Spark (Zaharia et al., 2012) re-execute failed tasks from stored or lineage-recoverable data.
4. **Reproducibility of scaling claims.** The course requires evidence of how processing behaves as input grows. This evidence can only be produced by a system whose parallelism and partitioning can be varied and measured.

### 1.4 Scale estimates

The following figures are planning **estimates**, not measurements, and will be replaced by observed values in the evaluation part of the report.

| Quantity | Estimate or status |
| --- | --- |
| Rows per daily file | Order of 10^5 (estimate; to be measured) |
| Raw size per daily file | Order of tens of megabytes uncompressed (estimate; to be measured) |
| Date span of final slice | OPEN; decided after the pilot (see `docs/project/decision-log.md`) |
| Total rows, compressed and processed size | TBD (measured and reported, never asserted in advance) |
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


---

# Part 2: Distributed Storage and Batch Processing: HDFS and Hadoop MapReduce

## 2.1 Hadoop Distributed File System (HDFS)

### 2.1.1 What it is

The Hadoop Distributed File System (HDFS) is a distributed, block-oriented file system designed to store very large files on clusters of commodity machines and to stream them to batch computations (Shvachko et al., 2010). It follows the design principles of the Google File System (Ghemawat et al., 2003): files are write-once-read-many, hardware failure is treated as the normal case rather than the exception, and the system favours high sequential throughput over low-latency random access. In this project HDFS is the landing zone for the raw GDELT 1.0 daily event files (tab-separated, approximately 58 columns per record) and the common input from which both the Hadoop MapReduce job and the Spark job read.

### 2.1.2 Internal architecture

HDFS uses a master/worker architecture with two kinds of node.

- **NameNode.** A single metadata server that holds the file-system namespace (directory tree, file-to-block mapping, permissions) in memory, persisted through an image file (`fsimage`) and an edit log. It does not store file contents. DataNodes send it periodic heartbeats and block reports; from these it learns which blocks live where and detects lost replicas.
- **DataNode.** Stores block replicas on local disks and serves read and write requests directly to clients. Each block replica is stored with checksums that are verified on read.
- **Blocks.** Files are split into fixed-size blocks (128 MB by default in Hadoop 3.x). A file smaller than one block occupies only its actual length on disk, but still costs one metadata object on the NameNode.
- **Replication.** Each block is copied to *r* DataNodes (default *r* = 3). Replica placement is rack-aware: the default policy places the first replica on the writer's node, the second on a node in a different rack, and the third on a different node of that second rack, trading write bandwidth against rack-level fault tolerance (Shvachko et al., 2010).

**Write path.** The client asks the NameNode to create the file; the NameNode allocates a block and returns a pipeline of target DataNodes. The client streams packets to the first DataNode, which forwards them to the second, and so on; acknowledgements flow back along the pipeline. **Read path.** The client requests block locations from the NameNode, which returns replicas ordered by network distance, and then reads each block directly from the nearest DataNode. The NameNode is therefore off the data path, which is what allows it to coordinate a large cluster.

### 2.1.3 Core theory

Three ideas explain HDFS behaviour. First, *large blocks amortize seek cost*: with a disk seek of several milliseconds and a transfer rate of order 100 MB/s, a 128 MB block makes seek time a negligible fraction of read time. Second, *replication converts independent failures into availability*: if each replica fails independently with probability *p* in some interval, a block is lost only if all *r* replicas fail, giving a loss probability on the order of *p^r* (an idealisation that ignores correlated failures such as rack power loss, which rack awareness is intended to mitigate). Third, *data locality*: because block locations are exposed to the scheduler, computation can be moved to the node holding the data rather than moving data across the network, which is the principle that makes the MapReduce model efficient on this storage layer.

The **small-files problem** follows from the in-memory metadata design. Each file, directory, and block is an object in NameNode heap memory (commonly cited as roughly 150 bytes per object [verify]); millions of tiny files exhaust NameNode memory and also create one map task per file, whose start-up overhead dominates. This is directly relevant to GDELT 1.0, which is published as one file per day: a multi-year slice yields thousands of modest files rather than a few large ones. The mitigation planned for this project is to keep the raw files as downloaded (for provenance) while the derived Parquet output is written as a small number of larger files; whether the raw per-day files need consolidation (for example into monthly concatenations) is to be decided after measuring the actual file count and sizes (TBD).

### 2.1.4 Why HDFS is needed in this project

The course brief for this project requires a real, substantial dataset processed with big-data technology, and the architecture specifies HDFS as the shared storage layer beneath Hadoop MapReduce, Spark, and Hive. HDFS provides: (i) a single canonical copy of the raw archive that two engines read independently, which is a precondition for a fair runtime comparison; (ii) block-level splitting, so that one large input is divided into input splits processed in parallel; (iii) a storage layer that Hive tables over Parquet can sit on top of; and (iv) a faithful, if miniature, reproduction of the storage model used in production Hadoop deployments, which is the subject matter of the course.

### 2.1.5 Concrete job in this project

HDFS holds three kinds of data: the raw GDELT 1.0 daily files (input to both jobs), the MapReduce output directory (country-month-group counts), and the Spark-produced Parquet datasets that Hive exposes as external tables. The deployment in `infra/docker-compose.yml` runs the `apache/hadoop:3.3.6` image as one `namenode` service (web UI on port 9870, RPC on 8020) and one `datanode` service.

### 2.1.6 Alternatives considered and rejected

- **Local disk (or a Docker volume).** Simplest and fastest on one machine, and for a dataset of a few gigabytes it would function. It was rejected because it removes the block, split, and locality concepts the project is meant to exercise, it cannot be addressed uniformly by Hive, Spark, and Hadoop through an `hdfs://` URI, and it would not scale conceptually to the "what happens as the slice grows" demonstration required by the project brief.
- **Object storage such as Amazon S3.** The dominant production choice for cloud data lakes, with effectively unbounded capacity and high durability. It was rejected here because it requires a cloud account and incurs cost, offers no data locality (compute is separated from storage), and has different consistency and rename semantics that complicate MapReduce output commit. It remains the natural migration target and is noted as future work.
- **Other distributed file systems (Ceph, GlusterFS).** Not rejected on technical grounds so much as on relevance: they are outside the Hadoop ecosystem that Hive and MapReduce integrate with natively.

### 2.1.7 Limitations and trade-offs

**Replication is 1 in this deployment.** The compose file starts a single DataNode, so HDFS can hold only one replica per block; the effective replication factor is 1 regardless of the default of 3 (the setting should be made explicit in `hadoop.env` via `dfs.replication`, which has not been verified [verify]). The durability consequence is direct: loss or corruption of the DataNode volume loses the HDFS copy of the data, and the block-level fault tolerance described in 2.1.3 is *not demonstrated* by this deployment. The raw GDELT files remain re-downloadable from the source, and processed outputs are reproducible by re-running the pipeline, so the project risk is time rather than data loss; this must nevertheless be stated as a limitation rather than implied as a property of the system. For the same reason, rack awareness is inapplicable: with one node there is a single default rack, and replica placement policy has no observable effect. Further limitations are that the NameNode is a single point of failure (no HA configuration is used), that HDFS is poorly suited to many small files and to in-place updates, and that the compose file is explicitly marked untested, so image tags and the NameNode format step remain to be verified.

Data locality is likewise degenerate: Spark workers and the DataNode are separate containers on the same host, so reads cross a container network rather than the loopback disk path, and the locality benefit cannot be claimed as measured.

### 2.1.8 How success is measured

- Ingest integrity: the number of files, total bytes, and record count (`hdfs dfs -count`, `-du`, and a line count) match the downloaded source, with the real figures reported in the data-provenance section (values TBD until the slice is fixed).
- Health: `hdfs fsck` reports the filesystem as healthy and shows the expected block count; the NameNode UI shows one live DataNode.
- Block layout: the number of blocks per file is recorded, because it determines the number of map tasks and Spark partitions.
- Accessibility: both the MapReduce and Spark jobs, and Hive, read the same HDFS paths without copying.

---

## 2.2 Hadoop MapReduce and YARN

### 2.2.1 What it is

MapReduce is a programming model and execution framework for processing large datasets in parallel across a cluster (Dean and Ghemawat, 2004). The programmer supplies a *map* function that transforms input records into intermediate key-value pairs and a *reduce* function that aggregates all values sharing a key; the framework handles partitioning, scheduling, data movement, and failure recovery. In Hadoop 2 and later, resource management is separated from the programming model by **YARN** (Yet Another Resource Negotiator), in which a cluster-wide ResourceManager allocates containers on per-node NodeManagers, and a per-application ApplicationMaster negotiates resources and supervises that application's tasks.

### 2.2.2 Internal architecture and execution phases

A job proceeds through the following phases.

1. **Input splitting.** Input files are divided into splits, by default aligned with HDFS blocks, and one map task is scheduled per split, preferably on a node holding the block.
2. **Map.** Each map task reads its split record by record and emits intermediate key-value pairs.
3. **Combine (optional).** A combiner is a local reducer run on map output before it is written, reducing the volume shipped across the network. It must be associative and commutative, and the framework may run it zero, one, or several times.
4. **Partition.** Each intermediate key is assigned to one of *R* reducers; the default partitioner is a hash of the key modulo *R*, guaranteeing that all values for a key reach the same reducer.
5. **Shuffle and sort.** Reducers fetch their partitions from every mapper over the network, and the framework merges and sorts them by key.
6. **Reduce.** The reducer receives each key with its grouped values and writes final output to HDFS.

Intermediate map output is spilled to the *local disk* of the mapper, not to HDFS and not held in memory across stages. Map-side sorted spill files are merged, and reducers read them over HTTP.

### 2.2.3 Core theory

The model's power comes from restricting computation to a form that is automatically parallelizable: map tasks are independent, and reduce tasks are independent per key. For a count-aggregation of *N* input records into *K* distinct keys, total work is O(*N*) in the map phase plus the sort and merge cost of the shuffle, while a combiner can reduce shuffled records from O(*N*) to at most O(*M*·*K*) for *M* map tasks. **Fault tolerance** rests on determinism and on persisted intermediate data: a failed or straggling task is simply re-executed on another node, because map output is a pure function of the input split and reducer input can be re-fetched; speculative execution launches duplicate attempts for slow tasks (Dean and Ghemawat, 2004). The cost of this robustness is **disk-based intermediate data**: every job writes sorted spill files to disk and, for chained jobs, re-reads input from HDFS, which makes MapReduce slow for iterative or multi-stage algorithms relative to in-memory engines. This is the central trade-off examined in the project's MapReduce-versus-Spark comparison.

**Hadoop Streaming** exposes this model to any executable that reads standard input and writes standard output. Records reach the mapper as lines; the mapper emits tab-separated lines; by default, the text before the first tab is the key and the remainder the value. Streaming permits a Python implementation at the cost of process start-up, text serialization, and no access to the Java combiner or partitioner APIs beyond configuration options (for example `-combiner` and the `stream.num.map.output.key.fields` property).

### 2.2.4 Why MapReduce is needed in this project

The project's central measurement requirement is to process the same real event data with two engines and compare runtimes. Hadoop MapReduce is the first-generation baseline; Spark is the second. Without the MapReduce job, the claim that in-memory processing changes performance would have no reference point in this codebase, and the course's coverage of the Hadoop ecosystem would be incomplete. The aggregation task (counting events per country, month, and event group) is also a natural fit for the model: it is a keyed count with a small output relative to input.

### 2.2.5 The concrete job

The job is implemented as a Hadoop Streaming pair in `src/gdelt_pulse/mapreduce/`.

**Mapper (`mapper.py`).** For each tab-separated line it splits fields, discards rows with fewer than 52 fields or an empty date (`f[1]`, SQLDATE) or empty country (`f[51]`, ActionGeo_CountryCode), derives the month as the first six characters of SQLDATE, and classifies `EventRootCode` (`f[28]`) into four groups: *protest* (root code 14), *conflict* (15 to 20), *cooperation* (03 to 08), and *other*. It emits `country|month<TAB>group<TAB>1`. The source docstring itself flags that the column indices must still be verified against the codebook.

**Reducer (`reducer.py`).** It reads sorted input, accumulates the integer count while the `(key, group)` pair is unchanged, and prints `key<TAB>group<TAB>total` when the pair changes.

| MapReduce phase | Realisation in this job | Status |
| --- | --- | --- |
| Input split | One split per HDFS block of the raw daily files; small per-day files may each yield a split | Depends on final file layout (TBD) |
| Map | `mapper.py`: parse, filter, month derivation, group classification, emit count of 1 | Implemented; indices unverified |
| Combine | Local summation of identical `(country|month, group)` records before the shuffle | **Not configured** |
| Partition | Default hash partitioner on the first field (`country|month`) | Default; not customised |
| Shuffle and sort | Framework sorts by key (first field) and routes by hash | Framework-provided |
| Reduce | `reducer.py`: sum counts per `(key, group)` | Implemented; see correctness note |
| Output | Text lines `country|month, group, count` in an HDFS directory | Planned path TBD |

### 2.2.6 Current gaps, stated plainly

1. **No GLOBALEVENTID de-duplication.** The Spark pipeline de-duplicates on the GDELT event identifier (per the project plan), whereas the mapper counts every row. If the slice contains repeated event identifiers, the two jobs compute different totals. **Runtimes are therefore not comparable, and their outputs should not be treated as equivalent, until the two implementations share the same semantics** (same filters, same de-duplication, same grouping, including the treatment of the "other" group). The fix requires either a de-duplication pass (a prior MapReduce job keyed on event identifier, or emitting the identifier as key and counting each unique one once) or a decision to remove de-duplication from Spark for the comparison. Whether the chosen slice contains duplicates at all has not yet been measured (TBD).
2. **No combiner.** Every event produces one shuffled record. Because the reducer's output format equals its input format, it is a combiner candidate only if the sort key covers both key and group, since a combiner (like the reducer) assumes grouped input. This is related to the next point.
3. **Probable reducer-grouping defect.** In Streaming the default sort key is the first field only, so records of the same `country|month` but different groups can arrive interleaved. The reducer emits a row whenever `(key, group)` changes, so an interleaved stream would yield several partial rows for the same pair rather than one total. The likely remedy is to set `stream.num.map.output.key.fields=2` (with matching partitioner configuration so that all groups of a key reach the same reducer) or to concatenate group into the key in the mapper. This has been identified by code inspection and not yet tested [verify].
4. **No YARN.** `infra/docker-compose.yml` defines no ResourceManager or NodeManager. As written, a MapReduce job could run only with the local job runner, which executes in a single JVM and does not exercise distributed scheduling, containers, or shuffle across nodes. Runtimes measured this way are not representative of a YARN cluster and must be labelled accordingly. Adding `resourcemanager` and `nodemanager` services (and the MapReduce framework configuration in `hadoop.env`) is required before cluster-mode timings are reported.
5. **Unverified column indices and the "other" group.** Output includes an "other" group that the analysis may not need; including it enlarges output but permits normalisation by total volume, which the project plan requires.

### 2.2.7 Alternatives considered and rejected

- **Java MapReduce.** Faster (no per-record process pipe) and gives full access to combiners, custom partitioners, and counters. Rejected for team skills and iteration speed; Streaming with Python makes the code readable and shares parsing logic with the rest of the Python codebase. The performance penalty is a stated limitation of the comparison.
- **Hive or Pig alone.** A `GROUP BY` query would be shorter, but Hive on this stack would compile to MapReduce or Tez, hiding the programming model the course wants demonstrated.
- **Spark only.** Rejected because it removes the baseline needed for the runtime comparison.

### 2.2.8 Limitations and trade-offs

Streaming incurs process start-up and text parsing overhead per task; disk-based intermediate data and full HDFS round-trips make MapReduce slower than Spark for multi-stage work, though for one single-pass count the gap may be modest and is an empirical question (TBD). Python mappers lose type safety, and the one-file-per-day layout can produce many small map tasks. A single-node deployment cannot show scalability: results demonstrate correctness and relative single-host overhead, not cluster speed-up.

### 2.2.9 How success is measured

- **Correctness:** after aligning semantics, MapReduce output counts equal Spark output counts for every `(country, month, group)` key (full diff, expected zero differences), and totals reconcile with the input row count minus rejected and duplicate rows.
- **Data quality counters:** number of malformed rows skipped and duplicates removed, reported as Hadoop counters.
- **Performance:** wall-clock job time, number of map and reduce tasks, bytes shuffled with and without a combiner, and the same figures for Spark, each as the mean of repeated runs on identical input sizes (values TBD).
- **Scaling behaviour:** runtime as the date slice grows, recorded for both engines.

## References

- Dean, J. and Ghemawat, S. (2004) 'MapReduce: Simplified data processing on large clusters', *Proceedings of the 6th Symposium on Operating Systems Design and Implementation (OSDI)*, pp. 137-150.
- Ghemawat, S., Gobioff, H. and Leung, S.-T. (2003) 'The Google File System', *Proceedings of the 19th ACM Symposium on Operating Systems Principles (SOSP)*, pp. 29-43.
- Shvachko, K., Kuang, H., Radia, S. and Chansler, R. (2010) 'The Hadoop Distributed File System', *Proceedings of the 26th IEEE Symposium on Mass Storage Systems and Technologies (MSST)*.


---

# Part 3: Processing and Analysis Layer: Apache Spark and Apache Hive

## 3.1 Apache Spark

### 3.1.1 What Spark is

Apache Spark is a general-purpose distributed data-processing engine. It was introduced by Zaharia et al. (2010) as a cluster computing framework that keeps working sets in memory, and it was formalised around the Resilient Distributed Dataset (RDD) abstraction by Zaharia et al. (2012). Spark is the programming-model counterpart of the Hadoop MapReduce job that this project also implements. Both read the same raw GDELT 1.0 event files and produce the same country-month aggregates, so that their runtimes can be compared. Spark's role in the architecture (raw GDELT, HDFS, MapReduce and Spark, Parquet, Hive) is the engine that turns roughly 58-column tab-separated event records into a cleaned event table and a compact country-month feature table. It also consumes the Kafka stream through Structured Streaming.

### 3.1.2 Internal architecture

A Spark application consists of one **driver** process and a set of **executors**. The driver holds the `SparkSession`, converts user code into a logical plan, optimises it, and schedules work. Executors are JVM processes on worker nodes. Each executes tasks on partitions of data, holds cached partitions, and writes shuffle files. A **cluster manager** allocates resources to the application; Spark supports a standalone manager, YARN, Kubernetes and, historically, Mesos. In this project the Docker Compose file (`infra/docker-compose.yml`) starts a standalone master (`spark-master`, port 7077, web UI 8080) and one worker (`spark-worker`), both from the `apache/spark:3.5.3` image, with the repository mounted at `/project`. The compose file carries the header "UNTESTED starter", so the exact cluster behaviour reported later must be treated as unverified until measured.

Execution proceeds through a layered pipeline. User code builds a DAG of transformations. When an **action** is called, the DAG scheduler cuts the graph into **stages** at shuffle boundaries. Each stage is divided into **tasks**, one per partition, which the task scheduler dispatches to executors. Tasks within a stage are pipelined, so consecutive narrow operations execute in a single pass over each partition without materialising intermediate collections.

### 3.1.3 Core theory

**RDD versus DataFrame.** An RDD is an immutable, partitioned collection of arbitrary objects with a recorded lineage (Zaharia et al., 2012). It offers fine control, but Spark cannot see inside user lambdas, so it cannot optimise them. A DataFrame is a distributed collection of rows with a known schema; operations are expressed as relational expressions that Spark can inspect (Armbrust et al., 2015). The project uses DataFrames exclusively because the workload is relational (filter, derive columns, group, aggregate) and benefits from optimisation and from Parquet column pruning.

**Lazy evaluation.** Transformations (`filter`, `withColumn`, `groupBy`) only extend the plan; nothing is read until an action (`count`, `write`, `collect`) runs. Laziness allows the optimiser to see the whole query, to push filters towards the data source, and to read only required columns.

**Narrow and wide dependencies.** A transformation has a *narrow* dependency when each output partition depends on a bounded set of input partitions (typically one), so it can be computed locally and pipelined. A *wide* dependency requires data from many input partitions and therefore a **shuffle**: records are hashed or range-partitioned by key, written to local disk, and fetched over the network by the next stage. Shuffles dominate the cost of distributed jobs because they involve disk I/O, serialisation and network transfer, and they are the points at which stages are cut. Table 3.1 classifies the transformations of this project.

**Lineage-based fault tolerance.** Instead of replicating intermediate data, Spark records the lineage of each partition, that is, the deterministic transformations that produced it from stable storage. If an executor is lost, the lost partitions are recomputed from their parents (Zaharia et al., 2012). Narrow dependencies recompute cheaply; a lost shuffle output may require re-running map-side tasks of the previous stage. Checkpointing to reliable storage truncates long lineages, and Structured Streaming uses it for state.

**Catalyst and Tungsten.** The Catalyst optimiser (Armbrust et al., 2015) parses a DataFrame or SQL query into an unresolved logical plan, resolves it against the catalog, applies rule-based rewrites (predicate pushdown, column pruning, constant folding), and selects a physical plan, partly by cost. Project Tungsten complements it with off-heap binary row storage, cache-aware layouts and whole-stage code generation, which fuses a chain of narrow operators into one generated Java method and avoids per-row virtual calls. I describe these from general knowledge of Spark 3.x; their quantitative effect in this project is not measured.

**Partitioning and `spark.sql.shuffle.partitions`.** Input partitions are determined by file splits (bounded by `spark.sql.files.maxPartitionBytes`, 128 MB by default). After a shuffle, the number of partitions equals `spark.sql.shuffle.partitions`, 200 by default. The pipeline sets it to **64** in `get_spark()`. Too few partitions give large tasks, memory pressure and spill; too many give scheduling overhead and tiny files. The value 64 is a manual choice, not yet tuned against the real slice; Spark 3's adaptive query execution may coalesce small post-shuffle partitions, but the repository does not explicitly configure it [verify the behaviour in the deployed version].

**Parquet columnar reading.** Parquet stores data by column in row groups with per-column statistics and compression. A query that needs five of thirteen columns reads only those column chunks, and min/max statistics allow row-group skipping for pushed-down filters. Because the cleaned table and the country-month table are written to Parquet, every downstream consumer (Hive, the model, the dashboard export) benefits from reduced I/O and a typed schema, in contrast to re-parsing the raw tab-separated text.

| Transformation (as used in `clean_aggregate.py`) | Where | Dependency | Shuffle? |
| --- | --- | --- | --- |
| `spark.read.csv(..., sep="\t")` | `read_raw` | Source scan | No |
| `withColumnRenamed`, `select` | `read_raw` | Narrow | No |
| `dropDuplicates(["GLOBALEVENTID"])` | `clean` | **Wide** (hash-partitions by key) | Yes |
| `withColumn` (`to_date`, `date_format`, `cast`, `when/otherwise`) | `clean` | Narrow | No |
| `filter` (non-null date, non-empty country) | `clean` | Narrow | No |
| `groupBy("country","month").agg(count, sum, avg)` | `aggregate` | **Wide** (partial aggregation, then exchange) | Yes |
| `withColumn` shares (division) | `aggregate` | Narrow | No |
| `write.parquet` | `run` | Action | No additional shuffle |
| `count()` on the raw frame | `clean` | Action (full scan) | Partial-aggregate exchange to one partition |

*Table 3.1. Transformations used in the project, classified by dependency type.*

Two shuffles therefore occur in the end-to-end job: one for deduplication and one for the country-month aggregation. Because `dropDuplicates` is on the unique event identifier, it is the larger exchange (proportional to event count), whereas the aggregation exchange is small because map-side partial aggregation reduces each partition to at most one row per country-month before the exchange.

### 3.1.4 Why Spark is needed in this project

The course requires a substantial real dataset processed by a repeatable distributed pipeline, not pre-aggregated chart data (`docs/project/history/BRAINSTORM.md`, "Required evidence"). GDELT 1.0 daily event files are tab-separated text with about 58 columns and no header; a multi-month slice contains very many records, whose actual count must be measured and reported rather than asserted (TBD: row count, compressed and processed sizes, date span). Three properties of the problem motivate Spark. First, deduplication on `GLOBALEVENTID` and grouping by country and month are exactly the shuffle-based operations that a partitioned engine parallelises. Second, the same code path must scale from a pilot download to a larger slice, and the project must show what happens as input grows. Third, the stream-consuming component and the batch component can share the DataFrame API and the same Parquet schema, which reduces duplicated logic.

### 3.1.5 Concrete job in this project

`src/gdelt_pulse/pipeline/clean_aggregate.py` implements the job in four steps.

1. **Read.** `read_raw` loads the glob `data/raw/*.CSV*` as tab-separated text with `inferSchema=False`, so every column is a string. This avoids a second pass over the data for type inference. It renames the positional columns (`_c0`, `_c1`, ...) to the thirteen fields declared in `schema.py` (for example index 0 `GLOBALEVENTID`, 1 `SQLDATE`, 28 `EventRootCode`, 30 `GoldsteinScale`, 51 `ActionGeo_CountryCode`) and selects only those. `schema.py` itself notes a TODO to confirm the column indices against the official codebook, so the mapping is not yet verified.
2. **Clean.** `clean` removes duplicate events by `GLOBALEVENTID`, parses `SQLDATE` into a date and a `yyyy-MM` month string, casts `NumArticles`, `GoldsteinScale` and `AvgTone` to numeric types, and drops rows with a null date or a null or empty country. It then assigns a coarse event `group` from the CAMEO root code: `14` for protest, `15` to `20` for conflict and use of force, `03` to `08` for cooperation, and `other` otherwise.
3. **Aggregate.** `aggregate` groups by `country` and `month` and computes total events, counts per group, mean Goldstein score and mean tone, then derives `protest_share`, `conflict_share` and `cooperation_share` by dividing by `total_events`. The shares implement the news-volume normalisation required by the research question: a rise in raw protest counts caused by greater overall reporting is separated from a rise in the proportion of events that are protests.
4. **Write.** The cleaned events go to `data/interim/events` and the country-month table to `data/processed/country_month`, both as Parquet in overwrite mode.

These country-month rows are the feature table for the next-month model. The repository's `models/baseline.py` currently provides a pandas persistence baseline (next month equals this month, per country, via a grouped `shift`) and a chronological split function; the model itself is a TODO.

### 3.1.6 Honest gaps in the current implementation

The following limitations of the repository, as read, should be reported rather than hidden.

- **Repeated scans.** `clean` calls `df.count()` to obtain the raw row count and returns an uncached lazy plan. `run` then triggers that plan twice more: once for the `events` write and once, via `aggregate(df)`, for the `country_month` write. Since Spark does not persist results between actions unless asked, the raw CSV is parsed and deduplicated up to three times, including the deduplication shuffle each time. Calling `df.cache()` or `persist(StorageLevel.MEMORY_AND_DISK)` after cleaning, or computing the aggregate from the Parquet file just written, would remove most of the redundancy. The raw count could also be obtained from an accumulator or a single aggregate. Measured cost is TBD.
- **Local paths, not HDFS.** `run` reads from and writes to `data/raw`, `data/interim` and `data/processed` on the local filesystem. The target architecture places raw data on HDFS and Spark's output on HDFS for Hive. That wiring (HDFS URIs, and the container path `/project` rather than the host path) is not yet in the code.
- **Deduplication semantics.** `dropDuplicates` retains an arbitrary row among duplicates. For a true duplicate of the same event this is acceptable, but the job does not report how many duplicates or null-country rows were dropped, so data-quality reporting needs added counters (TBD).
- **Filter before or after deduplication.** Rows are deduplicated before invalid rows are filtered; reversing the order would shrink the shuffle slightly. This is a minor optimisation.
- **Group collisions.** The `group` column name collides with the SQL reserved word `GROUP`; it must be quoted in Spark SQL and Hive queries. The same applies to `date` and `month` in some dialects.
- **Shuffle partition count.** The value 64 is untuned for the actual data volume.
- **Machine learning is outside Spark.** The model is planned in pandas, which is adequate for a country-month table (a few hundred countries multiplied by tens of months, a small number of rows), but it means the "distributed" claim attaches to the cleaning and aggregation stages only.

### 3.1.7 Environment note: Spark 3.5 and the Java version

Spark 3.5 supports Java 8, 11 and 17. Running PySpark directly on a developer workstation with a newer JDK is a recurring cause of start-up failures, because Spark's use of internal JDK APIs depends on `--add-opens` flags and on the JVM generation [verify exact failure modes for the team's machines]. The project avoids this class of problem by running Spark in the `apache/spark:3.5.3` container, whose bundled Java version is controlled by the image, with the repository mounted into `/project`. This trade-off buys reproducibility at the cost of an extra layer (Docker, volume mounts, memory limits on Docker Desktop for Windows), and the compose file's own header warns that image tags and configuration are unverified.

### 3.1.8 Structured Streaming

Structured Streaming (Armbrust et al., 2018) treats a stream as an unbounded table and runs the same DataFrame query repeatedly over newly arrived data. In the default **micro-batch** mode the engine polls the source, determines the range of new data, executes a small batch job and commits the result. The Kafka source exposes each record's topic, partition and **offset**; the engine records the offset ranges of each batch in a write-ahead log in the **checkpoint** directory and, after the batch completes, commits the state. After a failure the query restarts from the checkpoint and replays the uncommitted range. Combined with an idempotent sink, this yields end-to-end exactly-once semantics for supported sinks; with a sink that is not idempotent the guarantee weakens to at-least-once. Windowed aggregation over event time, with watermarks to bound state, is the standard way to compute rolling country-level counts from the stream.

In this project the Kafka stream (the `apache/kafka:3.8.0` service) carries event records replayed from the archive [verify producer design], and a Spark Structured Streaming job reads them, applies the same classification as the batch job, and writes the rolling aggregates to Cassandra for serving. The streaming job is a demonstration of the architecture, not the analytical basis of the findings, because the brainstorm explicitly defers live ingestion. The streaming code is outside this part's source files and is not described further here; its checkpoint location and Cassandra connector configuration are TBD.

### 3.1.9 Spark ML for the next-month model

MLlib offers a DataFrame-based pipeline API (`Pipeline`, `VectorAssembler`, `LinearRegression`, `GBTRegressor`) in which feature transformers and estimators are composed and fitted on distributed data. For this project the intended model predicts a country's next-month protest, conflict or cooperation share from lagged shares, news volume and tone, trained on months before a cutoff and tested on later months, and compared with the persistence baseline by mean absolute error. The table is small, so MLlib is not required for performance. It would be justified only to keep the whole pipeline inside one engine, and the current plan is a pandas or scikit-learn model on the Parquet output. If MLlib is adopted, its linear regression and gradient-boosted trees would be the candidates; either would be a transparent choice relative to a neural network. The decision is open (TBD), and the report should state whichever is implemented without claiming "Spark ML" for a pandas model.

### 3.1.10 Alternatives considered and rejected

| Alternative | Reason for rejection |
| --- | --- |
| Hadoop MapReduce alone | Retained as a comparison job, not the primary engine: every stage writes to disk and the Java boilerplate for multi-key aggregation is heavy. |
| pandas on one machine | Parsing a large multi-month slice in memory is fragile, and it would not demonstrate partitioning, shuffles or scale-out, which the course requires. |
| Dask | Capable and Python-native, but lacks the Hive/Parquet/Kafka ecosystem integration and the Catalyst optimiser relied on here. |
| Apache Flink | Stronger for low-latency streaming, but the project is batch-dominant and the team's stated stack is Spark. |
| Apache Beam | Adds a portability layer with no benefit for a single-cluster project. |
| RDD API | Gives up Catalyst, Tungsten and typed Parquet writes for no gain on relational operations. |

### 3.1.11 Limitations and trade-offs

Spark has start-up and scheduling overhead, so on a pilot-sized input a single-node tool can be faster; the benefit appears only as the slice grows, which is why the project must measure runtime across input sizes rather than assume it. In-memory execution requires adequate executor memory, and Docker Desktop on Windows limits it further. Shuffles can skew when one key dominates; in GDELT a few countries (for example the United States) account for a disproportionate share of events, but because the aggregate groups by country and month after partial aggregation, skew is bounded; skew in the deduplication step is unlikely because event identifiers are unique. Lastly, the correctness of results depends on the unverified column mapping, and GDELT itself measures reported events, with coverage, translation and coding errors (`docs/project/history/BRAINSTORM.md`), so faster processing does not make the quantities more valid.

### 3.1.12 How success is measured

The Spark component is judged on: (i) correctness, meaning the raw count, post-deduplication count and per-country-month totals reconcile with an independent computation such as the MapReduce job output (differences TBD); (ii) wall-clock runtime of the Spark job versus the MapReduce job on the same slice, with the same number of workers; (iii) scaling behaviour as the slice grows (for example one month, three months, the full span), recording partitions, shuffle read and write volume from the Spark UI, and output Parquet size; (iv) the effect of adding `cache()` and of changing `spark.sql.shuffle.partitions` (for example 8, 64, 200); and (v) for streaming, end-to-end latency per micro-batch and absence of data loss after a deliberate restart. No measurement exists yet; all values are TBD.

## 3.2 Apache Hive

### 3.2.1 What Hive is

Apache Hive is a data-warehouse layer over distributed storage that lets analysts query large datasets using a SQL dialect, HiveQL (Thusoo et al., 2009). Originally built at Facebook to make Hadoop accessible to SQL users, it compiles queries into jobs for a distributed execution engine. In this project Hive is the **SQL analysis layer** over the Parquet outputs of the Spark job: the findings (protest trends, cooperation/conflict mix, cross-country differences) are expressed as HiveQL queries over the country-month table and the cleaned events table.

### 3.2.2 Internal architecture

Hive has four main parts. The **metastore** is a relational database service that stores table definitions: column names and types, storage format, location, partition keys and partition locations. **HiveServer2** accepts JDBC/ODBC or Beeline connections, parses HiveQL, and the **compiler and optimiser** transform it into a logical and then physical plan. The **execution engine** runs that plan. Historically this was MapReduce; Hive later added Apache Tez, which executes a query as a single DAG without writing intermediate results to HDFS between stages, and Hive on Spark was also supported in some versions [verify the status in Hive 4]. Hive 4.0 deprecates MapReduce in favour of Tez, to the best of my knowledge [verify]. Data stays in HDFS; Hive owns metadata only for external tables.

In the compose file, the `hive` service uses `apache/hive:4.0.0` with `SERVICE_NAME=hiveserver2`, exposing ports 10000 (Thrift/JDBC) and 10002 (web UI), and depends on the namenode. The file does not define a separate metastore database service or a mounted Hive configuration, so the container will rely on whatever default (typically an embedded Derby metastore) the image provides, and it must be configured to reach HDFS at `namenode:8020`. This is unverified, and metastore persistence across container restarts is a known risk with an embedded database.

### 3.2.3 Core theory

**Schema-on-read.** Unlike a relational database that validates data on insert (schema-on-write), Hive records a schema in the metastore and applies it when the data is read. Files can be placed in HDFS first, and a table definition is attached afterwards. A mismatch between the schema and the files shows up as nulls or read errors at query time, not at load time. For Parquet, which embeds its own schema, mismatch is less likely but column names and types must still agree.

**External tables.** `CREATE EXTERNAL TABLE ... STORED AS PARQUET LOCATION 'hdfs://namenode:8020/...'` registers existing files without moving them; dropping the table removes only the metadata, not the data. This is the correct choice here, because Spark owns the files and Hive is a read-only consumer.

**HiveQL.** HiveQL is largely ANSI-SQL-like, with extensions such as `PARTITIONED BY`, `CLUSTERED BY`, lateral views and user-defined functions. Analytical queries here rely on `GROUP BY`, window functions (`LAG` for month-over-month change, `RANK` for top countries) and conditional aggregation.

**Partitioning and bucketing.** Partitioning splits a table into directories by the value of a column (for example `year`), so that a filter on that column prunes whole directories. Bucketing hashes a column into a fixed number of files, which helps joins and sampling. The country-month table is small (a few hundred countries by tens of months), so partitioning it would create many tiny files and degrade performance. Partitioning is worthwhile only for the larger cleaned events table, for example by month, and even there the benefit depends on the final volume (TBD). Bucketing is not planned.

A representative definition, to be validated against the real column types, is:

```sql
CREATE EXTERNAL TABLE country_month (
  country STRING, month STRING, total_events BIGINT,
  protest BIGINT, conflict BIGINT, cooperation BIGINT,
  avg_goldstein DOUBLE, avg_tone DOUBLE,
  protest_share DOUBLE, conflict_share DOUBLE, cooperation_share DOUBLE)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/gdelt/processed/country_month';
```

### 3.2.4 Hive versus Spark SQL

| Aspect | Apache Hive | Spark SQL |
| --- | --- | --- |
| Primary role | Warehouse with persistent metastore and multi-user SQL service | Engine and library embedded in a Spark application |
| Execution | Tez (or legacy MapReduce) DAGs; container start-up per query | Spark executors; in-memory pipelining, Catalyst and Tungsten |
| Latency | Seconds to minutes for interactive queries; higher on MapReduce | Typically lower per query once a session is running, but a long-lived session or Thrift server is needed |
| Language | HiveQL, close to ANSI SQL with Hive extensions | ANSI-leaning Spark SQL plus the DataFrame API in Python, Scala, Java and R |
| Metadata | Hive metastore is the system of record | Can use the Hive metastore, or a session-local catalog |
| Procedural logic and ML | Limited (UDFs) | Full programmatic access, MLlib, streaming |
| Access control and governance | Mature options (for example Ranger, in larger deployments) | Weaker without an external layer |
| Fit in this project | Reporting queries over finished Parquet, reproducible SQL scripts | Heavy transformation and streaming |

*Table 3.2. Hive and Spark SQL compared (general characteristics; project-specific timings TBD).*

The two are complementary and not wholly independent, since Spark can read tables defined in the Hive metastore and Hive can read Parquet written by Spark.

### 3.2.5 Why Hive is included

Spark could answer every analytical question itself, so Hive's inclusion is justified chiefly by purpose rather than necessity. The course asks for a Hadoop-ecosystem pipeline that ends in a SQL analysis layer. Using Hive demonstrates the separation between a transformation engine (Spark) and a declarative warehouse layer. It makes the findings reproducible as plain HiveQL scripts that a reader can run without understanding PySpark, and it exercises the metastore and schema-on-read concepts of the course.

### 3.2.6 Concrete job in this project

Hive registers external tables over the Parquet directories on HDFS, then runs the queries behind at least three substantive findings: the monthly trend of `protest_share` by country, the shift in the conflict/cooperation mix across periods, and cross-country rankings of normalised event shares with a minimum-volume threshold to avoid small-sample noise. Query results are exported to the Streamlit dashboard and to Cassandra. Because the Spark job currently writes to local paths, an HDFS copy or a Spark output change (see 3.1.6) is a prerequisite.

### 3.2.7 Alternatives considered and rejected

Spark SQL alone is the strongest competitor and remains the fallback if the Hive container proves unstable. Presto/Trino offers faster interactive SQL but adds another service and a connector configuration. Impala is Parquet-optimised but is tied to the Cloudera stack. A conventional RDBMS such as PostgreSQL could hold the small country-month table, but it would not demonstrate querying data in place on HDFS. DuckDB could query the Parquet files directly on a laptop, which is attractive for development, but it falls outside the Hadoop architecture.

### 3.2.8 Limitations and trade-offs

Hive is a batch-oriented system with high per-query latency compared with a database, and it is not designed for low-latency lookups; that is why Cassandra serves the dashboard. Schema-on-read means data errors surface late. The version, engine and metastore configuration in the compose file are untested, and Hive 4 with Tez inside a small Docker setup can be memory-hungry on a workstation. The country-month table is small enough that Hive's distributed machinery brings little speed advantage; its value here is architectural and pedagogical. Hive offers limited statistical functionality, so the model evaluation stays outside it. Finally, GDELT's reporting bias is unaffected by the query layer, so every finding must be framed as a statement about reported events.

### 3.2.9 How success is measured

Hive is judged on: (i) the external tables register and `SELECT COUNT(*)` matches the Spark-reported rows (TBD); (ii) the finding queries return results identical to the equivalent Spark SQL or pandas computation on a sampled check; (iii) query latency for each finding script, with the execution engine recorded (TBD); (iv) the entire script set runs from a clean container start with documented steps, demonstrating reproducibility.

## References

- Armbrust, M., et al. (2015). Spark SQL: Relational data processing in Spark. *Proceedings of the ACM SIGMOD International Conference on Management of Data*. [verify page range]
- Armbrust, M., et al. (2018). Structured Streaming: A declarative API for real-time applications in Apache Spark. *Proceedings of the ACM SIGMOD International Conference on Management of Data*. [verify page range]
- Thusoo, A., et al. (2009). Hive: A warehousing solution over a map-reduce framework. *Proceedings of the VLDB Endowment*, 2(2). [verify page range]
- Zaharia, M., et al. (2010). Spark: Cluster computing with working sets. *USENIX HotCloud*.
- Zaharia, M., et al. (2012). Resilient distributed datasets: A fault-tolerant abstraction for in-memory cluster computing. *USENIX NSDI*.





---

# Part 4: Streaming Ingestion, Serving Store and Presentation Layer: Kafka, Cassandra and Streamlit

This part describes the three components that sit around the batch analytical core of the project. Apache Kafka replays archive days as a stream, Apache Cassandra serves the country-month aggregates with low-latency key lookups, and Streamlit presents them. The batch core (HDFS, MapReduce, Spark, Parquet, Hive) is treated elsewhere in this report; the analysis must stand on that core alone, and the components below add velocity and serving concerns to it. Where the repository does not yet match the design, this section says so explicitly.

## 4.1 Apache Kafka

### 4.1.1 What it is

Apache Kafka is a distributed, partitioned, replicated commit log used as a publish-subscribe messaging system (Kreps et al., 2011). Producers append records to named topics; consumers read them at their own pace. Unlike a classical message queue that deletes a message once delivered, Kafka retains records for a configured period, so many independent consumers can read, and re-read, the same data.

### 4.1.2 Internal architecture and core theory

- **Topic and partition.** A topic is a logical stream. It is split into partitions, each an ordered, append-only sequence of records. Ordering is guaranteed only within a partition, not across the topic. A record's key is hashed to choose its partition, so records with the same key stay in order relative to one another.
- **Offset.** Each record in a partition has a monotonically increasing integer offset. A consumer's position is simply the next offset it will read. Because position is a consumer-side value, a consumer can rewind to any retained offset and reprocess, which is the property that makes replay possible.
- **Broker and replication.** A broker is a server that stores partitions. Each partition has one leader and zero or more follower replicas on other brokers; producers and consumers talk to the leader, and followers copy from it. The set of in-sync replicas determines which follower may take over after a failure.
- **Consumer group.** Consumers sharing a group identifier divide a topic's partitions among themselves, so each partition is read by exactly one member of the group at a time. This gives horizontal read scaling bounded by the partition count. Different groups read independently and keep separate offsets.
- **Log retention.** Partitions are stored as segment files on disk. Segments are deleted by age or size (time- or size-based retention), or compacted by key. Reads and writes are sequential disk operations, and Kafka relies on the operating-system page cache, which is the main reason it sustains high throughput on modest hardware (Kreps et al., 2011).
- **Delivery semantics.** At-most-once (commit the offset before processing; a crash loses records), at-least-once (process, then commit; a crash causes duplicates) and exactly-once. Exactly-once in Kafka relies on idempotent producers and transactions. Spark Structured Streaming achieves end-to-end effectively-once results by combining replayable sources (Kafka offsets), checkpointed state and idempotent sinks. Details of the Kafka-version behaviour should be checked against the documentation for the exact release used [verify].

### 4.1.3 Why Kafka is needed in this project

The project question concerns change in reported protest, conflict and cooperation across countries and months. The batch pipeline answers it. The course nevertheless treats *velocity* as one of the defining characteristics of big data, and a batch-only design would leave that characteristic undemonstrated. Kafka decouples a producer (the replay script) from the consumer (Spark Structured Streaming). That lets us show a standard production pattern: a durable, replayable buffer between a data source and a stream processor.

### 4.1.4 Concrete job here

A replay producer reads archived GDELT 1.0 daily files from the chosen slice and publishes event rows to a topic. A suggested design keys records by the actor-country code so that one country's events stay ordered within one partition. A Spark Structured Streaming query subscribes to the topic, parses each record with the same field definitions used by the batch job, and maintains running country-month counts. The repository's Compose file declares a single `apache/kafka:3.8.0` container with port 9092 and no further configuration, and its header comment states that it is an untested starter. Topic creation, partition count and the producer script are therefore still to be completed, and the broker's listener configuration must be verified before the Spark container can reach it.

### 4.1.5 An honest statement about what the stream demonstrates

GDELT 1.0 daily files are a historical archive. Replaying them through Kafka is a **simulation of velocity**, not live ingestion. The event times are fixed in the past, and the replay rate is chosen by us, so the rate is an experimental parameter and not a property of the world. The simulation does demonstrate:

- that the pipeline's parsing and aggregation logic works incrementally on micro-batches;
- consumer-group scaling, offset management and recovery from a checkpoint after a deliberate restart;
- throughput and end-to-end latency of the pipeline under a controlled input rate, measured on our own hardware.

It does **not** demonstrate handling of real arrival-time disorder, late data from real sources, source outages, or the volume and burstiness of a live feed. The report must not describe the system as real-time monitoring. Also, the stream must produce the same aggregates as the batch path for the same days; agreement between the two is a correctness test, and a mismatch is a defect.

### 4.1.6 Alternatives considered and rejected

- **Reading files directly with Spark file-source streaming.** Simpler, and sufficient for a micro-batch demonstration, but it hides the broker, partition and offset concepts that the course asks us to study.
- **RabbitMQ or another queue-style broker.** Queue semantics delete consumed messages, which removes replay and multi-group reads. Rejected.
- **Apache Flink or Kafka Streams as the processor.** Flink offers lower-latency, event-time-native processing, but the project already uses Spark for the batch comparison. A single engine keeps the batch/stream comparison fair. Rejected for scope.
- **Live GDELT 2.0 15-minute feed.** It would give genuine ingestion, but the project brainstorm explicitly excluded live ingestion from the first version because of operational weight. It is recorded as future work.

### 4.1.7 Limitations and trade-offs

A single broker gives no fault tolerance, so replication factor 1 is the only possible setting on the current Compose file. Partition count is a design-time decision that bounds consumer parallelism and is awkward to change later. On a laptop with the other containers running (HDFS, Spark, Hive and Cassandra), memory is the likely bottleneck; resource limits should be recorded as part of the experimental setup.

### 4.1.8 How success is measured

- The stream aggregates for a replayed set of days equal the batch aggregates for the same days (row-level comparison, expected exact equality for counts).
- Sustained throughput (records per second) and micro-batch latency at several replay rates, with hardware recorded; values are TBD until measured.
- After a deliberate kill and restart, the query resumes from its checkpoint without lost or double-counted records.

### 4.1.9 Batch versus streaming processing

| Aspect | Batch (MapReduce / Spark batch) | Streaming (Kafka + Spark Structured Streaming) |
| --- | --- | --- |
| Input | Bounded dataset (the fixed GDELT slice) | Unbounded or replayed sequence of records |
| Latency | Minutes to hours; results after the job ends | Seconds per micro-batch (value TBD) |
| Correctness model | Recompute from complete data; simple to reason about | Incremental state; needs checkpoints, watermarks and care with late data |
| Throughput efficiency | High; large scans and optimal partitioning | Lower per record; scheduling overhead per micro-batch |
| Failure handling | Rerun the job | Resume from offsets and checkpoint |
| Role in this project | Authoritative analysis and findings | Demonstration of velocity; cross-check against batch |

## 4.2 Apache Cassandra

### 4.2.1 What it is

Apache Cassandra is a distributed, wide-column, masterless database designed for high write throughput and availability across commodity nodes (Lakshman and Malik, 2010). It combines the distribution model of Amazon's Dynamo (DeCandia et al., 2007) with the storage model of Google's Bigtable (Chang et al., 2006).

### 4.2.2 Internal architecture and core theory

**Ring, consistent hashing and virtual nodes.** Every node is equal; there is no master. A partitioner hashes the partition key to a token, and the token space is arranged as a ring. Each node owns one or more token ranges, so a key's owner is computed from the hash alone without a lookup service. Adding or removing a node moves only the neighbouring ranges rather than rehashing every key, which is the point of consistent hashing (DeCandia et al., 2007). Virtual nodes (vnodes) assign many small token ranges to each physical node, which spreads load more evenly and makes rebalancing finer-grained.

**Partition key and clustering key.** In `PRIMARY KEY ((country), month)`, the inner parentheses name the partition key, `country`, and the remaining column, `month`, is the clustering key. All rows with the same partition key are stored together on the same replicas, and within the partition they are sorted by the clustering key. A query that names the partition key goes to the owning replicas only; a range over the clustering column inside one partition is a sequential read.

**Replication and tunable consistency.** A keyspace's replication strategy and factor (RF) decide how many nodes hold each partition. A client chooses a consistency level per request (for example ONE, QUORUM, ALL). With RF replicas, a read of R replicas and a write acknowledged by W replicas return the latest write when R + W > RF; QUORUM for both is the common way to achieve this. Lower levels trade consistency for latency and availability. Divergent replicas are reconciled by read repair, hinted handoff and anti-entropy repair, with last-write-wins timestamps resolving conflicts.

**LSM-tree storage.** Writes go first to a commit log (for durability) and to an in-memory memtable. When the memtable fills, it is flushed to an immutable, sorted on-disk file, an SSTable. Reads may consult the memtable and several SSTables, aided by Bloom filters, and merge the results. Background compaction merges SSTables, discards overwritten and expired data, and bounds read amplification. This is the log-structured merge-tree idea (O'Neil et al., 1996): turn random writes into sequential ones and pay the cost later in compaction. The result is very fast writes and key-based reads, at the price of read and space amplification and compaction I/O.

**CAP positioning.** The CAP theorem states that a networked shared-data system cannot guarantee consistency, availability and partition tolerance simultaneously, so under partition it must give up one of the first two (Brewer, 2000; Brewer, 2012). Cassandra is conventionally classed as AP: it stays available during partitions and offers eventual consistency by default. Because the consistency level is tunable per query, it can behave closer to CP when QUORUM is used, although it does not provide general transactions. Brewer (2012) himself cautions that the "two out of three" slogan oversimplifies the trade-offs, and the report should present this classification as a tendency and not as a binary label.

**Query-first modelling.** Relational design starts from entities and normalises; Cassandra design starts from the queries. There are no joins, and efficient reads must name the partition key. The usual practice is one table per query pattern, with deliberate denormalisation.

### 4.2.3 Why Cassandra is needed in this project

The batch layer produces analytical outputs (Parquet, Hive tables) that are excellent for scans and aggregation but are not a low-latency serving layer. The dashboard must fetch "the monthly series for the country the user just selected" repeatedly and interactively. A key-addressed store with predictable single-partition reads suits that access pattern, and it lets the report discuss the separation between analytical storage and serving storage, which is a standard big-data architecture concern. It also gives the Kafka path a natural sink: streaming updates for a country-month are upserts to the same primary key.

### 4.2.4 Concrete job here

The table `gdelt.country_month` holds one row per country and month with `total_events`, `protest`, `conflict`, `cooperation`, `avg_goldstein` and `avg_tone`. The dashboard's access pattern is *all months for one country*, so `country` is the partition key and `month` is the clustering key. The query `SELECT ... FROM gdelt.country_month WHERE country = ?` therefore reads a single partition, already sorted by month, with no sorting and no scatter-gather. The partition is bounded: one country has a few hundred rows at most for any plausible month range, so there is no risk of an oversized partition. `month` is stored as text; with an ISO `YYYY-MM` format, lexicographic and chronological order coincide, but this must be enforced in the loader [verify against the Parquet schema].

Because writes are upserts on the primary key, re-running the loader or applying a streaming update overwrites rather than duplicates, which makes the load idempotent.

### 4.2.5 Alternatives considered and rejected

- **Relational database (for example PostgreSQL or MySQL).** For roughly this data volume, a single relational instance would answer the dashboard query perfectly well, and an honest report must say so. The aggregate table is small compared with the raw events. We reject it as the serving store only because the project's purpose is to study distributed, partition-oriented storage, not because a relational system could not do the job. Its strengths (joins, transactions, ad hoc SQL) are not needed by a single fixed query.
- **Apache HBase.** HBase, the open-source Bigtable analogue, would also fit a row-key lookup pattern, with row key `country#month`. It was excluded from the project to limit operational scope: it needs HDFS and ZooKeeper, which adds a heavy stack beyond the HDFS already present. Its consistency model is stronger (single-row strong consistency through a region server), while Cassandra offers masterless availability. Both are acceptable; the decision rests on scope and on Cassandra's simpler container deployment.
- **MongoDB.** A document store would store one document per country with an array of months, or one per country-month. It is flexible and well supported, but the document model's main strength, variable-shape records, is not needed for a fixed numeric schema, and it does not illustrate the ring and LSM concepts the course examines. Rejected.
- **Serving directly from Parquet or Hive.** This is what the dashboard does today. It is acceptable for a demonstration and is the fallback, but it gives no serving layer to evaluate.

| Criterion | Cassandra | HBase | Relational DB |
| --- | --- | --- | --- |
| Data model | Wide-column; partition key plus clustering columns | Wide-column; sorted row key, column families | Tables, rows, foreign keys |
| Architecture | Masterless ring, gossip | Master plus region servers on HDFS, ZooKeeper coordination | Typically a single primary, optional replicas |
| Consistency | Tunable per request; eventual by default | Strong per row | Strong, ACID transactions |
| CAP tendency | AP (tunable) | CP | CA on one node; CP or AP depending on replication setup |
| Storage engine | LSM-tree (memtable, SSTable, compaction) | LSM-tree on HDFS | Usually B-tree pages |
| Query flexibility | Low; must name the partition key; no joins | Low; row-key and range scans | High; joins and ad hoc SQL |
| Write scalability | Horizontal, high | Horizontal, high | Vertical, with effort to shard |
| Operational weight in this project | One container | Would need HDFS and ZooKeeper plus HBase services (excluded) | One container, familiar |
| Fit to the dashboard query | Very good | Good | Good at this scale |

### 4.2.6 Limitations, trade-offs and gaps in the current repository

The design is sound, but the present implementation is a starter, and the report must not overstate it.

1. **`SimpleStrategy` with replication factor 1.** The keyspace is created with `SimpleStrategy` and RF = 1. With one copy of every partition, there is no fault tolerance and the consistency-level discussion above has no practical effect. `SimpleStrategy` is also unaware of racks or data centres; production keyspaces use `NetworkTopologyStrategy`. A single node in Docker makes RF = 1 the only workable choice, so the honest claim is that the data *model* is distributed-ready while the *deployment* is not. A multi-node Compose file, with RF = 3 and QUORUM reads, would be needed to demonstrate replication; we mark this as optional and unmeasured.
2. **Row-by-row insertion.** The loader iterates over a DataFrame with `itertuples()` and executes one synchronous insert per row. It does use a prepared statement, which is correct, but each call waits for a round trip. For a table of country-month rows (thousands, not millions; exact count TBD) this is tolerable, but it does not scale and would be a poor demonstration of Cassandra's write path. Better options are asynchronous execution with a bounded number of in-flight requests (`execute_concurrent_with_args` in the Python driver), or writing from Spark with the Spark Cassandra Connector [verify version compatibility with Spark 3.5]. Logged multi-partition batches are *not* a performance fix, since they add coordinator overhead; batching is appropriate only for rows in the same partition.
3. **Dashboard does not yet read Cassandra.** The current `dashboard/app.py` reads the Parquet directory directly with pandas, and it plots `protest_share`, `conflict_share` and `cooperation_share`. The Cassandra table, by contrast, holds raw counts, not shares. For the Cassandra-backed dashboard to be consistent, either the shares must be added to the table or computed from `protest / total_events` at read time. Until the dashboard is switched to a Cassandra query, the report must describe Cassandra as a loaded serving store and not as the data source of the demonstrated dashboard.
4. **Untested infrastructure.** The Compose file is marked untested, and no health checks or schema bootstrap ordering exist. The loader connects immediately and will fail if Cassandra is still starting.
5. **Inflexible access path.** The model answers one query. A question such as "which countries had the highest protest count in a given month" would need a second table partitioned by month, or a Spark job over Parquet. This is an accepted cost of query-first modelling and should be stated as such.
6. **Eventual consistency at RF > 1** means a dashboard read immediately after a stream update might briefly see the earlier value at low consistency levels. At RF = 1 this issue does not arise, but only because there is no replication.

### 4.2.7 How success is measured

- **Correctness:** row count in Cassandra equals the Parquet row count, and a sample of countries matches the Hive query result exactly.
- **Load performance:** wall-clock time and rows per second of the current synchronous loader versus an asynchronous (or Spark-connector) loader, same data and hardware; values TBD.
- **Read latency:** median and 95th-percentile latency of the single-partition query for the dashboard, repeated over many countries, compared with reading and filtering the Parquet files; values TBD.
- **Idempotence:** loading twice leaves the row count unchanged.
- **Optional:** with a three-node cluster and RF = 3, a read at QUORUM succeeds after one node is stopped.

## 4.3 Streamlit as the Presentation Layer

### 4.3.1 Role

Streamlit is a Python framework that turns a script into an interactive web page, re-running the script on each widget interaction. In this project it is the thin presentation layer: a country selector and trend charts for protest, conflict and cooperation shares, followed by a short panel of findings. The current file is about a dozen lines, which is appropriate.

### 4.3.2 Why it is chosen

The team already writes Python for the pipeline, so there is no separate front-end codebase, and the dashboard is quick to build and to demonstrate. Alternatives such as a JavaScript front end with a REST service, Grafana, or a notebook were considered. A bespoke front end costs time that belongs in the analysis. Grafana is oriented toward time-series monitoring and is a poorer fit for ad hoc country selection. A notebook is not a user-facing product.

### 4.3.3 Limits

- Streamlit's execution model re-runs the script for each interaction, so reading large data inside the script on every run is slow unless results are cached. The dashboard should only ever display pre-aggregated data. Pointing it at raw events would defeat the purpose of the pipeline.
- It is not designed for many concurrent users, authentication or high availability. For a course demonstration with a handful of viewers this is acceptable.
- It displays what the pipeline produced; it does not make a result correct. A well-formed chart of country-month shares still inherits GDELT's limitations: it measures *reported* events, and coverage, translation and coding errors affect it, so share-based normalisation against total volume is needed so that changes in media volume are not read as social change.

### 4.3.4 The rule: secondary to the analysis

The project brainstorm sets a clear failure case: a project that is mainly a Streamlit animation over a small exported table is a visualisation project, not a strong big-data project. The dashboard is therefore a secondary component and the report's weight must lie on the real data slice, the measured Spark and MapReduce comparison, and the findings. No claim in the report should depend on a feature that exists only in the user interface.

### 4.3.5 How success is measured

- Each chart on the dashboard can be traced to a named Hive or Parquet query and reproduced from the command line.
- The dashboard renders from the serving store (once the switch to Cassandra is made) in a time that does not feel interactive-blocking; the measured figure is TBD.
- The dashboard shows data provenance (date span and record count) and a limitations note, so that a viewer is not misled about what the data measures.

## 4.4 Summary

Kafka supplies a durable, replayable buffer that lets the project demonstrate incremental stream processing, with the explicit caveat that it is a replay of archive days and therefore a simulation of velocity. Cassandra provides a partition-oriented serving store whose primary key matches the dashboard's single query, although the present configuration (single node, `SimpleStrategy`, RF = 1, synchronous row inserts, dashboard still reading Parquet) falls short of what the architecture claims and is listed above as work to complete or to disclose. Streamlit is a deliberately small presentation layer. All three components are evaluated by the measurements listed in their sections, none of which has yet been taken.

## References

- Brewer, E. A. (2000). Towards robust distributed systems. Keynote at the ACM Symposium on Principles of Distributed Computing (PODC). [verify pages]
- Brewer, E. (2012). CAP twelve years later: How the "rules" have changed. *IEEE Computer*, 45(2), 23-29. [verify pages]
- Chang, F., et al. (2006). Bigtable: A distributed storage system for structured data. *Proceedings of OSDI '06*. [verify pages]
- DeCandia, G., et al. (2007). Dynamo: Amazon's highly available key-value store. *Proceedings of SOSP '07*. [verify pages]
- Kreps, J., Narkhede, N., and Rao, J. (2011). Kafka: A distributed messaging system for log processing. *Proceedings of the NetDB Workshop*. [verify pages]
- Lakshman, A., and Malik, P. (2010). Cassandra: A decentralized structured storage system. *ACM SIGOPS Operating Systems Review*, 44(2), 35-40. [verify pages]
- O'Neil, P., Cheng, E., Gawlick, D., and O'Neil, E. (1996). The log-structured merge-tree (LSM-tree). *Acta Informatica*, 33(4), 351-385. [verify pages]




---

# Part 5: Data Quality, Evaluation, Limitations and References

## 6. Data Quality, Bias and Ethics

### 6.1 GDELT measures reporting, not reality

The GDELT 1.0 event archive is produced by automated machine coding of news reports into the CAMEO taxonomy (Leetaru and Schrodt, 2013). Each record therefore describes what a set of media outlets reported, as interpreted by a coding system, and not what physically occurred. Throughout this report the term "event" means "reported event", and every quantity derived from the archive, whether a protest count, a conflict share or a cooperation share, is a statement about media attention filtered through an automated coder. This framing governs both the analysis and the claims that may legitimately be made from it.

### 6.2 Sources of bias and error

**Coverage bias.** Media attention is unevenly distributed. Countries with large English-language and international press presence generate far more records than countries with sparse or restricted media, regardless of the underlying level of social activity. Attention is also event-driven: a single dramatic episode can attract disproportionate coverage for weeks and then fade ("media fatigue"), a phenomenon discussed on the GDELT project blog in the context of the Nepal earthquake. Absolute counts across countries are therefore not comparable, and apparent trends may reflect shifts in coverage rather than shifts in behaviour.

**Translation and coding error.** The CAMEO coder works from text that may be machine translated, and it must resolve actor names, verbs and locations automatically. Misassigned actors, misread event verbs, wrong geolocation and incorrect event roots are all expected. Such errors are not random with respect to country or language, so they may introduce systematic distortion in addition to noise. We do not have ground-truth labels with which to quantify the error rate and do not claim to measure it.

**Duplicate events.** The same real-world episode is frequently reported by many outlets and may appear as several records; the archive also contains repeated records across daily files. The Spark pipeline removes exact duplicates on `GLOBALEVENTID` (`dropDuplicates` in `clean_aggregate.py`). This removes only identical identifiers and does not collapse distinct records describing the same episode. The `NumMentions` and `NumArticles` fields record how widely an event was reported and are retained as potential weights, but they are not used to deduplicate semantically.

**Geography.** The pipeline assigns each event to `ActionGeo_CountryCode`, the country where the action is located, and discards records where it is missing or empty. Events with unresolved location are therefore excluded, which may under-represent regions where geolocation is harder. The number of rows dropped by this filter is a quality metric to be reported (Section 7).

### 6.3 The news-volume confound and normalization

The central confound is that the number of recorded events of any type grows and shrinks with total news volume. A rise in raw protest counts in a country-month may reflect only an increase in overall reporting. To separate the two, the aggregation step computes `total_events` per country-month and expresses each category as a share (`protest_share`, `conflict_share`, `cooperation_share`), that is, category count divided by total events for the same country and month. Shares answer a different question from counts: they describe the composition of reported activity, not its absolute level.

Normalization is not a complete remedy. Shares are themselves affected by compositional effects (a surge in one category lowers the shares of the others), by small denominators in low-coverage countries (which yield volatile shares), and by the possibility that coverage shifts are themselves category-specific, for example conflict being covered more intensively than cooperation. The analysis therefore reports raw counts and shares side by side, and treats low-volume country-months with caution, for instance through a minimum-volume threshold [TBD: threshold chosen after inspecting the observed distribution].

### 6.4 Temporal leakage and the chronological split

The forecasting task predicts a country's next-month value from information available up to the current month. A random train/test split would place later months in the training set and earlier months in the test set, allowing the model to exploit information from the future relative to the observations it is evaluated on. Because the series are autocorrelated and affected by shared global shocks, such a split would produce optimistic and invalid error estimates. We therefore use a chronological holdout: all months before a cutoff are used for training and all months at or after the cutoff for testing (`time_split` in `models/baseline.py`). All features are lagged so that the feature vector for month *t* uses only data from months up to *t*−1 [verify once feature construction is implemented]. Any normalization statistic, such as a country mean or scaling factor, must be computed on the training period only and then applied to the test period. The cutoff date itself is TBD pending the final date span.

### 6.5 Ethical framing

Three commitments follow from the above. First, outputs are described as reported events and are never presented as ground truth about the level of unrest or violence in a place. Second, the model is exploratory: it estimates statistical associations in reported data and does not support causal claims or policy conclusions, so no result in this work should be read as evidence that a given intervention would raise or lower unrest. Any scenario view in the dashboard is labelled accordingly. Third, the data describe public news-derived records about states, groups and countries, and the analysis operates at country-month level, which limits the risk of identifying individuals. Rankings of countries by "conflict" or "unrest" should be accompanied by the coverage caveats above, since they may reinforce misleading impressions about regions that are simply reported differently.

## 7. Evaluation Plan and Benchmark Methodology

All numbers in this section are placeholders. No benchmark has yet been executed (the repository's `docs/results/benchmarks.md` contains only an empty template), and every figure will be filled from measured runs.

### 7.1 Data and processing measurements

For each input slice we will record: the date span and number of daily files; the compressed size on disk and the uncompressed size; the raw row count (`raw_n`, the count taken before cleaning); the row count after deduplication and filtering, with the number removed by each rule (duplicate identifiers, invalid date, missing country); the number of distinct country-months in the aggregate; the number of input and shuffle partitions; the size of the Parquet outputs for the interim events and the processed country-month tables; and wall-clock runtime of each stage. Row counts will be reported as measured, and no row count will be quoted before it is observed.

### 7.2 MapReduce versus Spark with equal semantics

The comparison is meaningful only if both engines compute the same result. The Spark job deduplicates on `GLOBALEVENTID`, drops records with an invalid date or empty country, and aggregates by country and month. The current MapReduce mapper does not deduplicate (Section 8), so before benchmarking it must be brought to the same semantics, either by adding a dedup step or by deduplicating the input beforehand for both engines. We will verify equivalence by comparing the two outputs, cell by cell, on country-month totals and per-group counts, and will report any discrepancy before reporting timings. Where the MapReduce job uses a combiner, the Spark job and the MapReduce job should be compared with and without it so that the effect of local pre-aggregation is visible. Both jobs read from the same HDFS location on the same cluster configuration, with comparable resource allocation.

### 7.3 Scaling, caching and repetition

To observe behaviour as the input grows, we will run the pipeline on nested slices of 1x, 2x and 4x the base number of days, where the base size is TBD according to what the available hardware can process. We will report runtime, throughput (rows per second) and the shuffle volume if available, and examine whether runtime grows approximately linearly, super-linearly or flattens as fixed start-up costs are amortized. Each configuration will be run at least [TBD, minimum three] times. We distinguish a cold run (fresh containers, empty operating system and Spark caches, no persisted data) from a warm run (data already read once), and report both, together with the median and the range rather than a single best value. The Spark job's `clean()` function currently issues a `count()` before writing; since the DataFrame is not cached, the source is scanned more than once, and this overhead is deliberately included in the baseline measurement and then re-measured after introducing `cache()` or a single-pass accumulator, so that the effect is reported rather than hidden. Hardware, memory limits, number of cores and software versions will be stated beside every table.

### 7.4 Model metrics

The forecasting target is the next-month value, for example `protest_share`, per country. Candidate models are the persistence baseline (next month equals this month, `persistence_baseline`) and a transparent model using lagged features, whose form is TBD. Both are evaluated on the chronological holdout. The primary metrics are mean absolute error (MAE) and root mean squared error (RMSE) on the test months. The headline claim is the relative change in error against persistence, expressed as a ratio of model error to baseline error; a ratio below one indicates improvement. Because pooled errors are dominated by countries with volatile or high-volume series, we additionally report per-country MAE and RMSE and the number and proportion of countries where the model beats the baseline. Where the sample permits, we will give an uncertainty estimate, for example a bootstrap over country-months, noting that observations are serially dependent so such intervals are approximate [verify method]. If persistence is not beaten, this is reported as a result.

### 7.5 Template results tables

**Table 1. Data volume and cleaning (per slice).**

| Slice | Days | Compressed MB | Raw rows | After dedup | After filters | Country-months | Output MB |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1x | TBD | TBD | TBD | TBD | TBD | TBD | TBD |
| 2x | TBD | TBD | TBD | TBD | TBD | TBD | TBD |
| 4x | TBD | TBD | TBD | TBD | TBD | TBD | TBD |

**Table 2. Engine runtime (median of TBD runs; cold / warm).**

| Slice | Engine | Partitions | Cold (s) | Warm (s) | Rows/s | Output matches |
| --- | --- | --- | --- | --- | --- | --- |
| 1x | MapReduce | TBD | TBD | TBD | TBD | TBD |
| 1x | Spark | TBD | TBD | TBD | TBD | TBD |
| 2x | MapReduce | TBD | TBD | TBD | TBD | TBD |
| 2x | Spark | TBD | TBD | TBD | TBD | TBD |
| 4x | MapReduce | TBD | TBD | TBD | TBD | TBD |
| 4x | Spark | TBD | TBD | TBD | TBD | TBD |

**Table 3. Forecast error on the chronological holdout (target: TBD).**

| Method | Train span | Test span | MAE | RMSE | Ratio to persistence (MAE) | Countries improved |
| --- | --- | --- | --- | --- | --- | --- |
| Persistence | TBD | TBD | TBD | TBD | 1.00 | n/a |
| Lagged model | TBD | TBD | TBD | TBD | TBD | TBD |

## 8. Limitations and Threats to Validity

### 8.1 Known implementation gaps

The following gaps were identified by inspecting the repository and are stated here so that results are not over-interpreted. Each should be resolved or explicitly reported before final measurements.

1. **Unequal MapReduce and Spark semantics.** `mapreduce/mapper.py` does not deduplicate on `GLOBALEVENTID` and does not use a combiner, whereas the Spark job deduplicates. Without correction, the engines produce different counts and the runtime comparison is not like for like. The absence of a combiner also inflates shuffle volume for MapReduce.
2. **Uncached count in `clean()`.** The function counts the raw rows and subsequently writes the cleaned data without caching, so the input is read and parsed more than once. Measured Spark runtimes will include this overhead unless it is fixed.
3. **No YARN in the Compose file.** `infra/docker-compose.yml` defines no ResourceManager or NodeManager, so Hadoop MapReduce cannot run as a YARN application in this stack; jobs would fall back to the local runner, which does not exercise distributed execution. This weakens any claim about cluster-scale MapReduce behaviour [verify against the final compose file].
4. **Single DataNode.** With one DataNode the HDFS replication factor is effectively 1, so the stack demonstrates neither fault tolerance nor data-locality benefits, and storage results should not be generalized to a replicated production cluster.
5. **Cassandra loader.** The serving loader creates its keyspace with `SimpleStrategy` and replication factor 1, and inserts rows one at a time. This is adequate for a demonstration but is not a production-grade replication strategy, and the insert path is not representative of bulk-load performance; batching or the Spark Cassandra connector would be needed for a throughput claim.
6. **Possible schema index error.** `pipeline/schema.py` maps `Actor1CountryCode` to column 6 and `Actor2CountryCode` to column 16. From our reading of the GDELT 1.0 event layout, Actor1Name appears at index 6 and the country code at index 7, and likewise 17 for Actor 2 [verify against the official codebook]. The headline analysis uses `ActionGeo_CountryCode` (index 51), which is not affected, but any analysis based on actor country would be wrong until corrected. The file's own TODO notes that the column list has not yet been confirmed.
7. **Untested infrastructure.** The Docker images and service configuration (HDFS, Hive, Kafka, Cassandra, Spark and Streamlit) have not been run end to end at the time of writing. Statements about the architecture describe design intent, not demonstrated behaviour, until verified.
8. **Runtime version mismatch.** The development environment uses Java 23, while Spark 3.5 officially supports earlier long-term-support Java versions (8, 11 and 17) [verify]. Running on an unsupported JVM may cause failures or behavioural differences, and the container image should pin a supported Java version.

### 8.2 Threats to validity

**Construct validity.** The measured quantity is automatically coded news reporting, which is only a proxy for protest, conflict and cooperation. The grouping of CAMEO root codes into three categories (14 for protest; 15 to 20 for conflict and force; 03 to 08 for cooperation) is a design choice, and results may change under other groupings. The remaining roots fall into "other" and are excluded from the group shares but included in `total_events`.

**Internal validity.** Normalization by total volume reduces but does not eliminate the coverage confound. Observed associations may be driven by unobserved factors, and no causal identification is attempted. Duplicate and near-duplicate reports remain, and changes in GDELT's own sources or coding between periods could create artificial breaks.

**External validity.** The results apply to the selected date span and to the source mix of GDELT 1.0; they need not generalize to other periods, to GDELT 2.0, or to other event datasets. Findings from a small number of countries should not be extrapolated to all.

**Statistical validity.** A single chronological split gives one estimate of out-of-sample error and may be sensitive to the cutoff date and to unusual events in the test window. Rolling-origin evaluation would be more informative if time permits. Time series are autocorrelated, so naive significance tests would overstate confidence. Hyperparameter choices must not use test data.

**Benchmark validity.** Runtimes on a single laptop or a containerized single-node setup do not predict performance on a real cluster. Container resource limits, background load, disk caching and the small scale may dominate the results. For this reason we report relative behaviour under controlled conditions, with repetition, and avoid absolute performance claims.

## 9. Conclusion

This project asks how reported protest, conflict and cooperation change across countries and months in a real slice of the GDELT 1.0 daily event archive, and builds a pipeline across HDFS, Hadoop MapReduce, Spark, Hive, Kafka, Cassandra and Streamlit to answer it. The quality discussion establishes the interpretive boundary: GDELT records reported events, subject to coverage bias, translation and coding error and duplication, and raw counts are confounded by news volume. Normalizing category counts by total volume, using lagged features, and evaluating forecasts on a chronological holdout against a persistence baseline are the principal methodological safeguards. The evaluation plan specifies what will be measured, how MapReduce and Spark are to be compared under equal semantics, how scaling and caching will be examined, and how model error will be reported overall and per country. The limitations section records implementation gaps that must be resolved before any measurement is credited. At the time of writing, no benchmark or model result has been produced, so the report makes no performance or accuracy claim; all quantitative cells are marked TBD pending measured runs. The work is exploratory and descriptive, and its outputs must not be read as ground truth about events or as causal evidence about policy.

## 10. References

Armbrust, M., Das, T., Torres, J., Yavuz, B., Zhu, S., Xin, R., Ghodsi, A., Stoica, I. and Zaharia, M. (2018) 'Structured Streaming: A declarative API for real-time applications in Apache Spark', *Proceedings of the 2018 International Conference on Management of Data (SIGMOD)* [verify pages].

Armbrust, M., Xin, R. S., Lian, C., Huai, Y., Liu, D., Bradley, J. K., Meng, X., Kaftan, T., Franklin, M. J., Ghodsi, A. and Zaharia, M. (2015) 'Spark SQL: Relational data processing in Spark', *Proceedings of the 2015 ACM SIGMOD International Conference on Management of Data*.

Brewer, E. A. (2000) 'Towards robust distributed systems', keynote at the ACM Symposium on Principles of Distributed Computing (PODC) [verify; the CAP conjecture]. See also Gilbert, S. and Lynch, N. (2002) 'Brewer's conjecture and the feasibility of consistent, available, partition-tolerant web services', *ACM SIGACT News*, 33(2) [verify pages].

Chang, F., Dean, J., Ghemawat, S., Hsieh, W. C., Wallach, D. A., Burrows, M., Chandra, T., Fikes, A. and Gruber, R. E. (2006) 'Bigtable: A distributed storage system for structured data', *Proceedings of the 7th USENIX Symposium on Operating Systems Design and Implementation (OSDI)*.

Dean, J. and Ghemawat, S. (2004) 'MapReduce: Simplified data processing on large clusters', *Proceedings of the 6th USENIX Symposium on Operating Systems Design and Implementation (OSDI)*.

DeCandia, G., Hastorun, D., Jampani, M., Kakulapati, G., Lakshman, A., Pilchin, A., Sivasubramanian, S., Vosshall, P. and Vogels, W. (2007) 'Dynamo: Amazon's highly available key-value store', *Proceedings of the 21st ACM Symposium on Operating Systems Principles (SOSP)*.

Ghemawat, S., Gobioff, H. and Leung, S.-T. (2003) 'The Google File System', *Proceedings of the 19th ACM Symposium on Operating Systems Principles (SOSP)*.

Kreps, J., Narkhede, N. and Rao, J. (2011) 'Kafka: A distributed messaging system for log processing', *Proceedings of the NetDB Workshop* [verify].

Lakshman, A. and Malik, P. (2010) 'Cassandra: A decentralized structured storage system', *ACM SIGOPS Operating Systems Review*, 44(2).

Leetaru, K. and Schrodt, P. A. (2013) 'GDELT: Global Data on Events, Location and Tone, 1979-2012', paper presented at the International Studies Association Annual Convention, San Francisco [verify].

Shvachko, K., Kuang, H., Radia, S. and Chansler, R. (2010) 'The Hadoop Distributed File System', *Proceedings of the 26th IEEE Symposium on Mass Storage Systems and Technologies (MSST)*.

Thusoo, A., Sarma, J. S., Jain, N., Shao, Z., Chakka, P., Anthony, S., Liu, H., Wyckoff, P. and Murthy, R. (2009) 'Hive: A warehousing solution over a map-reduce framework', *Proceedings of the VLDB Endowment*, 2(2).

Zaharia, M., Chowdhury, M., Franklin, M. J., Shenker, S. and Stoica, I. (2010) 'Spark: Cluster computing with working sets', *Proceedings of the 2nd USENIX Workshop on Hot Topics in Cloud Computing (HotCloud)*.

Zaharia, M., Chowdhury, M., Das, T., Dave, A., Ma, J., McCauley, M., Franklin, M. J., Shenker, S. and Stoica, I. (2012) 'Resilient distributed datasets: A fault-tolerant abstraction for in-memory cluster computing', *Proceedings of the 9th USENIX Symposium on Networked Systems Design and Implementation (NSDI)*.

### Official documentation and data sources

- Apache Hadoop: https://hadoop.apache.org/
- Apache Spark: https://spark.apache.org/
- Apache Hive: https://hive.apache.org/
- Apache Kafka: https://kafka.apache.org/
- Apache Cassandra: https://cassandra.apache.org/
- GDELT data and documentation: https://www.gdeltproject.org/data.html



---

