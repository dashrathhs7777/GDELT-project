# 3. Processing and Analysis Layer: Apache Spark and Apache Hive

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

The course requires a substantial real dataset processed by a repeatable distributed pipeline, not pre-aggregated chart data (`docs/project/history/BRAINSTORM.md`, "Required evidence"). GDELT 1.0 daily event files are tab-separated text with about 58 columns and no header; a multi-month slice contains very many records, whose actual count must be measured and reported rather than asserted (measured: 23,395,578 rows, 1.5 GB zipped, 9.2 GB as text, 1 January to 30 June 2024). Three properties of the problem motivate Spark. First, deduplication on `GLOBALEVENTID` and grouping by country and month are exactly the shuffle-based operations that a partitioned engine parallelises. Second, the same code path must scale from a pilot download to a larger slice, and the project must show what happens as input grows. Third, the stream-consuming component and the batch component can share the DataFrame API and the same Parquet schema, which reduces duplicated logic.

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

MLlib offers a DataFrame-based pipeline API (`Pipeline`, `VectorAssembler`, `LinearRegression`, `GBTRegressor`) in which feature transformers and estimators are composed and fitted on distributed data. For this project the intended model predicts a country's next-month protest, conflict or cooperation share from lagged shares, news volume and tone, trained on months before a cutoff and tested on later months, and compared with the persistence baseline by mean absolute error. The table is small, so MLlib is not required for performance. It would be justified only to keep the whole pipeline inside one engine, and the current plan is a pandas or scikit-learn model on the Parquet output. If MLlib is adopted, its linear regression and gradient-boosted trees would be the candidates; either would be a transparent choice relative to a neural network. Decided: the models run on the gold tables outside Spark, with scikit-learn (ridge, `models/baseline.py`) and LightGBM (M1, `models/m1_gbm.py`); the report does not claim "Spark ML" for them.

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

The Spark component is judged on: (i) correctness, meaning the raw count, post-deduplication count and per-country-month totals reconcile with an independent computation such as the MapReduce job output (differences TBD); (ii) wall-clock runtime of the Spark job versus the MapReduce job on the same slice, with the same number of workers; (iii) scaling behaviour as the slice grows (for example one month, three months, the full span), recording partitions, shuffle read and write volume from the Spark UI, and output Parquet size; (iv) the effect of adding `cache()` and of changing `spark.sql.shuffle.partitions` (for example 8, 64, 200); and (v) for streaming, end-to-end latency per micro-batch and absence of data loss after a deliberate restart. Measured so far: (i) 0 of 5,858 keys differ from the MapReduce output, and pandas matches on all 40,419 place-day rows; (ii) 87.5 s for Spark against 94.2 s for MapReduce on the same count. Items (iii) to (v) are not yet measured.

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



