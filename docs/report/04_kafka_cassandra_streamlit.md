# 4. Streaming Ingestion, Serving Store and Presentation Layer: Kafka, Cassandra and Streamlit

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
- Sustained throughput (records per second) and micro-batch latency at several replay rates, with hardware recorded. One measurement so far: 1,169,468 replayed rows processed in 12 micro-batches in 31.5 s on a 4-core laptop.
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
2. **Row-by-row insertion.** The loader iterates over a DataFrame with `itertuples()` and executes one synchronous insert per row. It does use a prepared statement, which is correct, but each call waits for a round trip. For a table of country-month rows (40,419 place-day rows on the half-year slice) this is tolerable, but it does not scale and would be a poor demonstration of Cassandra's write path. Better options are asynchronous execution with a bounded number of in-flight requests (`execute_concurrent_with_args` in the Python driver), or writing from Spark with the Spark Cassandra Connector [verify version compatibility with Spark 3.5]. Logged multi-partition batches are *not* a performance fix, since they add coordinator overhead; batching is appropriate only for rows in the same partition.
3. **Dashboard does not yet read Cassandra.** The current `dashboard/app.py` reads the Parquet directory directly with pandas, and it plots `protest_share`, `conflict_share` and `cooperation_share`. The Cassandra table, by contrast, holds raw counts, not shares. For the Cassandra-backed dashboard to be consistent, either the shares must be added to the table or computed from `protest / total_events` at read time. Until the dashboard is switched to a Cassandra query, the report must describe Cassandra as a loaded serving store and not as the data source of the demonstrated dashboard.
4. **Untested infrastructure.** The Compose file is marked untested, and no health checks or schema bootstrap ordering exist. The loader connects immediately and will fail if Cassandra is still starting.
5. **Inflexible access path.** The model answers one query. A question such as "which countries had the highest protest count in a given month" would need a second table partitioned by month, or a Spark job over Parquet. This is an accepted cost of query-first modelling and should be stated as such.
6. **Eventual consistency at RF > 1** means a dashboard read immediately after a stream update might briefly see the earlier value at low consistency levels. At RF = 1 this issue does not arise, but only because there is no replication.

### 4.2.7 How success is measured

- **Correctness:** row count in Cassandra equals the Parquet row count, and a sample of countries matches the Hive query result exactly.
- **Load performance:** wall-clock time and rows per second of the current synchronous loader versus an asynchronous (or Spark-connector) loader, same data and hardware. Measured for the pipelined loader now in use: 40,419 rows in 7.14 s (5,664 rows/s); the original synchronous loader was not timed.
- **Read latency:** median and 95th-percentile latency of the single-partition query for the dashboard, repeated over many countries, compared with reading and filtering the Parquet files. Measured for Cassandra: median 2.23 ms, 95th percentile 3.74 ms over 200 reads; the Parquet comparison is not yet done.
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


