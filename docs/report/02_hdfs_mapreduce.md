# Part 2. Distributed Storage and Batch Processing: HDFS and Hadoop MapReduce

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

The **small-files problem** follows from the in-memory metadata design. Each file, directory, and block is an object in NameNode heap memory (commonly cited as roughly 150 bytes per object [verify]); millions of tiny files exhaust NameNode memory and also create one map task per file, whose start-up overhead dominates. This is directly relevant to GDELT 1.0, which is published as one file per day: a multi-year slice yields thousands of modest files rather than a few large ones. The mitigation planned for this project is to keep the raw files as downloaded (for provenance) while the derived Parquet output is written as a small number of larger files; whether the raw per-day files need consolidation (for example into monthly concatenations) was decided by measurement: the half-year slice is 182 files of 4 to 9 MB zipped, each well under one 128 MB block after gzip re-compression, so each day is one split and no consolidation was needed at this size.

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

- Ingest integrity: the number of files, total bytes, and record count (`hdfs dfs -count`, `-du`, and a line count) match the downloaded source, with the real figures reported in the data-provenance section (working slice: 182 files, 23,395,578 rows read).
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
| Input split | One split per HDFS block of the raw daily files; small per-day files may each yield a split | One split per daily .gz file: 182 map tasks on the half-year slice |
| Map | `mapper.py`: parse, filter, month derivation, group classification, emit count of 1 | Implemented; indices unverified |
| Combine | Local summation of identical `(country|month, group)` records before the shuffle | **Not configured** |
| Partition | Default hash partitioner on the first field (`country|month`) | Default; not customised |
| Shuffle and sort | Framework sorts by key (first field) and routes by hash | Framework-provided |
| Reduce | `reducer.py`: sum counts per `(key, group)` | Implemented; see correctness note |
| Output | Text lines `country|month, group, count` in an HDFS directory | `/gdelt/mr/country_month_group`; two-stage variant `/gdelt/mr/country_month_group_dedup` |

### 2.2.6 Current gaps, stated plainly

1. **No GLOBALEVENTID de-duplication.** The Spark pipeline de-duplicates on the GDELT event identifier (per the project plan), whereas the mapper counts every row. If the slice contains repeated event identifiers, the two jobs compute different totals. **Runtimes are therefore not comparable, and their outputs should not be treated as equivalent, until the two implementations share the same semantics** (same filters, same de-duplication, same grouping, including the treatment of the "other" group). The fix requires either a de-duplication pass (a prior MapReduce job keyed on event identifier, or emitting the identifier as key and counting each unique one once) or a decision to remove de-duplication from Spark for the comparison. Measured: the half-year slice has no repeated identifiers (23,395,578 rows before and after deduplication), and the one-stage job matches Spark on all 5,858 keys. A two-stage job now removes repeats explicitly (`scripts/run_mapreduce_dedupe.sh`): stage 1 keys on GLOBALEVENTID and keeps one record per ID, with a combiner that already drops repeats inside each map task; stage 2 is the original count. In a local simulation of the shuffle on a real day file, it gives the same counts as the one-stage job, and the same counts again when the file is fed in twice, so the semantics no longer depend on the data happening to be clean. It has not yet been timed on Hadoop.
2. **No combiner.** Every event produces one shuffled record. Because the reducer's output format equals its input format, it is a combiner candidate only if the sort key covers both key and group, since a combiner (like the reducer) assumes grouped input. This is related to the next point.
3. **Probable reducer-grouping defect.** In Streaming the default sort key is the first field only, so records of the same `country|month` but different groups can arrive interleaved. The reducer emits a row whenever `(key, group)` changes, so an interleaved stream would yield several partial rows for the same pair rather than one total. The likely remedy is to set `stream.num.map.output.key.fields=2` (with matching partitioner configuration so that all groups of a key reach the same reducer) or to concatenate group into the key in the mapper. This has been identified by code inspection and not yet tested [verify].
4. **No YARN.** `infra/docker-compose.yml` defines no ResourceManager or NodeManager. As written, a MapReduce job could run only with the local job runner, which executes in a single JVM and does not exercise distributed scheduling, containers, or shuffle across nodes. Runtimes measured this way are not representative of a YARN cluster and must be labelled accordingly. Adding `resourcemanager` and `nodemanager` services (and the MapReduce framework configuration in `hadoop.env`) is required before cluster-mode timings are reported.
5. **Unverified column indices and the "other" group.** Output includes an "other" group that the analysis may not need; including it enlarges output but permits normalisation by total volume, which the project plan requires.

### 2.2.7 Alternatives considered and rejected

- **Java MapReduce.** Faster (no per-record process pipe) and gives full access to combiners, custom partitioners, and counters. Rejected for team skills and iteration speed; Streaming with Python makes the code readable and shares parsing logic with the rest of the Python codebase. The performance penalty is a stated limitation of the comparison.
- **Hive or Pig alone.** A `GROUP BY` query would be shorter, but Hive on this stack would compile to MapReduce or Tez, hiding the programming model the course wants demonstrated.
- **Spark only.** Rejected because it removes the baseline needed for the runtime comparison.

### 2.2.8 Limitations and trade-offs

Streaming incurs process start-up and text parsing overhead per task; disk-based intermediate data and full HDFS round-trips make MapReduce slower than Spark for multi-stage work, though for one single-pass count the gap may be modest and was measured on this slice at 94.2 s for MapReduce against 87.5 s for Spark doing the same count, single runs on one node. Python mappers lose type safety, and the one-file-per-day layout can produce many small map tasks. A single-node deployment cannot show scalability: results demonstrate correctness and relative single-host overhead, not cluster speed-up.

### 2.2.9 How success is measured

- **Correctness:** after aligning semantics, MapReduce output counts equal Spark output counts for every `(country, month, group)` key (full diff, expected zero differences), and totals reconcile with the input row count minus rejected and duplicate rows.
- **Data quality counters:** number of malformed rows skipped and duplicates removed, reported as Hadoop counters.
- **Performance:** wall-clock job time, number of map and reduce tasks, bytes shuffled with and without a combiner, and the same figures for Spark, each as the mean of repeated runs on identical input sizes (single runs so far: MapReduce 94.2 s, Spark 87.5 s; repeated runs and the scaling series are still to do).
- **Scaling behaviour:** runtime as the date slice grows, recorded for both engines.

## References

- Dean, J. and Ghemawat, S. (2004) 'MapReduce: Simplified data processing on large clusters', *Proceedings of the 6th Symposium on Operating Systems Design and Implementation (OSDI)*, pp. 137-150.
- Ghemawat, S., Gobioff, H. and Leung, S.-T. (2003) 'The Google File System', *Proceedings of the 19th ACM Symposium on Operating Systems Principles (SOSP)*, pp. 29-43.
- Shvachko, K., Kuang, H., Radia, S. and Chansler, R. (2010) 'The Hadoop Distributed File System', *Proceedings of the 26th IEEE Symposium on Mass Storage Systems and Technologies (MSST)*.
