# ADR-0003: Run the Hadoop stack from tarballs under the user's home, without Docker

- **Status:** Accepted (supersedes the 2026-11-05 log entry "Spark runs in a container")
- **Date:** 2026-11-11
- **Deciders:** project owner, Claude

## Context

The first plan was Docker Compose (`infra/docker-compose.yml`). Docker is not installed on the
laptop and needs root; the system Java (23) is too new for Spark 3.5.

## Decision drivers

- No root, no system changes; uninstall = delete one folder.
- Real Apache distributions (HDFS daemons, MapReduce, Kafka KRaft, Cassandra), not mocks.
- Fits in 7 GB RAM if services start one group at a time.

## Considered options

1. **Docker Compose**: reproducible, but unavailable without root.
2. **Cloud cluster (Dataproc / EMR)**: real multi-node, but costs money and needs accounts.
3. **Tarballs + one script**: JDK 17, Hadoop 3.4.2, Kafka 4.3.2, Cassandra 5.0.9, PySpark 4.0.1
   under `~/.local/share/gdelt-pulse`, controlled by `scripts/stack.sh`.

## Decision

Option 3. `scripts/stack.sh install|env|hdfs-start|kafka-start|cassandra-start|status|...`.

## Consequences

**Positive:** runs on the laptop today; about 2 GB of programs; same commands every time.
**Negative:** single node, replication 1, so HDFS shows the mechanics but not fault tolerance;
the Compose file is untested. Memory must be managed by hand (one heavy JVM group at a time).
