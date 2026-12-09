# ADR-0008: Cassandra as serving store, partition key country, clustering key date

- **Status:** Accepted
- **Date:** 2026-11-24

## Context

The serving question is "all days for one place", asked many times with low latency, while the
stream writes constantly. The course syllabus lists HBase and Cassandra.

## Considered options

1. **HBase**: needs HDFS plus ZooKeeper running at serve time; heavier on 7 GB.
2. **Relational DB (PostgreSQL)**: fine at this size, but not a distributed big-data store.
3. **Cassandra**: write-optimised, single JVM, query-first table design.

## Decision

Cassandra 5, keyspace `gdelt`, tables `country_day`, `country_day_stream`, `country_day_live`,
each `PRIMARY KEY ((country), date)` with dates ascending.

## Consequences

**Positive:** one place = one partition read: 730 days in 4.7 ms median (p95 8.0 ms);
158,144 rows loaded in 20 s.
**Negative:** queries across places (e.g. "worst week worldwide") need a different table or
the batch layer; about 1 GB RAM while running.
