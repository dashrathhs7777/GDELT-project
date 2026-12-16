# ADR-0004: Re-compress GDELT zips to gzip before loading into HDFS

- **Status:** Accepted
- **Date:** 2026-11-11

## Context

GDELT ships each day as a `.zip`. Hadoop input formats and Spark read gzip natively but not zip.

## Considered options

1. **Unzip to plain text in HDFS**: splittable, but about 6x the space (about 30 GB).
2. **Custom zip input format**: extra Java code to maintain.
3. **Stage to `.gz`** (`scripts/stage.py`): one day about 8 MB, fits one 128 MB block.

## Decision

Keep the original zips untouched in `data/raw` (provenance), stage `.gz` copies in
`data/staged`, and put those in HDFS `/gdelt/raw`.

## Consequences

**Positive:** native reading everywhere; one file = one block = one map task.
**Negative:** gzip is not splittable (fine at 8 MB a file); data is stored twice on disk
(5.2 GB raw + 5.4 GB staged) plus once in HDFS.
