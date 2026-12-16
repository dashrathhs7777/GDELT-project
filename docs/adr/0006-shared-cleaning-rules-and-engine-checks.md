# ADR-0006: One set of cleaning rules for every engine, verified key by key

- **Status:** Accepted
- **Date:** 2026-11-06 (7-day rule), 2026-11-11 (cross-engine checks)

## Context

Daily files contain late reports dated years back (seen: 2014), which create fake low-volume
history. The project runs the same aggregation in MapReduce, Spark, Spark Streaming and pandas;
if their rules drift, their numbers disagree and nobody can say which is right.

## Decision

One definition in `src/gdelt_pulse/pipeline/schema.py`, used by all engines:
1. drop repeated `GLOBALEVENTID`;
2. drop rows without a place (`ActionGeo_CountryCode`) or a valid date;
3. drop rows with `DATEADDED - SQLDATE > 7` days (`MAX_LAG_DAYS`).
Event groups by CAMEO root: 14 protest; 15 to 20 conflict; 03 to 08 cooperation; rest other.

The pandas aggregator is the **correctness oracle**, not the deliverable. Every engine's output
is compared cell by cell (`scripts/verify_engines.py`).

## Consequences

**Positive:** MapReduce vs Spark: 0 of 22,632 keys differ; pandas vs Spark: 0 of 158,144
place-days differ; stream vs batch on a complete day: 0 of 892 cells differ.
**Negative:** a rule change must be made once and rerun in all engines.
