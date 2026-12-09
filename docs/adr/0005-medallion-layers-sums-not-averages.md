# ADR-0005: Medallion layers in Spark; gold tables store sums, not averages

- **Status:** Accepted
- **Date:** 2026-11-11

## Context

The interface and models need country-day and coarser tables. Averages and shares cannot be
re-aggregated exactly (an average of averages is wrong); the first pilot also showed an
"India 100% protest" artifact from partial days before the first file.

## Decision

- **Raw** (`/gdelt/raw`): gzip text as downloaded.
- **Silver** (`/gdelt/silver/events`): parsed, cleaned events, Parquet, partitioned by month.
- **Gold** (`/gdelt/gold/*`): `country_day`, `country_month`, `dyad_month`, `root_month`,
  `top_events`. Counts and **sums** only (e.g. `sum_tone`); shares and means are computed at
  read time. Gold keeps only dates inside the span of the files; silver keeps everything.

## Consequences

**Positive:** any coarser grain (week, month, world) is an exact sum; Parquet lets readers load
only the columns they need; the interface loads a few MB instead of GBs.
**Negative:** every consumer must divide at read time; two copies (silver and gold) on HDFS.

## Links

`src/gdelt_pulse/pipeline/clean_aggregate.py` (`build_gold`), `scripts/run_pipeline.py`.
