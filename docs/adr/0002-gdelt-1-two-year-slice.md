# ADR-0002: Use GDELT 1.0 daily event files, 1 Jan 2024 to 31 Dec 2025

- **Status:** Accepted
- **Date:** 2026-11-25 (pilot slice of 6 months decided 2026-11-11, widened here)
- **Deciders:** project owner, Claude

## Context

The course needs a real, large, messy dataset processed by a distributed pipeline. GDELT codes
world news into events (who did what to whom, where, when): about 120,000 rows a day, 58
columns. Models need at least 104 weeks per place to have a usual level plus a test period.
The laptop has 7 GB RAM and about 100 GB free disk per partition.

## Decision drivers

- Enough weeks for weekly deviation scores and rolling-origin model tests.
- Fits one laptop end to end (download, HDFS, Spark) in about an hour of processing.
- One consistent coding pipeline across the whole series.

## Considered options

1. **6 months (Jan to Jun 2024)**: 23.4 M rows; too few weeks for M1/M2.
2. **2 years from GDELT 1.0 daily files**: 713 files, 86.2 M rows, 5.4 GB gzip.
3. **GDELT 2.0 (15-minute files)**: richer, but 96 files a day and a different coding pipeline.
4. **Fill the June 2025 outage from GDELT 2.0**: tested; 2.0 has the same outage.

## Decision

Use GDELT 1.0 daily exports for 2024-01-01 to 2025-12-31. The 18 days 14 Jun to 1 Jul 2025 do
not exist at the source and are reported as a gap, not filled. GDELT 2.0 is used only for the
live 15-minute feed (ADR-0007).

## Consequences

**Positive:** 104 weeks per place; 86,241,542 raw rows (about 30 GB of text) is real volume
for one machine; one coding pipeline across the series.
**Negative:** an 18-day hole in mid-2025; 2026 data exists but is kept apart (ADR-0014).

## Links

Download: `scripts/pilot_download.py`, manifest `data/raw/manifest.csv`. Evidence:
`docs/results/benchmarks.md` (funnel).
