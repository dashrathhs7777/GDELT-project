# Status — 25 Nov 2026

## Waiting on you

1. ~~Download the 2-year slice~~ **Done 25 Nov** (plan 1.1): 713 of 731 days, 5.2 GB zipped, all staged as .gz.
   The 18 missing days (14 Jun to 1 Jul 2025) are a GDELT outage, not our failure. **Next is plan 1.2:**
   load the staged files into HDFS and rerun the pipeline. This needs your Linux/WSL setup, as on 11 Nov.
2. **Decisions** (write answers in `INBOX.md`): final date span (proposed: 2 years) · course
   rubric (which tools are mandatory, is a multi-node run expected?) · deadline · team size.
3. **Push to GitHub** so CI runs (`git push`; nothing is committed yet: review `git status` first).
4. Optional: a free ACLED account (for validation, plan 5.5) and cloud credits (plan phase 4).

## What works (all on 6 months: 182 files, 23.4 M rows)

| Component | Evidence |
| --- | --- |
| HDFS, MapReduce (1- and 2-stage, near-duplicate mode), Spark, Hive | `reports/benchmarks.md`, `reports/findings.md`; MapReduce = Spark on 5,858 keys |
| Kafka replay + live 15-min feed → Structured Streaming → Cassandra | replay matches batch exactly; live feed tested offline only |
| Near-duplicates (research-backed) | 13.2% of records; 20–24% for over-covered crises vs 5–9% for e.g. Ghana, Kenya (`reports/near_duplicates.md`) |
| Attention atlas | `reports/attention.md`; "Coverage for its size" on each place in the interface |
| M1 model vs baselines | does not beat the place's own median on 26 weeks (`reports/m1_model.md`) |
| Tests | 34 pass (Spark tests need Java 17+; skipped without it); `ruff` clean; CI file ready |

## Changed this session

Code review fixes (one source of cleaning rules for Spark, stream dedupe, safer downloads,
API input limits, installable package), research (`RESEARCH.md`), near-duplicate analysis
in Spark + MapReduce + pandas, GDELT 2.0 live feed, this folder, `DEMO.md`, `PLAN.md`.
Detail: `log/2026-11-24.md`.

## Next (Claude, unless you redirect in INBOX)

Plan 3.1 (scaling-experiment harness), then 2.2 (live alerts), then 5.1 (distinct-events
toggle in the interface).
