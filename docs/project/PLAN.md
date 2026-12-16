# Plan: where the project goes from here

Updated 24 Nov 2026. Owner **You** = needs your machine, an account, or a decision.
Owner **Claude** = can be done from the build sandbox (no GDELT download, no JVM services
there beyond Spark in tests).

## Where it stands (phase 0, done)

Six components run end to end on six months of real data and are checked against each other:
HDFS, MapReduce (one- and two-stage), Spark batch, Hive, Kafka + Structured Streaming,
Cassandra, plus a read API and interface. Measured, tested (`python -m pytest`), documented
(`docs/results/`, `docs/`). What a reviewer would still call missing, in order of weight:

1. **No evidence of scaling.** Everything ran on one laptop; the three engines tie at ~90 s.
2. **No multi-node run.** Replication and fault tolerance are described, not shown.
3. **Kafka replays old days.** (The live 15-minute feed now exists in code, not yet run.)
4. **The model does not beat the baselines** on 26 weeks; 2 years are needed to decide.

The plan below closes them in that order of value for a Big Data Analytics course, while
keeping one clear story: *where did the world depart from its own normal, and can we trust it?*

---

## Phase 1: more data (this week) — mostly **You**

| # | Action | Owner | Done when |
| --- | --- | --- | --- |
| 1.1 | ~~Download 2024-01-01 to 2025-12-31~~ **done 25 Nov**: 713 of 731 days (GDELT outage 14 Jun to 1 Jul 2025), 5.2 GB, staged. Rerun `scripts/download_2years.bat` anytime: it fetches only what is missing | You | done |
| 1.2 | `python scripts/stage.py`, put into HDFS, rerun `run_pipeline.py`, `build_analytics.py`, `train_m1.py`, `near_duplicates.py` | You (Claude can drive it if you paste output) | **done 3 Dec**: `docs/results/` regenerated on 104 weeks |
| 1.3 | Answer the open decisions in `STATUS.md` (span, rubric, deadline, team size) | You | written in `INBOX.md` |
| 1.4 | Push to GitHub so CI runs | You | green tick on the repo |

## Phase 2: make the stream real and useful — **Claude** builds, **You** run

| # | Action | Owner |
| --- | --- | --- |
| 2.1 | Run the live feed for a day: `scripts/gdelt_live.py` + `run_stream.py --live`; record lag (event published → row in Cassandra) and throughput | You |
| 2.2 | Alerts table in Cassandra: when a place's live weekly share crosses its usual level by z > 3, write an alert row; show "live now" strip in the interface | Claude |
| 2.3 | Watchlist API (`/api/alerts?places=KE,IN`) — application A2 in `docs/explanation/proposal.md` | Claude |

Why: research shows the 15-minute GDELT 2.0 feed is what Kafka is for in this domain
(`docs/explanation/related-work.md` §2); alerts make it an application rather than a pipe.

## Phase 3: the scaling experiment — **Claude** writes the harness, **You** run it

| # | Action | Owner |
| --- | --- | --- |
| 3.1 | `scripts/scaling_experiment.py`: run the same count on 1, 3, 6, 12, 24 months × 1, 2, 4 cores, for MapReduce, Spark, pandas; 3 repeats each; write `docs/results/scaling.md` with a runtime chart. **Done 9 Dec** for Spark, MapReduce and pandas (`scripts/scaling_experiment.py`, single runs; repeats still open) | Claude |
| 3.2 | Run it overnight on the 2-year slice (**done 9 Dec**) | You |
| 3.3 | Interpret: where Spark overtakes, where pandas runs out of memory (it cannot dedupe across files) | Claude |

This is the single most valuable addition for the report: it turns "the engines agree" into
"and here is how each behaves as data grows".

## Phase 4: a real cluster for an afternoon — **You** (accounts), **Claude** (scripts)

| # | Action | Owner |
| --- | --- | --- |
| 4.1 | Choose: Docker Compose on one bigger machine, or 3 small cloud VMs (free credits) | You |
| 4.2 | Scripts for 3 nodes: HDFS replication 3, YARN instead of LocalJobRunner, Kafka 3 brokers, Cassandra RF 3 | Claude |
| 4.3 | Fault demo: kill one DataNode / one Cassandra node mid-job; the job and reads still succeed. Record it (screen capture) | You |

## Phase 5: analytics that answer the question better — **Claude**

| # | Action |
| --- | --- |
| 5.1 | Interface toggle: records vs **distinct events** (near-duplicates collapsed, `docs/results/near_duplicates.md`) |
| 5.2 | M1 on 2 years; then the early-warning classifier from the proposal: "next week is unusual" with precision at a fixed alert budget (EMBERS-style evaluation, `docs/explanation/related-work.md` §5) |
| 5.3 | M2: hierarchical usual levels, so small places get an honest uncertainty band instead of the 1,000-event cut-off |
| 5.4 | Relations tracker (A3): two countries, their Goldstein history, turning points (needs 2 years) |
| 5.5 | ACLED check (needs your free ACLED account): weekly protest counts vs GDELT distinct events, by country |

## Phase 6: hand-in — **You** + **Claude**

| # | Action |
| --- | --- |
| 6.1 | Regenerate the PDF guide and `docs/report/` from the final numbers |
| 6.2 | Slides from `docs/how-to/give-the-demo.md` (Claude can make the deck) |
| 6.3 | Record a 5-minute demo video as the fallback |
| 6.4 | Dry run of `docs/how-to/give-the-demo.md` on the presenting laptop, timed |

## What we are deliberately not doing

- Neural forecasters and knowledge-graph models (M3, M4): research-grade, GPU, weeks of work,
  and only worth it if M1 finds signal.
- Replacing Hive with a separate HiveServer2 process: Spark's Hive support covers the course need.
- Paid APIs (LLM summaries of anomalies): possible later (M5), your call.

## If time is short

Do 1.1–1.2, 3.1–3.2 and 6.x. That alone gives: 2 years of data, a scaling chart, the model
verdict, and a rehearsed demo.
