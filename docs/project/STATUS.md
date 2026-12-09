# Status — 9 Dec 2026 (evening)

## Waiting on you

0. **Windows partition has NTFS errors** (Linux marks it dirty and refuses to write; this is why
   it kept unmounting). Boot Windows, run `chkdsk /f` on that drive, shut down fully. Until then
   it is mounted read-only. Code and docs now live in `~/dev/gdelt-pulse` (Ubuntu); the data
   stays on the Windows partition. See `docs/how-to/troubleshooting.md`.
1. **Push to GitHub** (plan 1.4). GitHub still has only the initial commit; all later commits are
   local only. Run `! gh auth login` in Claude Code (GitHub.com → HTTPS → authenticate Git →
   browser), then ask Claude to push. Until then the SSD is the only copy.
2. **Should 2026 join the main results?** 2026 (1 Jan to 30 Nov, 334 days) is downloaded and staged
   in `data/extension_2026/`, kept apart on purpose: merging it changes every number in the reports,
   pages and demo script. Used so far only for the forward test of the models. Options in `INBOX.md`.
3. **Decisions** still open in `INBOX.md`: course rubric (mandatory tools, multi-node?), deadline,
   team size.
4. Optional: free ACLED account (validate the early-warning alarms, plan 5.5), cloud credits (phase 4).

## Done 9 Dec (evening)

| Item | Result | Where |
| --- | --- | --- |
| Spark MLlib training on HDFS | M1 + M2 trained by MLlib pipelines from `/gdelt/ml/panel`; 6 models saved in `/gdelt/models`; MLlib GBT beats baselines for conflict and cooperation, trails LightGBM slightly | `docs/results/mllib.md`, ADR-0013 |
| Documentation reorganised | All docs in `docs/` (Diátaxis): tutorial, how-tos, reference, explanation, 15 ADRs, 8 Mermaid diagrams (+ SVG) | `docs/README.md` |
| Safe copy | Repository cloned to `~/dev/gdelt-pulse` (ext4) after the NTFS errors | |

## Done overnight (8–9 Dec)

| Item | Result | Where |
| --- | --- | --- |
| Scaling experiment (plan 3.1, Spark part) | Linear: about 60 s per GB from 1 to 24 months; 1/2/4 cores = 1.00x/1.39x/1.57x; plain files about 11% faster than HDFS on one machine | `docs/results/scaling.md`, "Does it scale?" on `/pipeline` |
| Stream on 2-year data | 8 days of Jul 2025 replayed (960,005 rows, about 16k msg/s); 10 micro-batches, 34 s; 7 Jul complete: **223 places x 4 counts, 0 cells differ** from batch | `data/processed/stream_check.json` |
| Cassandra on 2-year data | 158,144 place-days in 20 s; one place (730 days) read in 4.7 ms median, 8.0 ms p95 | `data/processed/cassandra_check.json` |
| M2 early-warning model (new) | Spikes caught 6–9x better than chance; trees (settings chosen on earlier weeks) do **not** beat the "already rising" alarm | `docs/results/m2_warning.md` |
| More data: 2026 | 334 days, 2.1 GB zipped, 32.6 M kept events, aggregated with the pandas pipeline | `data/extension_2026/` |
| Forward test on 2026 | M1 frozen on 31 Dec 2025 **beats every baseline on 47 unseen weeks** (conflict/cooperation p < 1e-11, protest p = 0.046); M2 ranking unchanged | `docs/results/forward_test_2026.md` |
| Outage fill attempt | GDELT 2.0 15-minute files have the same gap (about 14 Jun 18:00 to 2 Jul 06:00 UTC 2025): not recoverable | this file |
| Interface | `/pipeline` shows scaling, stream check, both models, 2026 test; `/eda` added (raw-data EDA) | `app/` |
| Tests | 34 pass; fixed: Spark tests failed when `stack.sh env` was sourced and HDFS was stopped | `tests/conftest.py` |
| Docs | `docs/explanation/architecture.md`, `docs/how-to/give-the-demo.md` updated with all numbers above | |

Plan 3.1 also ran MapReduce and pandas at every size: the three engines stay within about 10% of
each other from 1 to 24 months (`docs/results/scaling.md` §4). Not done: 3 repeats per point (single
runs only). Machine state left: HDFS, Kafka, Cassandra stopped; web server running on port 8000.

## What works (two years: 713 files, 86.2 M rows)

| Component | Evidence |
| --- | --- |
| HDFS, MapReduce, Spark, Hive | `docs/results/benchmarks.md`, `docs/results/findings.md`; MapReduce = Spark on 22,632 keys |
| Kafka replay + live 15-min feed → Structured Streaming → Cassandra | complete day matches batch exactly (above) |
| Near-duplicates | 13.0% of records (`docs/results/near_duplicates.md`) |
| Attention atlas | `docs/results/attention.md` |
| M1, M2, forward test | above |
| Interface | `/` findings, `/eda` raw data, `/pipeline` how it works |

## Next (Claude, unless you redirect in INBOX)

Push once logged in; then plan 2.2 (live alerts), using M2's finding that the useful alarm is
"rising last week", and 5.1 (distinct-events toggle).
