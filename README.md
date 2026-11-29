# Civilization Pulse (GDELT Global Event Analytics)

Big Data Analytics project. It takes the raw [GDELT 1.0](https://gdeltproject.org/data.html)
daily event files, cleans and aggregates them with Hadoop MapReduce and Spark, and shows where
and when the mix of news-reported protest, conflict and cooperation departed from each
country's own usual level.

- **Start here if you are working on it:** `collab/` (status, plan, demo script, research notes)
- What was measured: `reports/benchmarks.md` and `reports/findings.md`
- First model against baselines: `reports/m1_model.md`; coverage per person by place: `reports/attention.md`;
  near-duplicate events (the same event coded once per article): `reports/near_duplicates.md`
- What could come next, including model training: `docs/PROPOSAL.md`
- Why the interface looks the way it does: `docs/DESIGN.md`
- Course report drafts: `docs/report/`, textbook-style guide: `reports/Civilization_Pulse_Project_Guide.pdf`
  (the guide describes the 3-day pilot, before the work listed here)

![The interface: protest view, Kenya selected](docs/img/interface.png)

## Data flow

```
GDELT daily .zip ──download──> data/raw            (untouched, with manifest.csv)
                 ──stage─────> data/staged/*.gz    (Hadoop and Spark cannot read .zip)
                 ──put───────> HDFS /gdelt/raw
HDFS raw ──MapReduce (Hadoop Streaming)──> /gdelt/mr/country_month_group ─┐ compared
HDFS raw ──Spark batch──> /gdelt/silver/events  (Parquet, by month)       ─┘ key by key
                       └> /gdelt/gold/{country_day, country_month, dyad_month, root_month, top_events}
gold ──Hive external tables──> HiveQL findings (reports/findings.md)
gold ──pandas──> country_week (robust weekly deviation scores) + forecasting check
gold ──Cassandra──> gdelt.country_day          (partition = country, clustering = date)
staged ──Kafka replay──> Spark Structured Streaming ──> Cassandra gdelt.country_day_stream
gold (local Parquet copy) ──DuckDB + FastAPI──> the interface (app/)
country_week + World Bank population/GDP + borders ──> M1 model (LightGBM) and attention atlas
```

## Run it

Linux or WSL. No Docker and no root needed; the JVM tools are unpacked under
`~/.local/share/gdelt-pulse` (about 2 GB).

```bash
scripts/stack.sh install                      # JDK 17, Hadoop 3.4.2, Kafka 4.3.2, Cassandra 5.0.9
python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt   # Python 3.10 to 3.12
source scripts/stack.sh env                   # puts java, hdfs, hadoop, kafka on PATH

python scripts/pilot_download.py --start 2024-01-01 --days 182   # 1.5 GB, resumable
# or the proposed 2-year slice (about 6 GB): --start 2024-01-01 --end 2025-12-31
python scripts/fetch_context.py                                  # population, GDP, codes, borders (2 MB)
python scripts/stage.py                                          # zip -> gz
scripts/stack.sh hdfs-start
hdfs dfs -mkdir -p /gdelt/raw && hdfs dfs -put data/staged/*.gz /gdelt/raw/

python scripts/run_pipeline.py --raw 'hdfs://localhost:9000/gdelt/raw/*.gz' --warehouse hdfs://localhost:9000/gdelt
scripts/run_mapreduce.sh                      # the same count with Hadoop Streaming
python scripts/verify_engines.py              # MapReduce vs Spark, key by key
python scripts/hive_tables.py                 # Hive tables + reports/findings.md
scripts/run_mapreduce_dedupe.sh               # two-stage variant that drops repeated event IDs
python scripts/verify_engines.py hdfs://localhost:9000/gdelt country_month_group_dedup
python scripts/build_analytics.py             # weekly deviation scores, forecasting check, attention atlas
python scripts/train_m1.py                    # M1 vs baselines -> reports/m1_model.md
python scripts/near_duplicates.py             # near-duplicate share -> reports/near_duplicates.md
python scripts/make_benchmarks.py             # reports/benchmarks.md

python -m uvicorn app.server:app --port 8000  # the interface: http://localhost:8000
```

Without HDFS, `python scripts/run_pipeline.py` alone reads `data/staged` and writes
`data/warehouse` on the local disk; everything after it works the same.

Optional serving and streaming steps (stop HDFS first on a small machine):

```bash
scripts/stack.sh cassandra-start && PYTHONPATH=src python -m gdelt_pulse.serving.cassandra_load
scripts/stack.sh kafka-start
python scripts/kafka_replay.py --days 20240401 20240402
python scripts/run_stream.py

# live instead of replay: GDELT 2.0 publishes a file every 15 minutes
python scripts/gdelt_live.py                 # poller -> Kafka (needs network to data.gdeltproject.org)
python scripts/run_stream.py --live          # keeps running -> Cassandra gdelt.country_day_live
```

Tests: `python -m pytest` (no JVM needed). CI runs them on every push (`.github/workflows/tests.yml`).

## Layout

| Path | Purpose |
| --- | --- |
| `src/gdelt_pulse/ingest` | Download with provenance log; zip to gzip staging |
| `src/gdelt_pulse/pipeline` | Schema and rules, Spark batch job, Spark streaming job, pandas oracle, engine check |
| `src/gdelt_pulse/mapreduce` | Hadoop Streaming mapper and reducer; two-stage dedupe mapper and reducer |
| `src/gdelt_pulse/analytics` | Weekly deviation scores; attention atlas |
| `src/gdelt_pulse/models` | Baselines, ridge, and M1 (gradient-boosted trees, rolling origin) |
| `src/gdelt_pulse/serving` | Cassandra loader |
| `src/gdelt_pulse/reference` | GDELT country code lookups (FIPS places, CAMEO actors); outside context (ISO codes, population, GDP, borders) |
| `app/` | Read API (DuckDB over gold Parquet) and the interface |
| `dashboard/` | Earlier Streamlit dashboard; still runs on `data/processed/country_day.parquet` |
| `scripts/` | Entry points, `stack.sh` for the local services |
| `infra/` | Docker Compose starter (untested; superseded by `scripts/stack.sh` for now) |
| `data/` | `raw`, `staged`, `processed` (gold copies the app reads), `external` (context datasets); all gitignored |
| `reports/`, `docs/`, `conversations/` | Results, proposal, design notes, decision log |

## Reading the results

GDELT counts events as *reported* in news and coded by software. Every figure in the
interface is a share of a place's own reported events, compared with that place's own usual
level, so that heavy coverage is not mistaken for heavy conflict. See the limits listed at
the bottom of the interface and in `docs/DESIGN.md`.
