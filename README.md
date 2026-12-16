# Civilization Pulse (GDELT Global Event Analytics)

Big Data Analytics project. It takes two years of raw [GDELT 1.0](https://gdeltproject.org/data.html)
daily event files (713 files, 86.2 M rows, about 30 GB of text), processes them on the Hadoop
stack, and shows where and when the mix of news-reported protest, conflict and cooperation
departed from each country's own usual level.

![The interface: protest view, Kenya selected](docs/assets/img/interface.png)

## What it uses

| Layer | Tools |
| --- | --- |
| Storage | HDFS (raw → silver → gold, Parquet) |
| Batch | Hadoop MapReduce (Streaming), Apache Spark, Hive |
| Speed | Kafka (KRaft) → Spark Structured Streaming |
| Serving | Cassandra, FastAPI + DuckDB web interface |
| Analytics | LightGBM and Spark MLlib models, rolling-origin evaluation, 2026 forward test |

```mermaid
flowchart LR
    G[GDELT files] --> H[(HDFS)] --> MR[MapReduce] & SP[Spark] --> GOLD[(Gold tables)]
    GOLD --> HIVE[Hive] & UI[Interface] & ML[Models: LightGBM + MLlib]
    G2[GDELT 15-min feed] --> K[[Kafka]] --> SS[Spark Streaming] --> C[(Cassandra)] --> UI
```

## Documentation

Everything is in **[`docs/`](docs/README.md)**:

- **Present it:** [`docs/how-to/give-the-demo.md`](docs/how-to/give-the-demo.md) ·
  [`docs/explanation/architecture.md`](docs/explanation/architecture.md)
- **Pictures:** [`docs/diagrams/`](docs/diagrams/README.md) (C4 context, containers, batch, streaming, data model, models)
- **Why it is built this way:** [`docs/adr/`](docs/adr/README.md) (15 architecture decision records)
- **Run it:** [`docs/tutorials/run-the-pipeline.md`](docs/tutorials/run-the-pipeline.md) ·
  all commands in [`docs/reference/commands.md`](docs/reference/commands.md)
- **Results:** [`docs/results/`](docs/README.md#results-generated-by-scripts)
- **Current status:** [`docs/project/STATUS.md`](docs/project/STATUS.md)

## Quick start

```bash
scripts/stack.sh install && source scripts/stack.sh env       # no Docker, no root
python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
python scripts/pilot_download.py --start 2024-06-24 --days 7 && python scripts/stage.py
python scripts/run_pipeline.py                                 # local mode; HDFS mode in the tutorial
python scripts/build_analytics.py
python -m uvicorn app.server:app --port 8000                   # http://localhost:8000
```

Tests: `python -m pytest` (34 tests, no JVM services needed; CI on every push).

## Layout

| Path | Purpose |
| --- | --- |
| `src/gdelt_pulse/` | ingest, pipeline (rules, Spark batch and streaming, pandas oracle), mapreduce, analytics, models (LightGBM, MLlib), serving, reference data |
| `scripts/` | Entry points; `stack.sh` for the local services |
| `app/` | Read API and web interface (`/`, `/eda`, `/pipeline`) |
| `docs/` | All documentation, results and reports |
| `tests/` | pytest suite |
| `dashboard/`, `infra/` | Earlier Streamlit dashboard; untested Docker Compose starter |
| `data/` | `raw`, `staged`, `processed`, `external`, `extension_2026` (git-ignored) |

## Reading the results

GDELT counts events as *reported* in news and coded by software. Every figure is a share of a
place's own reported events compared with that place's usual level, so heavy coverage is not
mistaken for heavy conflict. Limits: [`docs/explanation/interface-design.md`](docs/explanation/interface-design.md).
