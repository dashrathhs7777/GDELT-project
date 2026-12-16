# Commands reference

Every entry point, what it reads, what it writes. Run from the project root after
`source scripts/stack.sh env` and activating the Python environment
(`source ~/.local/share/gdelt-pulse/venv/bin/activate`).

## Services: `scripts/stack.sh`

| Command | Does | Memory while running |
| --- | --- | --- |
| `scripts/stack.sh install` | Downloads JDK 17, Hadoop 3.4.2, Kafka 4.3.2, Cassandra 5.0.9 into `~/.local/share/gdelt-pulse` | none |
| `source scripts/stack.sh env` | Puts `java`, `hdfs`, `hadoop`, `kafka-*` on PATH; sets `HADOOP_CONF_DIR`, `HDFS_URI` | none |
| `scripts/stack.sh hdfs-start` / `hdfs-stop` | NameNode + DataNode (web UI http://localhost:9870) | about 1 GB |
| `scripts/stack.sh kafka-start` / `kafka-stop` | One Kafka broker in KRaft mode, port 9092 | about 0.5 GB |
| `scripts/stack.sh cassandra-start` / `cassandra-stop` | One Cassandra node, port 9042 | about 1 GB |
| `scripts/stack.sh status` | Lists running JVM services | none |

## Ingest

| Command | Reads | Writes |
| --- | --- | --- |
| `python scripts/pilot_download.py --start 2024-01-01 --end 2025-12-31 [--workers 6]` | GDELT 1.0 site | `data/raw/*.export.CSV.zip`, `data/raw/manifest.csv` (resumable, CRC-checked) |
| `python scripts/fetch_context.py` | GitHub mirrors of World Bank / ISO tables | `data/external/` (population, GDP, codes, borders) |
| `python scripts/stage.py` | `data/raw` | `data/staged/*.gz` |
| `hdfs dfs -put data/staged/*.gz /gdelt/raw/` | `data/staged` | HDFS `/gdelt/raw` |

## Batch processing

| Command | Reads | Writes | Time (2 years) |
| --- | --- | --- | --- |
| `python scripts/run_pipeline.py --raw 'hdfs://localhost:9000/gdelt/raw/*.gz' --warehouse hdfs://localhost:9000/gdelt` | HDFS raw | `/gdelt/silver/events`, `/gdelt/gold/*`, copies in `data/processed/` | about 56 min |
| `python scripts/run_pipeline.py` (no flags) | `data/staged` | `data/warehouse` on local disk | similar |
| `scripts/run_mapreduce.sh` | HDFS raw | `/gdelt/mr/country_month_group` | 4.8 min |
| `scripts/run_mapreduce_dedupe.sh` | HDFS raw | `/gdelt/mr/country_month_group_dedup` | |
| `python scripts/verify_engines.py [warehouse] [mr_output]` | MapReduce + Spark output | `data/processed/engine_check.json` | |
| `python scripts/local_aggregate.py` | `data/staged` | `data/processed/country_day_pandas.parquet` (oracle) | 6.6 min |
| `python scripts/hive_tables.py` | HDFS gold | Hive tables, `docs/results/findings.md` | |
| `python scripts/build_analytics.py` | `data/processed/country_day.parquet` | `country_week.parquet`, `docs/results/attention.md` | |
| `python scripts/near_duplicates.py` | `data/staged` | `docs/results/near_duplicates.md` | |
| `python scripts/make_benchmarks.py` | `data/processed/*.json` | `docs/results/benchmarks.md` | |
| `python scripts/scaling_experiment.py [--report]` | HDFS / staged | `data/processed/scaling.json`, `docs/results/scaling.md` | about 1 h |

## Streaming

| Command | Does |
| --- | --- |
| `python scripts/kafka_replay.py --days 20250707 20250708 [--topic gdelt.events]` | Replays staged days into Kafka, one message per row |
| `python scripts/gdelt_live.py [--every 60] [--once]` | Polls GDELT 2.0's 15-minute feed into Kafka |
| `python scripts/run_stream.py` | Replay mode: process the topic into Cassandra `country_day_stream`, compare with batch, stop |
| `python scripts/run_stream.py --live` | Keeps running into `country_day_live` |
| `PYTHONPATH=src python -m gdelt_pulse.serving.cassandra_load` | Loads batch `country_day` into Cassandra |

## Models

| Command | Writes |
| --- | --- |
| `python scripts/train_m1.py [--no-context] [--test-weeks 25]` | `data/processed/m1_eval.json`, `docs/results/m1_model.md` |
| `python scripts/train_m2.py` | `m2_eval.json`, `m2_predictions.parquet`, `docs/results/m2_warning.md` |
| `python scripts/forward_test_2026.py` | `forward_2026.json`, `docs/results/forward_test_2026.md` |
| `python scripts/train_mllib.py [--task m1\|m2\|both] [--refit-every 5]` | HDFS `/gdelt/ml/*`, `/gdelt/models/*`; `mllib_eval.json`, `docs/results/mllib.md` (needs HDFS) |

## Interface and inspection

| Command | Does |
| --- | --- |
| `python -m uvicorn app.server:app --port 8000` | Web interface: `/`, `/eda`, `/pipeline` (see `api.md`) |
| `python scripts/eda_day.py 20240625 [--sample 1000]` | Column-by-column EDA of one raw day; sample CSV in `data/interim/` |
| `streamlit run dashboard/app.py` | Older Streamlit dashboard |
| `python -m pytest` | 34 tests, no JVM services needed |
