# Storage map: where everything lives

Measured 9 Dec 2026. Total about 31 GB.

| Location | Size | What |
| --- | ---: | --- |
| `~/dev/gdelt-pulse` (Ubuntu, ext4) | 30 MB | Git working copy: code, docs, small results (working copy from 9 Dec 2026) |
| `/run/media/dashrath-hs/Windows/dev/GDELT project` (Windows, NTFS) | 15 GB | Original working copy plus the data folders |
| ↳ `data/raw` | 5.2 GB | 715 GDELT zips as downloaded + `manifest.csv` |
| ↳ `data/staged` | 5.4 GB | 713 gzip copies read by Spark and HDFS |
| ↳ `data/extension_2026` | 4.1 GB | 2026 zips, staged files, `country_day_2026.parquet` |
| ↳ `data/processed` | 46 MB | Gold copies, all `*.json` results the pages read |
| `~/.local/share/gdelt-pulse` (Ubuntu) | 16 GB | The engines and their data |
| ↳ `hdfs-data` | 13 GB | HDFS block files (`blk_*`) |
| ↳ `hadoop-3.4.2`, `jdk-17*`, `kafka_*`, `apache-cassandra-*` | 1.8 GB | Programs |
| ↳ `venv` | 1.2 GB | Python 3.12 with PySpark, LightGBM, pandas, DuckDB |
| ↳ `logs`, `metastore`, `kafka-data`, `spark-tmp` | about 0.1 GB | Logs, Hive metastore, Kafka log, Spark scratch |
| ↳ `staged` | 0 | Symlink to the project's `data/staged` |
| GitHub `dashrathhs7777/GDELT-project` | | Remote; push needs `gh auth login` |

Diagram: `../diagrams/README.md` section 7. Data folders are git-ignored; regenerate them with
the tutorial (`../tutorials/run-the-pipeline.md`).
