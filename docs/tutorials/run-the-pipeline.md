# Tutorial: run the whole pipeline on one week of data

**You will:** install the stack, download 7 days of GDELT, push them into HDFS, run MapReduce
and Spark, check that both agree, and open the interface. About 30 minutes, about 4 GB disk.
After this, the two-year run is the same commands with a longer date range.

**You need:** Linux (or WSL), Python 3.10 to 3.12, 7 GB RAM, internet. No Docker, no root.

## 1. Install the engines (once)

```bash
cd ~/dev/gdelt-pulse
scripts/stack.sh install                  # JDK, Hadoop, Kafka, Cassandra into ~/.local/share/gdelt-pulse
python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
source scripts/stack.sh env
java -version                             # expect: openjdk 17
```

## 2. Download and stage one week

```bash
python scripts/pilot_download.py --start 2024-06-24 --days 7
python scripts/stage.py
ls data/staged | head                     # expect: 20240624.export.CSV.gz ...
```

Look at one raw day before processing it: `python scripts/eda_day.py 20240625`.

## 3. Put the files into HDFS

```bash
scripts/stack.sh hdfs-start               # about 20 s; web UI: http://localhost:9870
hdfs dfs -mkdir -p /gdelt/raw
hdfs dfs -put data/staged/*.gz /gdelt/raw/
hdfs dfs -ls /gdelt/raw                    # 7 files, one block each
```

## 4. Count with MapReduce, then with Spark

```bash
scripts/run_mapreduce.sh                  # Hadoop Streaming: map, combine, shuffle, reduce
python scripts/run_pipeline.py --raw 'hdfs://localhost:9000/gdelt/raw/*.gz' \
                               --warehouse hdfs://localhost:9000/gdelt
hdfs dfs -ls /gdelt/gold                  # country_day, country_month, dyad_month, root_month, top_events
```

## 5. Check that the engines agree

```bash
python scripts/verify_engines.py
```

Expect `0 keys differ`. If anything differs, the cleaning rules have drifted between engines
(see `../adr/0006-shared-cleaning-rules-and-engine-checks.md`).

## 6. Open the interface

```bash
python scripts/build_analytics.py
python -m uvicorn app.server:app --port 8000
```

Open http://localhost:8000 (findings), `/eda` (raw data), `/pipeline` (how it works).
With one week there is no "usual level" yet, so the grid is mostly empty: that is expected.

## 7. Stop the services

```bash
scripts/stack.sh hdfs-stop
```

**Next:** the full two-year run (`--start 2024-01-01 --end 2025-12-31`, about 6 GB and an hour
of Spark), streaming (`../how-to/run-the-stream.md`), models (`../how-to/train-the-models.md`).
