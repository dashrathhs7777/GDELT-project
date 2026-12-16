# Civilization Pulse: system architecture and how it works

A study guide for presenting the project. Read it once top to bottom; then open
`http://localhost:8000/pipeline`, which shows the same nine steps with live numbers.

## The project in three sentences

1. **Input:** GDELT, a free dataset that turns world news into events: every day, about 120,000
   rows saying *who did what to whom, where, when*. We use two years: **713 daily files,
   86,241,542 rows, about 30 GB of text**.
2. **Pipeline:** the data goes through the standard big-data stack: stored in **HDFS**, counted
   with **MapReduce**, cleaned and aggregated with **Spark**, queried with **Hive**, streamed
   with **Kafka → Spark Streaming → Cassandra**.
3. **Output:** a web page that shows, for each country, when protest, conflict or cooperation
   was **unusual compared with that country's own normal**, plus a forecasting model and checks
   that prove the numbers are right.

## The picture

```
 SOURCE            INGEST              STORE        PROCESS               RESULTS            USE
                                                  ┌─ MapReduce ──────┐
 GDELT daily ──> download + stage ──> HDFS ──────┤                   ├─> engine check
 files (.zip)    (zip → gzip)         /gdelt/raw  └─ Spark batch ────┴─> gold tables ──┬─> Hive (SQL)
                       │                             (silver → gold)       (Parquet)   ├─> Interface
                       │ replay                                                │        └─> M1 model
                       ▼                                                       ▼ load
 GDELT 2.0 ─────────> Kafka ───────────────────────> Spark Streaming ──> Cassandra ──────> Interface
 (every 15 min)       topic gdelt.events              (micro-batches)    (serving DB)
```

Two paths, the classic **Lambda architecture**:

- **Batch layer** (top): all the history, processed thoroughly once. Slow (about an hour) but complete.
- **Speed layer** (bottom): new events processed within a minute of arriving. Fast, but only recent data.
- **Serving layer** (right): small pre-computed tables the interface reads in milliseconds.

## The nine steps

### 1. Data source: GDELT

- One file per day (GDELT 1.0) plus one every 15 minutes (GDELT 2.0).
- 58 tab-separated columns. The ones we use: date, the two actors' countries, the event code
  (CAMEO: 14 = protest, 15–20 = conflict, 03–08 = cooperation…), the place, the number of
  articles that mentioned it, the source URL.
- Known problems, which we measure rather than hide: the **same real event appears once per
  article** (13% near-duplicates), and **some countries get far more coverage** (US, Israel).

### 2. Ingest: download and stage (Python)

- `scripts/pilot_download.py` (or `download_2years.bat` on Windows) downloads each day,
  checks the zip is complete (CRC), and logs it in `data/raw/manifest.csv`. Rerunning it only
  fetches what is missing.
- `scripts/stage.py` converts zip → gzip, because **Hadoop and Spark read .gz but not .zip**.
- Result: `data/staged/` = 713 `.gz` files, 5.4 GB.

### 3. Storage: HDFS

- `hdfs dfs -put data/staged/*.gz /gdelt/raw/` copies the files into HDFS.
- **How HDFS works:** files are split into **128 MB blocks**. **DataNodes** store the blocks;
  the **NameNode** stores only the map of *which block is where*. On a cluster each block is
  copied to 3 machines (replication), so a dead disk loses nothing, and the computation is sent
  to the machine holding the block (data locality).
- Here: one machine, so one DataNode and replication 1. One day ≈ 8 MB gzip = one block = one
  map task.
- Layout in HDFS: `/gdelt/raw` (input), `/gdelt/silver` (clean events), `/gdelt/gold` (results),
  `/gdelt/mr` (MapReduce output).

### 4. Batch, the classic way: MapReduce

- Hadoop Streaming lets the mapper and reducer be Python scripts
  (`src/gdelt_pulse/mapreduce/mapper.py`, `reducer.py`).
- **Map:** read each line, apply the cleaning rules, emit `place|month|kind  1`.
- **Shuffle and sort:** Hadoop groups all identical keys together (this is the expensive,
  network-heavy part on a cluster).
- **Reduce:** add up the 1s per key.
- **Combiner:** the reducer also runs on each mapper's output *before* the shuffle, so millions
  of 1s become a few thousand partial sums. This is the key MapReduce optimisation.
- Result: 22,632 keys, 82,734,220 events, in 4.8 minutes.
- Bonus job: a two-stage MapReduce that collapses near-duplicates (`run_mapreduce_dedupe.sh`).

### 5. Batch, the modern way: Spark

`scripts/run_pipeline.py` does the whole batch pipeline in one program, in **medallion layers**:

| Layer | What | Where |
| --- | --- | --- |
| Bronze / raw | the gzip text as downloaded | `/gdelt/raw` |
| Silver | parsed, cleaned events, Parquet, partitioned by month | `/gdelt/silver/events` |
| Gold | five small summary tables | `/gdelt/gold/*` |

Cleaning rules (one shared definition, also used by MapReduce and the stream):

| Step | Rows |
| --- | ---: |
| Raw rows | 86,241,542 |
| Remove repeated event IDs | 86,241,542 (GDELT 1.0 had none) |
| Keep rows with a place and a valid date | 83,887,870 |
| Keep events reported within 7 days | **82,734,220** |

Gold tables: `country_day` (158,144 rows), `country_month`, `dyad_month` (who-to-whom),
`root_month` (event type), `top_events` (most-reported events with URLs).

**Why Spark:** it keeps data in memory between steps and optimises the whole job as one plan
(the DAG), so a multi-step pipeline is a single program instead of a chain of MapReduce jobs.
**Why Parquet:** a column format, compressed, so a query reads only the columns it needs.

Times on this laptop: silver 42.6 min, gold 13.3 min, about an hour in total.

### 6. Query: Hive

- `scripts/hive_tables.py` registers the gold Parquet files as **external tables** in the Hive
  metastore (the table definitions point at the files; no data is copied).
- Questions are then plain SQL (`SELECT country, protest_share … ORDER BY … LIMIT 10`).
  The answers are in `docs/results/findings.md`.

### 7. Real time: Kafka → Spark Structured Streaming → Cassandra

- **Kafka** is a log of messages split into **partitions** (here 4). Producers write
  (`kafka_replay.py` replays staged days; `gdelt_live.py` pulls each new 15-minute file).
  Consumers read at their own pace and remember their **offset**, so they can stop and resume
  without losing anything.
- **Spark Structured Streaming** (`run_stream.py`) reads the topic in **micro-batches**, drops
  event IDs it has already seen (so replaying the same file twice does not double count), and
  updates running counts per place per day.
- **Cassandra** stores those counts. Table design: **partition key = country, clustering
  key = date**, because the interface's question is "all days for one country", which is then
  one partition read: 158,144 place-days loaded in 20 s, and reading one place's 730 days takes
  a median 4.7 ms (p95 8.0 ms).
- Replay of 8 days (7 to 14 July 2025): 960,005 rows into Kafka at about 16,000 messages a
  second; Spark processed them in 10 micro-batches in 34 s.
- Check: GDELT reports an event up to 7 days late, so a day is complete only once the next 7
  daily files have arrived. 7 July 2025 was complete: **223 places x 4 counts, 0 cells differ**
  from the batch table. Later days are short only by reports not yet replayed.

### 8. Serving: the interface

- `app/server.py`: FastAPI loads the gold tables (a few MB) into **DuckDB**, an in-process SQL
  database, and answers small queries for the page.
- The main idea: for each country and week, take the **share** of its events that are protest
  (or conflict, or cooperation) and compare it with **that country's own usual share**
  (a robust z-score). Grey = normal, red = more than usual, blue = less.
- Pages: `/` (the findings) and `/pipeline` (how it works, with live engine status).

### 9. Analytics: two models and findings

- **M1** (`scripts/train_m1.py`): LightGBM predicts each country's next-week share from its
  recent weeks, its neighbours, population and GDP. It is tested on the last 25 weeks
  (rolling origin: refit every week, never sees the future) against three simple baselines.
  Result on two years: **beats all three baselines on all three measures** (sign test
  p < 0.001). The gain is modest: last week's value carries most of the signal.
- **M2** (`scripts/train_m2.py`): early warning. Will next week be a *spike*, far above the
  place's own past (z >= 3 using earlier weeks only)? Scored by average precision and by how
  many of each week's top-10 alarms are real. Result: all methods catch spikes 6 to 9 times
  better than chance (about 1 in 5 protest alarms is real), but the trees **do not beat** the
  simple rule "it was already rising last week". Early warning here is mostly momentum.
- **Forward test on 2026** (`scripts/forward_test_2026.py`): both models frozen on 31 Dec 2025
  and scored on 47 weeks of 2026 that they never saw (2026 downloaded on 9 Dec 2026, kept in
  `data/extension_2026/`, not mixed into the two-year results). M1 still beats every baseline
  on all three measures (conflict and cooperation p < 1e-11, protest p = 0.046); M2's ranking
  is unchanged. The strongest evidence the results are not an accident of the slice.
- **Near-duplicates:** 13.0% of records are the same event reported again (up to 23.5% for
  Ukraine, 5.2% for Ghana). Heavily covered crises are over-counted.
- **Attention atlas:** coverage per person compared with similar countries.

## How we know the numbers are right

| Check | Result |
| --- | --- |
| MapReduce vs Spark, every place-month-kind key | 0 of 22,632 differ |
| pandas vs Spark, every place-day | 0 cells differ (158,144 rows) |
| Stream vs batch, complete days | identical |
| Funnel reconciles | every dropped row has a stated reason |
| Automated tests | 34 tests, CI on GitHub Actions |

## Is it really "big data"? (the honest answer)

| V | Here |
| --- | --- |
| Volume | 86 M rows, ~30 GB text: moderate, fits one disk, not one RAM (7 GB); +32.6 M kept events for 2026 |
| Velocity | new GDELT file every 15 minutes → Kafka → streaming |
| Variety | events + URLs + country context (population, GDP, borders) |
| Veracity | duplicates and coverage bias measured, three engines agree |
| Value | the interface, the model, the findings |

On one laptop, MapReduce (4.8 min), Spark (5.0 min) and pandas (6.6 min) take about the same
time for the same count: all are limited by unzipping and parsing text. The point of the
stack is that the **same code scales out** to more machines. Measured (`docs/results/scaling.md`):
runtime grows in a straight line with data, about 60 s per GB of gzip from 1 to 24 months;
1, 2, 4 cores give 1.00x, 1.39x, 1.57x; plain files are about 11% faster than HDFS on one
machine. The other reason is that the 82.7 M-row event
table does **not fit in memory**, so pandas cannot deduplicate across files. Say this openly;
it is a strength to understand your own benchmark.

## Where things live

| What | Where |
| --- | --- |
| Code and docs (git) | `~/dev/gdelt-pulse` (Ubuntu); original copy on the Windows partition |
| Data (`data/raw`, `staged`, `processed`, `extension_2026`) | `/run/media/dashrath-hs/Windows/dev/GDELT project/data` |
| Engines (Java, Hadoop, Kafka, Cassandra, Python venv) | `~/.local/share/gdelt-pulse` (Ubuntu) |
| HDFS blocks | `~/.local/share/gdelt-pulse/hdfs-data` |
| Start / stop engines | `scripts/stack.sh hdfs-start`, `kafka-start`, `cassandra-start`, `status` |

Full list with sizes: `docs/reference/storage-map.md`. Diagrams: `docs/diagrams/README.md`.
Decisions behind each choice: `docs/adr/README.md`.

## Start everything for the demo

```bash
cd "/run/media/dashrath-hs/Windows/dev/GDELT project"
source scripts/stack.sh env
scripts/stack.sh hdfs-start                     # ~20 s
scripts/stack.sh kafka-start                    # only for the streaming part
scripts/stack.sh cassandra-start                # ~30 s, only for the streaming part
python -m uvicorn app.server:app --port 8000    # then open http://localhost:8000/pipeline
```

With 7 GB of RAM, start Kafka and Cassandra only when you reach step 7, and close other apps.
The full presenter script with timings and likely questions is `docs/how-to/give-the-demo.md`.
