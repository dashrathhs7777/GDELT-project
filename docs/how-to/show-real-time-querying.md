# How to show real-time querying (Kafka → Spark → Cassandra, with HDFS history)

What the examiner sees: news events published by GDELT minutes ago, flowing through Kafka into
Spark Structured Streaming, queried live with Spark SQL, joined with two years of history on
HDFS, and served from Cassandra to a web page in milliseconds. About 6 minutes.

```
GDELT 2.0 (new file every 15 min)
   └─ scripts/gdelt_live.py ──> Kafka topic gdelt.live
                                   ├─ Spark stream 1 ──> in-memory table live_events ──> Spark SQL console
                                   └─ Spark stream 2 ──> Cassandra gdelt.country_day_live ──> /live web page
HDFS /gdelt/gold (2024-2025) ──> Hive table gdelt.country_day ──> view `usual` ──┘ (joined in SQL)
```

Both streams run inside one Spark session (`scripts/live_sql.py`), because a 7 GB laptop cannot
hold two Spark drivers next to HDFS, Kafka and Cassandra.

## Before you present (10 minutes, on the day)

```bash
cd ~/dev/gdelt-pulse
source scripts/stack.sh env
scripts/live_demo.sh start          # HDFS, Kafka, Cassandra, live producer, web page (~1 min)
scripts/live_demo.sh status         # all "up", producer running, Kafka message count > 0
```

- Needs internet (data.gdeltproject.org). On the very first start the producer also sends the
  previous 2 hours of files, so there is data to query at once (about 1,000 events per file).
- Close other browsers: the services need about 4.5 GB together.
- Open http://localhost:8000/live in the browser, and a second terminal for the console.
- The Windows data drive is only needed for `/eda` and replays. If Linux refuses to mount it
  ("volume is dirty"), mount it read-only: `udisksctl mount -b /dev/nvme0n1p3 -o ro`.

## The demo

### 1. The feed is real (30 s)

```bash
scripts/live_demo.sh status
tail -3 ~/.local/share/gdelt-pulse/logs/live_producer.log
```

Say: "Every 15 minutes GDELT publishes a file of news-coded events. Our producer checks every
minute, verifies the file, converts it to the same 58-column layout as our two-year archive, and
writes one Kafka message per event. The newest file is from HH:MM UTC, minutes ago."

### 2. Start the Spark console (1 min, while it starts, explain)

```bash
python scripts/live_sql.py
```

It prints, in order:
- `history = Hive table gdelt.country_day on HDFS`: Spark found the two-year table through the
  Hive metastore.
- `usual = medians per place ... (244 places)`: Spark computed each place's normal day from HDFS.
- `streams started on Kafka topic 'gdelt.live': live_events, to_cassandra`: two streaming queries.
- `live_events: N events after cleaning`: everything in Kafka, cleaned by the same rules as the
  batch job (valid date, a place, reported within 7 days, one row per event ID).

### 3. Query the live stream (2 min)

At the `spark-live>` prompt:

| Type | What it shows | Say |
| --- | --- | --- |
| `status` | both streams, last micro-batch, Kafka offset | "A micro-batch every 10 seconds; the offset is how far Spark has read in the Kafka log." |
| `1` | events by minute received | "This is arrival time in our system." |
| `2` | busiest places now | "Raw counts follow coverage: the US always leads." |
| `4` | **live vs usual** | "This joins the live stream with two years on HDFS in one SQL query: conflict share right now against each place's own normal. This is the lambda architecture's speed and batch layers meeting." |
| `7` | Spark's plan for query 4 | "LocalTableScan is the stream; Scan parquet is HDFS; BroadcastHashJoin sends the small history table to every task." |
| `place KE` then `6` | one place's months from HDFS | "Same session, historical query: Kenya's June 2024 protest spike." |

Then type one query of your own, to show it is not canned, for example:

```sql
SELECT `group`, count(*) AS events, round(avg(tone), 2) AS tone FROM live_events GROUP BY 1 ORDER BY 2 DESC;
```

### 4. Cassandra serving the same numbers (1 min)

In the console: `cass US`, which prints the CQL and its time (a few milliseconds). Then switch to the
browser at http://localhost:8000/live:

- The status line shows how long Cassandra took for the page's query, and the newest GDELT file.
- Click a place: a one-partition read (the query the table is designed for: partition key =
  place, clustering key = date), with the CQL shown.
- Leave it open: every 10 seconds it asks again; when a new GDELT file lands, counts grow and a
  green `+n` shows what arrived.

### 5. Watch it move (optional, needs a 15-minute boundary)

`watch 1` in the console reruns question 1 every 15 seconds. When the clock passes :00, :15, :30
or :45 (plus about 5 minutes for GDELT to publish and our producer to poll), a new minute row
appears. Plan your slot so one boundary falls inside it, or say what will happen and come back.

## Batch queries on the processed data (Spark SQL over HDFS)

For questions about the two years of processed data, rather than the live feed, use the batch
console. It needs only HDFS, starts in about 10 seconds and leaves out Kafka and Cassandra:

```bash
python scripts/spark_sql.py      # prompt: spark-sql>
```

| Type | What it shows | Time | Say |
| --- | --- | --- | --- |
| `1` | all 82.7M silver events by month | ~12 s | "A full scan of 7 GB of Parquet on HDFS, on a laptop." |
| `2` | Kenya, June 2024 | ~1 s | "Same table, but Spark reads 1 of 25 month partitions." |
| `3` | the plan for 2 | instant | Point at `PartitionFilters`, `PushedFilters` and `ReadSchema` (3 of 18 columns). |
| `4` | silver total = gold total (28,918) | ~1 s | "The gold aggregates reconcile exactly with the raw rows." |
| `6` | protest spikes against each place's own median | ~1 s | Belgium 1 Feb 2024 (farmers), Indonesia Aug 2025 (riots), Mexico 16 Nov 2025. |
| `7` | month-on-month conflict jumps (`LAG`) | <1 s | "A window function over the gold monthly table." |
| `8` | actor pairs with the most conflict | <1 s | Israel–Palestine and Russia–Ukraine lead. |
| `9` | most-covered Kenya stories, 18–30 June 2024 | <1 s | The anti-tax protests, with source URLs. |
| `11` | MLlib predictions stored on HDFS | <1 s | "Model output is just another table Spark can query." |

`place ID` changes the place for questions 2, 4 and 9; `tables` lists every column; any SQL ending
in `;` runs as typed.

## If something fails in the room

| Symptom | Do this |
| --- | --- |
| No internet | Kafka still holds every file already fetched; the console replays it from the start of the topic on every launch. Say so and carry on. |
| HDFS will not start | `scripts/live_demo.sh start --no-hdfs`: history comes from the local Parquet copy of the same gold table (the console says which). |
| Cassandra slow to start | Wait 30-60 s and run `scripts/live_demo.sh status`; or run the console with `--no-cassandra` and show Spark only. |
| Console says `(no rows yet)` | The first micro-batch is still running: ask again after 10 s. |
| Memory pressure | Close the browser tabs you do not need; stop HDFS (`scripts/stack.sh hdfs-stop`) and restart the console. |

Stop everything afterwards: `quit` in the console, then `scripts/live_demo.sh stop`.

## Likely questions

| Question | Answer |
| --- | --- |
| Is this really real time? | Near real time. GDELT publishes every 15 minutes; from publication, an event is queryable in Spark within about a minute (producer polls every 60 s, Spark micro-batch every 10 s). The pipeline adds seconds; the source sets the pace. |
| Why Kafka between GDELT and Spark? | The producer and consumers are decoupled; Kafka keeps the log, so a restarted console rebuilds its table from offset 0, and the Cassandra stream resumes from its checkpoint without losing or double counting. |
| What if the same file is sent twice? | Each event has a GLOBALEVENTID; both streams drop repeats (`dropDuplicatesWithinWatermark`, 8-day window). Tested in `tests/test_spark.py`. |
| Why not query Cassandra for everything? | Cassandra answers the query it was designed for (all days of one place) in milliseconds, but cannot join or scan cheaply. Ad hoc analysis is Spark's job; serving is Cassandra's. |
| Why is the in-memory table not saved? | It is a view of the Kafka log, rebuilt on start. The durable copies are Kafka (raw) and Cassandra (aggregates). |
| Where are the rules defined? | `src/gdelt_pulse/pipeline/rules_spark.py`, shared by the batch job, the replay stream and this console, so live numbers mean the same as the two-year ones. |

Code: `scripts/live_demo.sh`, `scripts/live_sql.py`, `src/gdelt_pulse/pipeline/live_sql.py`,
`src/gdelt_pulse/ingest/live.py`, `app/server.py` (`/api/live`), `app/static/live.html`.
