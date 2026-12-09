# Benchmarks (measured)

Machine: 4 cores, 7 GB RAM, laptop running a desktop session at the same time. Single node: HDFS with one DataNode, Spark `local[2]`, MapReduce LocalJobRunner. These are wall-clock times of single runs, not averages.

## Input and cleaning funnel

| Step | Rows |
| --- | ---: |
| Daily files read | 713 |
| Raw rows | 86,241,542 |
| After removing duplicate event IDs | 86,241,542 |
| With a place and a valid date | 83,887,870 |
| Reported within 7 days (kept) | 82,734,220 |

Span of file dates: 2024-01-01 to 2025-12-31. Gold tables: `country_day` 158,144 rows, `country_month` 5,977 rows, `dyad_month` 300,906 rows, `root_month` 103,561 rows, `top_events` 446,504 rows.

## Runtimes

| Engine | Task | Seconds |
| --- | --- | ---: |
| Spark | Count the cleaning funnel (one pass, shuffle on event ID) | 337.5 |
| Spark | Clean, deduplicate, write event table to HDFS | 2553.4 |
| Spark | Build five aggregate tables from the event table | 795.9 |
| MapReduce | Count by place, month and kind (Hadoop Streaming, HDFS input) | 287.7 |
| Spark | The same count as MapReduce, from the raw files | 301.3 |
| pandas | Place-day counts, one core, file by file | 396.6 |

### How to read the runtimes

- Like-for-like counts over the same files: MapReduce 288 s, Spark 301 s, pandas 397 s. On one machine there is little to distribute across: each is limited by gunzipping and parsing the text, and a few cores shared with a desktop do not beat one core reading local files by much once JVM start-up, HDFS and Python-JVM pipes are paid for.
- The case for Spark and HDFS here is what pandas cannot do (the full event table does not fit in 7 GB of memory, so pandas has to work file by file and cannot deduplicate across files) and how each behaves as data and machines are added, which a single run does not measure. See docs/explanation/proposal.md, section 2.1.
- Spark's long step (2553 s) is the only one that shuffles and writes all 82.7 million kept rows (with URLs) as Parquet.

## Do the engines agree?

MapReduce and Spark were compared on every place, month and kind key: 22,632 keys, 0 differ. MapReduce counted 82,734,220 events, Spark 82,734,220.

pandas and Spark place-day tables: 158,144 place-day rows compared on 5 count columns, 0 cells differ, 0 rows in only one table; pandas total 82,729,988, Spark total 82,729,988.

## Serving and streaming

The Cassandra and Kafka checks below come from their own runs (`cassandra_check.json`, `stream_check.json`). If `country_day` above has more rows than Cassandra loaded, they were measured on an earlier, smaller slice and have not been rerun.

## Cassandra

Loaded 40,419 place-day rows in 7.14 s (5,664 rows/s, pipelined inserts). Reading every day of one place (one partition): median 2.23 ms, 95th percentile 3.74 ms over 200 reads.

## Kafka and Structured Streaming

Replayed 1,169,468 event rows through Kafka; Spark processed them in 12 micro-batches in 31.5 s and upserted running place-day counts into Cassandra.

| Day | Streamed events | Batch events |
| --- | ---: | ---: |
| 2024-03-25 | 1,263 | 120,577 |
| 2024-03-26 | 1,247 | 134,765 |
| 2024-03-27 | 1,148 | 133,072 |
| 2024-03-28 | 973 | 128,759 |
| 2024-03-29 | 882 | 106,049 |
| 2024-03-30 | 562 | 62,921 |
| 2024-03-31 | 1,016 | 61,954 |
| 2024-04-01 | 114,603 | 114,603 |
| 2024-04-02 | 145,069 | 145,069 |
| 2024-04-03 | 145,486 | 146,721 |
| 2024-04-04 | 144,559 | 145,620 |
| 2024-04-05 | 135,414 | 136,454 |
| 2024-04-06 | 82,740 | 83,438 |
| 2024-04-07 | 78,080 | 78,796 |
| 2024-04-08 | 127,110 | 128,361 |
| 2024-04-09 | 140,117 | 141,794 |

Nine daily files (1 to 9 April 2024) were replayed. A day is complete in the stream only once the files of the following 7 days have arrived, because late-reported events are accepted for 7 days. The two days that are complete, 1 and 2 April, match the batch table exactly; later days are still filling, and earlier days hold only late arrivals.
