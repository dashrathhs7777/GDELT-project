# Benchmarks (measured)

Machine: 4 cores, 7 GB RAM, laptop running a desktop session at the same time. Single node: HDFS with one DataNode, Spark `local[4]`, MapReduce LocalJobRunner. These are wall-clock times of single runs, not averages.

## Input and cleaning funnel

| Step | Rows |
| --- | ---: |
| Daily files read | 182 |
| Raw rows | 23,395,578 |
| After removing duplicate event IDs | 23,395,578 |
| With a place and a valid date | 22,764,866 |
| Reported within 7 days (kept) | 22,399,030 |

Span of file dates: 2024-01-01 to 2024-06-30. Gold tables: `country_day` 40,419 rows, `country_month` 1,496 rows, `dyad_month` 77,616 rows, `root_month` 26,044 rows, `top_events` 114,609 rows.

## Runtimes

| Engine | Task | Seconds |
| --- | --- | ---: |
| Spark | Count the cleaning funnel (one pass, shuffle on event ID) | 101.5 |
| Spark | Clean, deduplicate, write event table to HDFS | 477.6 |
| Spark | Build five aggregate tables from the event table | 96.2 |
| MapReduce | Count by place, month and kind (Hadoop Streaming, HDFS input) | 94.2 |
| Spark | The same count as MapReduce, from the raw files | 87.5 |
| pandas | Place-day counts, one core, file by file | 90.5 |
| Python | Re-compress 182 zips as gzip (4 processes) | 47.1 |
| HDFS | Copy 182 staged files into HDFS | 70.8 |

### How to read the runtimes

- The three like-for-like rows (MapReduce, Spark "same count", pandas) all take about 90 seconds. On one machine there is nothing to distribute across: all three are limited by gunzipping and parsing 9.2 GB of text, and four cores shared with a desktop do not beat one core reading local files by much once JVM start-up, HDFS and Python-JVM pipes are paid for.
- That is the honest single-node result. The case for Spark and HDFS here is what pandas cannot do (the full event table does not fit in 7 GB of memory, so pandas has to work file by file and cannot deduplicate across files) and how each behaves as data and machines are added, which this benchmark does not measure. See docs/PROPOSAL.md, section 2.1.
- Spark's long step (478 s) is the only one that shuffles and writes all 22 million full rows (with URLs) as Parquet.

## Do the engines agree?

MapReduce and Spark were compared on every place, month and kind key: 5,858 keys, 0 differ. MapReduce counted 22,399,030 events, Spark 22,399,030.

pandas and Spark place-day tables: 40,419 place-day rows compared on 5 count columns, 0 cells differ; pandas total 22,394,798, Spark total 22,394,798.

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
