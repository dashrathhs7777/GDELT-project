# What others do with GDELT and this stack, and what we took from it

Searched 24 Nov 2026: GitHub projects, course projects, tutorials and papers on GDELT with
Hadoop, Hive, MapReduce, Spark, Kafka and Cassandra, plus the research on GDELT's data
quality and on forecasting unrest from it. Links at the bottom of each section.

## 1. The common student and portfolio pattern: Kafka → Spark → Cassandra

Most public projects with this stack build the same pipe: a producer pushes records into
Kafka, Spark Structured Streaming transforms them, Cassandra stores them for queries
(the Finnhub streaming pipeline is a well-known example; many Airflow + Kafka + Spark +
Cassandra tutorials follow it). GDELT-specific projects (several from a Telecom Paris course)
load GDELT into a Cassandra cluster on AWS, an 8-node cluster with Spark and Zookeeper in one
case, and answer a fixed list of queries from Zeppelin notebooks.

**What that means for us:** our architecture is the standard one, which is good for the
grade, but it is not what will make the project stand out. What most of these projects do
not have, and ours does: three engines checked against each other key by key, a cleaning
funnel with counts, a stream that matches batch exactly, tests, and an interface that answers
a question. What several of them have and we do not yet: a **multi-node cluster** (plan phase 4).

- github.com/AnthonyHoudaille/Cassandra-GDELT-Queries-AWS · github.com/tonio73/gdelt-explore ·
  maelfabien.github.io/bigdata/zeppelin-GDELT · github.com/RSKriegs/finnhub-streaming-data-pipeline ·
  github.com/AAbercrombie0492/gdelt_distributed_architecture

## 2. The real stream: GDELT 2.0 every 15 minutes

GDELT 2.0 publishes a new event file every 15 minutes, with `lastupdate.txt` naming the
newest file and its MD5. "Mastering Spark for Data Science" (Packt) builds its GDELT
streaming chapter on exactly this 15-minute cadence through Kafka.

**Taken:** `scripts/gdelt_live.py` + `src/gdelt_pulse/ingest/live.py` poll `lastupdate.txt`,
check size and MD5, convert GDELT 2.0 rows (61 columns) to the 1.0 layout (58) so the same
stream job reads them, and push to Kafka; `run_stream.py --live` keeps the stream job running.
Tested with a faked network; not yet run against the real feed (the build sandbox cannot
reach data.gdeltproject.org).

- blog.gdeltproject.org/gdelt-2-0-our-global-world-in-realtime ·
  oreilly.com/library/view/mastering-spark-for/9781785882142/ch09s03.html

## 3. Hadoop and Hive on GDELT

Hive over GDELT on Amazon (Beieler, 2013) queried the whole archive in about five minutes.
GeoMesa's tutorial ingests GDELT with a MapReduce job into HBase or Accumulo for
spatial queries. A recurring point: plain Hadoop is weak at spatial data.

**Taken:** nothing new needed for Hive. **Noted for later:** we ignore latitude and longitude;
a spatial grid (for example H3 cells) would allow sub-national maps (not in the plan yet:
it adds a lot of interface work).

- johnbeieler.org/blog/2013/06/16/using-hive-with-social-science-data ·
  geomesa.org/documentation/5.2/tutorials/geomesa-examples-gdelt.html

## 4. Data quality: duplicates and accuracy (the most useful finding)

- **Hong et al. (2025, *Data* 10(10):158)** sampled US events from 2021 and found about **20%
  redundancy**, with a duplicate defined as the same participants, event type and location
  within 24 hours; key fields were about **55% accurate**. They recommend deduplicating before use.
- **Joshi et al. (2025, *J. Computational Social Science*)** built an automated GDELT
  deduplication and found it brings GDELT closer to ACLED and ICEWS when predicting local
  protest levels.
- The UK ONS quality note warns of over-representation of Western and US media and unclear
  quality assurance. ACLED's 2019 working paper compares GDELT with hand-coded datasets.

**Taken (built and run):** near-duplicate collapsing with Hong et al.'s rule at day
resolution: in Spark (`event_key` in silver, `*_distinct` columns in `gold/country_day`),
in MapReduce (`NEAR=1 scripts/run_mapreduce_dedupe.sh`), and in pandas
(`scripts/near_duplicates.py`). All three agree in tests; Spark and pandas agree on all 891
place-days of a 4-day real sample. On our 6 months:

- **13.2% of kept records are near-duplicates** (22.39 M records → 19.45 M distinct events),
  lower than the 20% US figure, but **20 to 24% for heavily covered crises** (North Korea,
  Iran, Qatar, Ukraine, Israel, Russia, Egypt) against **5 to 9%** for Ghana, South Africa,
  Zimbabwe, Nigeria and Kenya. Duplication follows media attention: it inflates exactly the places
  that are already over-covered.
- Weekly shares barely move (correlation 0.990 to 0.997) and the top unusual weeks are the same
  (Kenya protests, Hong Kong conflict). So the findings are robust to it; the inflation is
  in raw counts, which the interface already avoids by using shares.

Full table: `docs/results/near_duplicates.md`.

**Not taken yet:** ACLED validation (needs your free ACLED account; plan 5.5).

- mdpi.com/2306-5729/10/10/158 · ideas.repec.org/a/spr/jcsosc/v8y2025i3d10.1007_s42001-025-00409-4.html ·
  ons.gov.uk (GDELT data quality note) · acleddata.com/report/working-paper-comparing-conflict-data

## 5. Forecasting unrest from GDELT

- **EMBERS** (Virginia Tech, IARPA Open Source Indicators) is the reference system for
  forecasting civil unrest from open sources; it was scored against a hand-built gold standard
  of protests by an independent team.
- Random forests, boosting and neural networks on GDELT (Galla & Burke, 2018); hidden Markov
  models (Qiao et al., 2017); LSTM early-warning alarms (2020); Monash SoDa Labs predict unrest
  propensity 1 to 4 weeks ahead from GDELT plus economic series.

**Taken:** M1 (gradient-boosted trees) with a rolling origin and three baselines. **Planned:**
the "next week is unusual" classifier scored by precision at a fixed alert budget, which is
how EMBERS-style systems are judged (plan 5.2). Lesson from the literature: the baselines are
hard to beat at country-week grain; our 6-month result agrees.

- people.cs.vt.edu/naren/papers/kddindg1572-ramakrishnan.pdf ·
  link.springer.com/10.1007/978-3-319-96133-0_8 ·
  monash.edu/business/impact-labs/soda-labs/our-projects/predicting-social-unrest-via-textual-analytics

## 6. Seen but not taken

- Story clustering of the source articles (SimHash + streaming k-means on scraped text, Spark
  Summit talk): needs article scraping at scale; many sites forbid it.
- GDELT on BigQuery: fast, but it would replace the course's required tools rather than use them.
- spark-gdelt (Scala library with GDELT schemas): our Python schema is verified and small;
  not worth a Scala dependency.
