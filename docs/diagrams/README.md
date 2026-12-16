# Diagrams

Text-first diagrams in [Mermaid](https://mermaid.js.org): the `.mmd` files in this folder are the source,
GitHub draws the blocks below, and `../assets/diagrams/*.svg` are rendered copies for slides and the report.

Re-render after editing a `.mmd` file:

```bash
npx -y @mermaid-js/mermaid-cli@11.4.2 -i docs/diagrams/02-containers.mmd -o docs/assets/diagrams/02-containers.svg -b white
```

| # | Diagram | Shows |
| --- | --- | --- |
| 1 | [System context (C4 level 1)](#1-system-context-c4-level-1) | Who uses the system and which outside systems feed it. |
| 2 | [Containers: the Lambda architecture](#2-containers-the-lambda-architecture) | Every running piece and how data moves between them: batch layer (top), speed layer (bottom), serving layer (right). |
| 3 | [Batch pipeline and cleaning funnel](#3-batch-pipeline-and-cleaning-funnel) | From zip files to gold tables, with the row count after each rule and the cross-engine check. |
| 4 | [Streaming: one micro-batch](#4-streaming-one-micro-batch) | What happens between Kafka, Spark Structured Streaming and Cassandra, and how the stream is checked against batch. |
| 5 | [Data model](#5-data-model) | Tables at each layer and how one becomes the next. Keys: Cassandra partition = country, clustering = date. |
| 6 | [Model evaluation](#6-model-evaluation) | Rolling origin (refit every week, never see the future) and the frozen 2026 forward test. |
| 7 | [Where the bytes live](#7-where-the-bytes-live) | Partitions, folders and sizes on the laptop (9 Dec 2026). |
| 8 | [Timeline](#8-timeline) | What was built when. |

## 1. System context (C4 level 1)

Who uses the system and which outside systems feed it.

```mermaid
C4Context
    title System context: Civilization Pulse
    Person(viewer, "Viewer", "Teacher, examiner or analyst reading the findings")
    Person(operator, "Operator", "Runs the pipeline on the laptop")
    System(pulse, "Civilization Pulse", "Batch + streaming analytics of world news events; web interface")
    System_Ext(gdelt1, "GDELT 1.0", "One events file per day (zip, 58 columns)")
    System_Ext(gdelt2, "GDELT 2.0", "New events file every 15 minutes")
    System_Ext(wb, "World Bank / ISO mirrors", "Population, GDP per capita, country codes, borders")
    Rel(gdelt1, pulse, "Daily files", "HTTPS")
    Rel(gdelt2, pulse, "15-minute files", "HTTPS")
    Rel(wb, pulse, "Context tables", "HTTPS")
    Rel(operator, pulse, "Starts services, runs jobs", "stack.sh, scripts/")
    Rel(viewer, pulse, "Reads findings", "Browser :8000")
```

Rendered: [`01-context.svg`](../assets/diagrams/01-context.svg)

## 2. Containers: the Lambda architecture

Every running piece and how data moves between them: batch layer (top), speed layer (bottom), serving layer (right).

```mermaid
flowchart LR
    subgraph SRC[Sources]
        G1[GDELT 1.0<br/>daily zip]
        G2[GDELT 2.0<br/>15-min feed]
    end
    subgraph ING[Ingest - Python]
        DL[pilot_download.py<br/>CRC check + manifest]
        ST[stage.py<br/>zip to gzip]
        LIVE[gdelt_live.py<br/>poller]
        RP[kafka_replay.py]
    end
    subgraph BATCH[Batch layer]
        HDFS[(HDFS<br/>/gdelt/raw silver gold)]
        MR[MapReduce<br/>Hadoop Streaming]
        SP[Spark batch<br/>run_pipeline.py]
        HIVE[Hive metastore<br/>external tables]
        ML[Spark MLlib<br/>train_mllib.py]
    end
    subgraph SPEED[Speed layer]
        K[[Kafka<br/>topic gdelt.events]]
        SS[Spark Structured<br/>Streaming]
    end
    subgraph SERVE[Serving layer]
        C[(Cassandra<br/>gdelt.country_day*)]
        PQ[(Gold Parquet copy<br/>data/processed)]
        API[FastAPI + DuckDB<br/>app/server.py]
    end
    V([Browser])
    G1 --> DL --> ST --> HDFS
    HDFS --> MR -->|counts| HDFS
    HDFS --> SP -->|silver, gold| HDFS
    HDFS --> HIVE
    HDFS --> ML -->|models, predictions| HDFS
    SP --> PQ
    ST --> RP --> K
    G2 --> LIVE --> K
    K --> SS --> C
    PQ --> C
    PQ --> API
    C -.status.-> API
    API --> V
```

Rendered: [`02-containers.svg`](../assets/diagrams/02-containers.svg)

## 3. Batch pipeline and cleaning funnel

From zip files to gold tables, with the row count after each rule and the cross-engine check.

```mermaid
flowchart TD
    A[713 daily zips<br/>data/raw 5.2 GB] -->|stage.py| B[713 gzip files<br/>data/staged 5.4 GB]
    B -->|hdfs dfs -put| C[(HDFS /gdelt/raw)]
    C --> D{Cleaning rules<br/>schema.py}
    D -->|86,241,542 raw rows| E[Drop repeated event IDs<br/>86,241,542]
    E --> F[Keep rows with place + valid date<br/>83,887,870]
    F --> G[Keep reported within 7 days<br/>82,734,220]
    G --> S[(Silver: events Parquet<br/>by month)]
    S --> GD[(Gold: country_day 158,144 rows<br/>country_month, dyad_month,<br/>root_month, top_events)]
    C --> MR[MapReduce: map, combine, shuffle, reduce<br/>22,632 keys]
    MR --> CHK{verify_engines.py}
    GD --> CHK
    CHK -->|0 keys differ| OK([Engines agree])
    GD --> W[Weekly table + robust z]
    W --> UI[Interface]
    W --> M[M1 / M2 models]
```

Rendered: [`03-batch-pipeline.svg`](../assets/diagrams/03-batch-pipeline.svg)

## 4. Streaming: one micro-batch

What happens between Kafka, Spark Structured Streaming and Cassandra, and how the stream is checked against batch.

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer<br/>(kafka_replay.py / gdelt_live.py)
    participant K as Kafka<br/>gdelt.events (4 partitions)
    participant S as Spark Structured Streaming<br/>run_stream.py
    participant C as Cassandra<br/>gdelt.country_day_stream / _live
    participant B as Batch gold<br/>country_day
    loop every file (replay) or every 15 min (live)
        P->>K: one message per event row (TSV)
    end
    loop each micro-batch
        S->>K: poll from last committed offset
        K-->>S: new rows
        S->>S: parse, apply cleaning rules,<br/>drop IDs seen in last 8 days
        S->>S: update running counts per (country, date)
        S->>C: upsert changed rows
        S->>S: commit offsets + state checkpoint
    end
    Note over S,C: 960,005 rows, 10 micro-batches, 34 s
    C->>B: compare a complete day (after 7-day lag)
    B-->>C: 7 Jul 2025: 223 places x 4 counts, 0 differ
```

Rendered: [`04-streaming-sequence.svg`](../assets/diagrams/04-streaming-sequence.svg)

## 5. Data model

Tables at each layer and how one becomes the next. Keys: Cassandra partition = country, clustering = date.

```mermaid
erDiagram
    RAW_EVENT ||--o| SILVER_EVENT : "cleaned into"
    SILVER_EVENT }o--|| COUNTRY_DAY : "counted into"
    COUNTRY_DAY }o--|| COUNTRY_WEEK : "summed into"
    COUNTRY_WEEK ||--|| FEATURE_PANEL : "features for"
    COUNTRY_DAY ||--|| CASSANDRA_COUNTRY_DAY : "loaded into"
    SILVER_EVENT }o--|| TOP_EVENTS : "ranked into"
    RAW_EVENT {
        bigint GLOBALEVENTID
        string SQLDATE
        string EventRootCode
        string ActionGeo_CountryCode
        string DATEADDED
        string SOURCEURL
        string other_52_columns
    }
    SILVER_EVENT {
        bigint id PK
        date date
        string month "partition"
        string country "FIPS"
        string root "CAMEO 01-20"
        string group "protest conflict cooperation other"
        double goldstein
        double tone
        int mentions
        string url
        string event_key "near-duplicate key"
    }
    COUNTRY_DAY {
        string country PK
        date date PK
        bigint protest
        bigint conflict
        bigint cooperation
        bigint other
        bigint total_events
        double sum_goldstein
        double sum_tone
        bigint sum_articles
        bigint distinct_events
    }
    COUNTRY_WEEK {
        string country PK
        date week PK "Monday"
        bigint total_events
        double protest_share
        double protest_z "robust z"
    }
    FEATURE_PANEL {
        string country PK
        date week PK
        double lags_1_to_4
        double rolling_means
        double neighbour_share
        double log_pop
        double spike "M2 label"
    }
    CASSANDRA_COUNTRY_DAY {
        text country "partition key"
        date date "clustering key"
        bigint protest
        bigint total_events
    }
    TOP_EVENTS {
        string country
        date date
        string url
        int mentions
        int rank "1-3"
    }
```

Rendered: [`05-data-model.svg`](../assets/diagrams/05-data-model.svg)

## 6. Model evaluation

Rolling origin (refit every week, never see the future) and the frozen 2026 forward test.

```mermaid
flowchart LR
    P[(Feature panel<br/>101 places x 104 weeks)] --> R{For each of the<br/>last 25 weeks t}
    R --> TR[Fit on weeks before t]
    TR --> PR[Predict week t]
    PR --> R
    PR --> CMP[Compare with baselines:<br/>last week, 4-week mean, own median]
    CMP --> ST[Sign test + MAE / average precision]
    ST --> RES[docs/results/m1_model.md<br/>m2_warning.md, mllib.md]
    P --> FZ[Fit once on 2024-2025<br/>freeze at 2026-01-05]
    FZ --> FW[Score 47 weeks of 2026]
    FW --> RES2[docs/results/forward_test_2026.md]
```

Rendered: [`06-model-evaluation.svg`](../assets/diagrams/06-model-evaluation.svg)

## 7. Where the bytes live

Partitions, folders and sizes on the laptop (9 Dec 2026).

```mermaid
flowchart TB
    subgraph LAPTOP[Laptop: 7 GB RAM, one NVMe SSD]
        subgraph NTFS[Windows partition NTFS: project data 15 GB]
            RAW[data/raw 5.2 GB]
            STG[data/staged 5.4 GB]
            EXT[data/extension_2026 4.1 GB]
            PROC[data/processed 46 MB]
        end
        subgraph EXT4[Ubuntu partition ext4]
            REPO[~/dev/gdelt-pulse<br/>code + docs, git]
            subgraph GP[~/.local/share/gdelt-pulse 16 GB]
                HD[hdfs-data 13 GB<br/>blk_* files]
                ENG[hadoop, jdk, kafka,<br/>cassandra, venv 3 GB]
            end
        end
    end
    GH[(GitHub<br/>dashrathhs7777/GDELT-project)]
    STG -->|hdfs dfs -put| HD
    REPO -.git push.-> GH
```

Rendered: [`07-storage-map.svg`](../assets/diagrams/07-storage-map.svg)

## 8. Timeline

What was built when.

```mermaid
gantt
    title Project timeline (2026)
    dateFormat YYYY-MM-DD
    axisFormat %d %b
    section Setup
    Kickoff and tool choice        :done, 2026-11-05, 2d
    Pilot 6 months, tarball stack  :done, 2026-11-06, 6d
    section Batch
    HDFS, MapReduce, Spark, Hive   :done, 2026-11-11, 4d
    Two-year download and rerun    :done, 2026-11-24, 10d
    section Speed and serving
    Kafka, Streaming, Cassandra    :done, 2026-11-24, 3d
    section Analytics
    Interface, EDA, pipeline page  :done, 2026-11-11, 28d
    M1, M2, forward test, scaling  :done, 2026-12-08, 2d
    Spark MLlib training           :done, 2026-12-09, 1d
    section Next
    Push, docs, demo rehearsal     :active, 2026-12-09, 5d
```

Rendered: [`08-timeline.svg`](../assets/diagrams/08-timeline.svg)
