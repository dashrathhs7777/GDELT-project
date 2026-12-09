# Data dictionary

## Raw: GDELT 1.0 daily event file

Tab-separated, no header, 58 columns (all names in `src/gdelt_pulse/pipeline/schema.py`,
`ALL_COLUMNS`). The pipeline uses these:

| # | Column | Meaning | Used for |
| ---: | --- | --- | --- |
| 0 | `GLOBALEVENTID` | Event id | duplicate removal |
| 1 | `SQLDATE` | Date the event happened (YYYYMMDD) | `date` |
| 6, 7 | `Actor1Name`, `Actor1CountryCode` | Who acted (CAMEO country code) | dyads, top events |
| 16, 17 | `Actor2Name`, `Actor2CountryCode` | To whom | dyads |
| 26 | `EventCode` | Full CAMEO event code | near-duplicate key |
| 28 | `EventRootCode` | CAMEO root 01 to 20 | event group |
| 29 | `QuadClass` | 1 verbal coop, 2 material coop, 3 verbal conflict, 4 material conflict | EDA |
| 30 | `GoldsteinScale` | -10 (destabilising) to +10 | `sum_goldstein` |
| 31 | `NumMentions` | Mentions across documents | top events |
| 33 | `NumArticles` | Articles mentioning it | `sum_articles` |
| 34 | `AvgTone` | Average tone of those articles | `sum_tone` |
| 50 | `ActionGeo_FullName` | Place name | near-duplicate key |
| 51 | `ActionGeo_CountryCode` | Where it happened (**FIPS**) | `country` |
| 56 | `DATEADDED` | Date it entered the file | 7-day lag rule |
| 57 | `SOURCEURL` | One source article | top events |

## Event groups (CAMEO root codes)

| Group | Roots | Examples |
| --- | --- | --- |
| protest | 14 | demonstrate, strike, hunger strike |
| conflict | 15 to 20 | exhibit force, reduce relations, coerce, assault, fight, mass violence |
| cooperation | 03 to 08 | intend to cooperate, consult, diplomatic and material cooperation, aid, yield |
| other | 01, 02, 09 to 13 | statements, appeals, investigate, demand, disapprove, reject, threaten |

## Cleaning rules (all engines)

1. Drop repeated `GLOBALEVENTID`. 2. Drop rows without place or valid date.
3. Drop rows where `DATEADDED - SQLDATE > 7` days. Two years: 86,241,542 → 82,734,220 rows.

## Silver: `/gdelt/silver/events` (Parquet, partitioned by `month`)

`id, date, added, month, country, actor1_name, actor1, actor2_name, actor2, event_code, root,
group, goldstein, mentions, articles, tone, url, event_key` (`event_key` = near-duplicate key:
day, both actor codes, event code, place).

## Gold: `/gdelt/gold/*` and `data/processed/*.parquet`

| Table | Grain | Columns | Rows (2 years) |
| --- | --- | --- | ---: |
| `country_day` | place x day | protest, conflict, cooperation, other, total_events, sum_goldstein, sum_tone, sum_articles, distinct_* | 158,144 |
| `country_month` | place x month | counts + `*_share` | |
| `dyad_month` | actor1 x actor2 x month | events, sum_goldstein, conflict, cooperation | |
| `root_month` | place x month x CAMEO root | events | |
| `top_events` | place x day, top 3 URLs | url, mentions, events, root, group, actor names, rank | |

Derived locally: `country_week` (Monday weeks, shares, robust z), `country_context`
(population, GDP per capita, region, neighbours).

## Cassandra: keyspace `gdelt`

| Table | Written by | Primary key |
| --- | --- | --- |
| `country_day` | `cassandra_load` (batch) | `((country), date)`, date ascending |
| `country_day_stream` | `run_stream.py` replay | `((country), date)` |
| `country_day_live` | `run_stream.py --live` | `((country), date)` |

## HDFS layout

| Path | Contents |
| --- | --- |
| `/gdelt/raw` | 713 staged `.gz` days |
| `/gdelt/silver/events` | clean events |
| `/gdelt/gold/*` | five gold tables |
| `/gdelt/mr/*` | MapReduce outputs |
| `/gdelt/hive` | Hive warehouse |
| `/gdelt/ml/panel`, `/gdelt/ml/predictions/{m1,m2}` | MLlib feature panel and predictions |
| `/gdelt/models/{m1,m2}_gbt_{measure}` | Saved MLlib pipeline models |
