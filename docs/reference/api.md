# Interface and API reference

Served by `app/server.py` (FastAPI). Start: `python -m uvicorn app.server:app --port 8000`.
All data endpoints read the gold Parquet copies in `data/processed/` through DuckDB.

## Pages

| Path | Page |
| --- | --- |
| `/` | Findings: weekly deviation grid, one place in detail, events behind a week |
| `/eda` | One raw GDELT day: all 58 columns, distributions, map, quality |
| `/pipeline` | How it works: architecture diagram, nine steps with live numbers, engine status, scaling |

## JSON endpoints

| Endpoint | Parameters | Returns |
| --- | --- | --- |
| `GET /api/meta` | none | Period covered, places, measures, model check summary |
| `GET /api/pulse` | `measure` = protest, conflict or cooperation (default conflict); `top` 1 to 100 (default 30) | Places ranked by largest departure, with weekly z-scores |
| `GET /api/country/{code}` | FIPS code, e.g. `KE` | All weeks for one place: shares, usual level, z, volumes |
| `GET /api/events` | `country` (2 to 3 chars), `week` (YYYY-MM-DD), `limit` 1 to 50 | Most-reported articles behind that place-week |
| `GET /api/attention` | `limit` 1 to 500 | Coverage per person against regional peers |
| `GET /api/pipeline` | none | Quality funnel, benchmarks, engine checks, stream and Cassandra checks, M1/M2, forward test, scaling, live ports, HDFS sizes |
| `GET /api/eda/days` | none | Days available in `data/staged` |
| `GET /api/eda?day=YYYYMMDD` | `day` | EDA of one raw day (cached, 6 days) |

Place codes are **FIPS 10-4** (GDELT's convention), not ISO: `CH` is China, `RS` Russia,
`UK` United Kingdom. Names are resolved in `src/gdelt_pulse/reference/countries.py`.
