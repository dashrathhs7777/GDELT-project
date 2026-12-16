"""Civilization Pulse: read API + static interface.

Serving layer: DuckDB over the gold Parquet tables written by the Spark job. Every
endpoint is a small, indexed-by-country read; nothing here touches event-level data.

Run: python -m uvicorn app.server:app --port 8000     (from the project root)
"""
from __future__ import annotations

import datetime as dt
import functools
import json
import os
import sys
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gdelt_pulse.analytics.pulse import MEASURES, MIN_WEEK_EVENTS  # noqa: E402
from gdelt_pulse.pipeline.schema import ALL_COLUMNS, ROOT_NAMES  # noqa: E402
from gdelt_pulse.reference import countries  # noqa: E402

GOLD = ROOT / "data" / "processed"
STATIC = Path(__file__).parent / "static"
TABLES = ("country_day", "country_week", "dyad_month", "root_month", "top_events", "country_context")

app = FastAPI(title="Civilization Pulse", docs_url="/api/docs", redoc_url=None)


@app.middleware("http")
async def revalidate_static(request, call_next):
    """Make browsers revalidate the page's files, so an edited script is never served stale."""
    response = await call_next(request)
    if request.url.path == "/" or request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-cache"
    return response


db = duckdb.connect(":memory:")
for t in TABLES:
    p = GOLD / f"{t}.parquet"
    if p.exists():  # materialise: the gold tables are a few MB in total
        db.execute(f"CREATE TABLE {t} AS SELECT * FROM read_parquet(?)", [str(p)])


def rows(sql: str, params: list | None = None) -> list[dict]:
    cur = db.cursor().execute(sql, params or [])
    cols = [c[0] for c in cur.description]
    return [dict(zip(cols, r, strict=True)) for r in cur.fetchall()]


def has_table(name: str) -> bool:
    return bool(rows("SELECT 1 FROM information_schema.tables WHERE table_name = ?", [name]))


def load_json(name: str):
    p = GOLD / name
    return json.loads(p.read_text()) if p.exists() else None


def check_measure(m: str) -> str:
    if m not in MEASURES:
        raise HTTPException(400, f"measure must be one of {MEASURES}")
    return m


@app.get("/api/meta")
def meta():
    span = rows("SELECT min(date)::DATE::VARCHAR AS first, max(date)::DATE::VARCHAR AS last, "
                "sum(total_events) AS events, count(DISTINCT country) AS places FROM country_day")[0]
    cs = rows("SELECT country AS code, sum(total_events) AS events, bool_or(scored) AS scored "
              "FROM country_week WHERE country NOT IN (SELECT unnest(?)) GROUP BY 1 ORDER BY 2 DESC",
              [list(countries.NOT_PLACES)])
    for c in cs:
        c["name"] = countries.name(c["code"])
    world = rows("SELECT " + ", ".join(f"sum({m}) / sum(total_events) AS {m}" for m in MEASURES) + " FROM country_day")[0]
    return {"span": span, "world": world, "measures": MEASURES, "min_week_events": MIN_WEEK_EVENTS, "countries": cs,
            "quality": load_json("quality.json"), "engine_check": load_json("engine_check.json"),
            "benchmarks": load_json("benchmarks.json"), "forecast": load_json("forecast_eval.json"),
            "stream_check": load_json("stream_check.json"), "m1": load_json("m1_eval.json")}


@app.get("/api/pulse")
def pulse(measure: str = "conflict", top: int = Query(30, ge=1, le=100)):
    """Week-by-country deviation grid for the busiest scored countries, plus the most unusual weeks."""
    m = check_measure(measure)
    weeks = [r["w"] for r in rows("SELECT DISTINCT week::DATE::VARCHAR AS w FROM country_week ORDER BY 1")]
    world = rows(f"SELECT week::DATE::VARCHAR AS week, sum({m}) / sum(total_events) AS share, "
                 "sum(total_events) AS n FROM country_week GROUP BY 1 ORDER BY 1")
    picked = rows("SELECT country FROM country_week WHERE scored AND country NOT IN (SELECT unnest(?)) "
                  "GROUP BY 1 ORDER BY sum(total_events) DESC LIMIT ?", [list(countries.NOT_PLACES), top])
    grid_codes = [r["country"] for r in picked]
    # One entry per country (its most extreme week) so a single crisis does not fill the list.
    unusual = rows(f"""
        SELECT country AS code, week::DATE::VARCHAR AS week, {m}_share AS share, {m}_base AS base,
               {m}_z AS z, total_events AS n
        FROM (SELECT *, row_number() OVER (PARTITION BY country ORDER BY abs({m}_z) DESC) AS k
              FROM country_week WHERE scored AND {m}_z IS NOT NULL AND country NOT IN (SELECT unnest(?)))
        WHERE k = 1 ORDER BY abs(z) DESC LIMIT 10""", [list(countries.NOT_PLACES)])
    for u in unusual:
        u["name"] = countries.name(u["code"])
    codes = grid_codes + [u["code"] for u in unusual if u["code"] not in grid_codes]
    cells = rows(f"SELECT country, week::DATE::VARCHAR AS week, {m}_share AS share, {m}_z AS z, "
                 f"{m}_base AS base, total_events AS n, scored FROM country_week "
                 "WHERE country IN (SELECT unnest(?)) ORDER BY country, week", [codes])
    by = {c: {"code": c, "name": countries.name(c), "grid": c in grid_codes, "base": None, "cells": {}} for c in codes}
    for r in cells:
        row = by[r["country"]]
        row["base"] = r["base"] if r["base"] is not None else row["base"]
        row["cells"][r["week"]] = [r["share"], r["z"] if r["scored"] else None, r["n"]]
    return {"measure": m, "weeks": weeks, "world": world, "rows": [by[c] for c in codes], "unusual": unusual}


@app.get("/api/country/{code}")
def country(code: str):
    code = code.upper()
    weekly = rows("SELECT week::DATE::VARCHAR AS week, total_events AS n, scored, days, "
                  + ", ".join(f"{m}_share, {m}_base, {m}_z" for m in MEASURES)
                  + ", sum_tone / total_events AS tone FROM country_week WHERE country = ? ORDER BY week", [code])
    if not weekly:
        raise HTTPException(404, f"no data for {code}")
    world = rows("SELECT week::DATE::VARCHAR AS week, "
                 + ", ".join(f"sum({m}) / sum(total_events) AS {m}_share" for m in MEASURES)
                 + " FROM country_week GROUP BY 1 ORDER BY 1")
    totals = rows("SELECT sum(total_events) AS events, "
                  + ", ".join(f"sum({m}) / sum(total_events) AS {m}_share" for m in MEASURES)
                  + ", sum(sum_tone) / sum(total_events) AS tone FROM country_day WHERE country = ?", [code])[0]
    roots = rows("SELECT root, sum(events) AS events FROM root_month WHERE country = ? AND root IS NOT NULL "
                 "GROUP BY 1 ORDER BY 2 DESC LIMIT 6", [code])
    for r in roots:
        r["name"] = ROOT_NAMES.get(r["root"], r["root"])
    partners = []
    actor = countries.fips_to_cameo().get(code)
    if actor:
        partners = rows("""
            SELECT other AS code, sum(events) AS events, sum(sum_goldstein) / sum(events) AS goldstein,
                   sum(conflict) / sum(events) AS conflict_share
            FROM (SELECT CASE WHEN actor1 = ? THEN actor2 ELSE actor1 END AS other, events, sum_goldstein, conflict
                  FROM dyad_month WHERE actor1 = ? OR actor2 = ?)
            GROUP BY 1 HAVING sum(events) >= 300 ORDER BY events DESC LIMIT 12""", [actor, actor, actor])
        names = countries.cameo()
        for p in partners:
            p["name"] = names.get(p["code"], p["code"])
    context = None
    if has_table("country_context"):
        found = rows("SELECT population, gdp_per_capita, per_million_week, attention_ratio, subregion "
                     "FROM country_context WHERE country = ?", [code])
        context = found[0] if found else None
    return {"code": code, "name": countries.name(code), "totals": totals, "weekly": weekly,
            "world": world, "roots": roots, "partners": partners, "context": context}


@app.get("/api/attention")
def attention_atlas(limit: int = Query(300, ge=1, le=500)):
    """Reported events per million residents per week, against the median place in the same region."""
    if not has_table("country_context"):
        raise HTTPException(404, "run scripts/fetch_context.py and scripts/build_analytics.py first")
    return rows("SELECT country AS code, name, region, subregion, population, events_per_week, "
                "per_million_week, attention_ratio FROM country_context ORDER BY attention_ratio DESC LIMIT ?",
                [limit])


@app.get("/api/events")
def events(country: str = Query(..., min_length=2, max_length=3), week: dt.date = Query(...),
           limit: int = Query(6, ge=1, le=50)):
    """Most-mentioned source articles for one country and week."""
    out = rows("""
        SELECT date::DATE::VARCHAR AS date, url, mentions, events, root, "group" AS grp, actor1_name, actor2_name
        FROM top_events
        WHERE country = ? AND date >= ?::DATE AND date < ?::DATE + INTERVAL 7 DAY
        QUALIFY row_number() OVER (PARTITION BY url ORDER BY mentions DESC) = 1
        ORDER BY mentions DESC LIMIT ?""", [country.upper(), week.isoformat(), week.isoformat(), limit])
    for r in out:
        r["action"] = ROOT_NAMES.get(r["root"], "")
    return out


SERVICES = {  # name -> local port; the stack binds everything to localhost
    "HDFS NameNode": 9000, "HDFS DataNode": 9866, "Kafka": 9092, "Cassandra": 9042,
}


def _port_open(port: int) -> bool:
    import socket
    with socket.socket() as s:
        s.settimeout(0.3)
        return s.connect_ex(("127.0.0.1", port)) == 0


def _hdfs_summary(path: str) -> dict | None:
    """Live size of an HDFS directory via the NameNode's WebHDFS REST API (None if HDFS is down)."""
    import urllib.request
    url = f"http://127.0.0.1:9870/webhdfs/v1{path}?op=GETCONTENTSUMMARY"
    try:
        with urllib.request.urlopen(url, timeout=1.5) as r:
            s = json.loads(r.read())["ContentSummary"]
        return {"files": s["fileCount"], "bytes": s["length"]}
    except Exception:
        return None


# ---------- live: the speed layer's output, read from Cassandra ----------
# scripts/live_sql.py (or run_stream.py --live) keeps gdelt.country_day_live up to date from Kafka.
LIVE_TABLE = "country_day_live"
_cass = {"session": None}


def _cassandra():
    """One shared Cassandra session, opened on first use; 503 with a hint if Cassandra is down."""
    if _cass["session"] is None:
        if not _port_open(9042):
            raise HTTPException(503, "Cassandra is not running: start it with scripts/live_demo.sh start")
        from cassandra.cluster import Cluster
        _cass["session"] = Cluster(["127.0.0.1"]).connect()
    return _cass["session"]


def _usual_shares() -> dict:
    """Each place's median daily shares over the two-year history (same rule as live_sql's `usual`)."""
    if "usual" not in _cass:
        rs = rows("""SELECT country, median(conflict / total_events) AS conflict, median(protest / total_events) AS protest
                     FROM country_day WHERE total_events >= 20 GROUP BY 1""")
        _cass["usual"] = {r["country"]: r for r in rs}
    return _cass["usual"]


def _live_rows(sql: str, params=None) -> tuple[list, float]:
    import time as _t
    s = _cassandra()
    t = _t.perf_counter()
    try:
        out = list(s.execute(sql, params or []))
    except Exception as e:  # table not created yet, or Cassandra restarted under us
        _cass["session"] = None
        raise HTTPException(503, f"Cassandra query failed: {type(e).__name__}. Is the live stream running?") from e
    return out, (_t.perf_counter() - t) * 1000


@app.get("/api/live")
def live():
    """Today's places from the live table (a scan: fine for a few hundred rows), each against its usual level."""
    rs, ms = _live_rows(f"SELECT country, date, total_events, conflict, protest, cooperation FROM gdelt.{LIVE_TABLE}")
    if not rs:
        return {"day": None, "places": [], "query_ms": round(ms, 1), "rows_scanned": 0, "feed": _feed_state()}
    day = max(r.date for r in rs)
    usual = _usual_shares()
    places = []
    for r in rs:
        if r.date != day:
            continue
        u = usual.get(r.country) or {}
        share = r.conflict / r.total_events if r.total_events else 0
        places.append({"code": r.country, "name": countries.name(r.country), "events": r.total_events,
                       "conflict": r.conflict, "protest": r.protest, "cooperation": r.cooperation,
                       "conflict_share": share, "conflict_usual": u.get("conflict"),
                       "times_usual": share / u["conflict"] if u.get("conflict") else None})
    places.sort(key=lambda p: -p["events"])
    return {"day": str(day), "places": places, "query_ms": round(ms, 1), "rows_scanned": len(rs), "feed": _feed_state()}


@app.get("/api/live/{code}")
def live_place(code: str):
    """The query the table is designed for: every day of one place = one partition."""
    rs, ms = _live_rows(f"SELECT date, total_events, conflict, protest, cooperation FROM gdelt.{LIVE_TABLE} WHERE country = %s",
                        [code.upper()])
    return {"code": code.upper(), "name": countries.name(code.upper()), "query_ms": round(ms, 2),
            "cql": f"SELECT ... FROM gdelt.{LIVE_TABLE} WHERE country = '{code.upper()}'",
            "days": [{"date": str(r.date), "events": r.total_events, "conflict": r.conflict, "protest": r.protest,
                      "cooperation": r.cooperation} for r in rs]}


def _feed_state() -> dict:
    """Which GDELT 15-minute file the producer sent last (written by scripts/gdelt_live.py)."""
    p = Path(os.environ.get("GP_HOME", Path.home() / ".local/share/gdelt-pulse")) / "run" / "live_state.json"
    try:
        s = json.loads(p.read_text())
    except (OSError, ValueError):
        return {}
    name = (s.get("last_url") or "").rsplit("/", 1)[-1]
    stamp = f"{name[8:10]}:{name[10:12]} UTC, {name[6:8]}/{name[4:6]}" if len(name) >= 14 else None
    return {"last_file": name, "last_file_time": stamp, "files": s.get("files"), "events_sent": s.get("rows")}


@app.get("/live")
def live_page():
    return FileResponse(STATIC / "live.html")


@app.get("/api/pipeline")
def pipeline():
    """Everything the 'How it works' page shows: measured results of the last run plus live status."""
    live = {name: _port_open(port) for name, port in SERVICES.items()}
    hdfs = {d: _hdfs_summary(f"/gdelt/{d}") for d in ("raw", "silver", "gold", "mr")} if live["HDFS NameNode"] else {}
    return {
        "quality": load_json("quality.json"),
        "benchmarks": load_json("benchmarks.json"),
        "engine_check": load_json("engine_check.json"),
        "pandas_check": (load_json("timings.json") or {}).get("pandas_vs_spark"),
        "stream": load_json("stream_check.json"),
        "cassandra": load_json("cassandra_check.json"),
        "m1": load_json("m1_eval.json"),
        "m2": load_json("m2_eval.json"),
        "forward": load_json("forward_2026.json"),
        "scaling": load_json("scaling.json"),
        "live": live,
        "hdfs": hdfs,
    }


@app.get("/pipeline")
def pipeline_page():
    return FileResponse(STATIC / "pipeline.html")


# ---------- raw-data EDA: one staged GDELT day, read straight from its .gz by DuckDB ----------
STAGED = ROOT / "data" / "staged"
KIND_SQL = """CASE WHEN EventRootCode = '14' THEN 'protest'
  WHEN EventRootCode IN ('15','16','17','18','19','20') THEN 'conflict'
  WHEN EventRootCode IN ('03','04','05','06','07','08') THEN 'cooperation' ELSE 'other' END"""


@app.get("/api/eda/days")
def eda_days():
    return sorted(p.name[:8] for p in STAGED.glob("*.export.CSV.gz"))


@functools.lru_cache(maxsize=6)
def _eda(day: str) -> dict:
    con = duckdb.connect(":memory:")
    cols = ", ".join(f"'{c}': 'VARCHAR'" for c in ALL_COLUMNS)
    con.execute(f"""CREATE TABLE ev AS SELECT * FROM read_csv(?, delim='\t', header=false, quote='',
                    columns={{{cols}}}, ignore_errors=true)""", [str(STAGED / f"{day}.export.CSV.gz")])

    def q(sql, params=None):
        cur = con.execute(sql, params or [])
        names = [c[0] for c in cur.description]
        return [dict(zip(names, r, strict=True)) for r in cur.fetchall()]

    n = q("SELECT count(*) AS n FROM ev")[0]["n"]
    fill = q("SELECT " + ", ".join(f'count("{c}") AS "{c}"' for c in ALL_COLUMNS) + " FROM ev")[0]
    uniq = q("SELECT " + ", ".join(f'approx_count_distinct("{c}") AS "{c}"' for c in ALL_COLUMNS) + " FROM ev")[0]
    first = q("SELECT * FROM ev LIMIT 1")[0]
    columns = [{"name": c, "filled": fill[c] / n, "unique": uniq[c], "example": (first[c] or "")[:48]}
               for c in ALL_COLUMNS]
    con.execute(f"""CREATE TABLE e AS SELECT *, {KIND_SQL} AS kind,
        TRY_CAST(GoldsteinScale AS DOUBLE) AS gs, TRY_CAST(AvgTone AS DOUBLE) AS tone,
        TRY_CAST(NumMentions AS INT) AS ment,
        TRY_CAST(ActionGeo_Lat AS DOUBLE) AS lat, TRY_CAST(ActionGeo_Long AS DOUBLE) AS lon,
        date_diff('day', TRY_STRPTIME(SQLDATE, '%Y%m%d'), TRY_STRPTIME(left(DATEADDED, 8), '%Y%m%d')) AS lag,
        regexp_extract(SOURCEURL, 'https?://(?:www\\.)?([^/]+)', 1) AS site FROM ev""")
    places = q("""SELECT ActionGeo_CountryCode AS code, count(*) AS n FROM e
                  WHERE ActionGeo_CountryCode IS NOT NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 12""")
    for p in places:
        p["name"] = countries.name(p["code"])
    roots = q("SELECT EventRootCode AS code, count(*) AS n FROM e GROUP BY 1 ORDER BY 2 DESC LIMIT 12")
    for r in roots:
        r["name"] = ROOT_NAMES.get(r["code"], r["code"])
    sample = q(f"""SELECT GLOBALEVENTID, SQLDATE, Actor1Name, EventCode, {KIND_SQL} AS kind, Actor2Name,
                   ActionGeo_FullName, GoldsteinScale, NumMentions, AvgTone, SOURCEURL
                   FROM ev USING SAMPLE 12 ROWS (reservoir, 7)""")
    for r in sample:
        r["action"] = ROOT_NAMES.get((r["EventCode"] or "")[:2], "")
    examples = q("""SELECT * FROM ev WHERE Actor1Name IS NOT NULL AND Actor2Name IS NOT NULL
                    AND ActionGeo_FullName IS NOT NULL ORDER BY TRY_CAST(NumMentions AS INT) DESC LIMIT 8""")
    for x in examples:
        x["action"] = ROOT_NAMES.get(x["EventRootCode"], "")
    lag_days = q("""SELECT lag, count(*) AS n FROM e WHERE lag > 1 GROUP BY 1 ORDER BY 2 DESC LIMIT 5""")
    nd = q("""SELECT 1 - count(DISTINCT (SQLDATE, Actor1Code, Actor2Code, EventCode, ActionGeo_FullName))
              / count(*) AS r FROM e""")[0]["r"]
    return {
        "day": day, "rows": n, "columns": columns, "examples": examples, "sample": sample, "lag_days": lag_days,
        "kinds": q("SELECT kind, count(*) AS n FROM e GROUP BY 1 ORDER BY 2 DESC"),
        "quad": q("SELECT QuadClass AS code, count(*) AS n FROM e GROUP BY 1 ORDER BY 1"),
        "roots": roots, "places": places,
        "goldstein": q("SELECT round(gs) AS x, count(*) AS n FROM e WHERE gs IS NOT NULL GROUP BY 1 ORDER BY 1"),
        "tone": q("""SELECT greatest(-15, least(15, floor(tone))) AS x, count(*) AS n FROM e
                     WHERE tone IS NOT NULL GROUP BY 1 ORDER BY 1"""),
        "mentions": q("""SELECT CASE WHEN ment <= 1 THEN '1' WHEN ment <= 3 THEN '2–3' WHEN ment <= 9 THEN '4–9'
                         WHEN ment <= 30 THEN '10–30' WHEN ment <= 100 THEN '31–100' WHEN ment <= 1000 THEN '101–1,000'
                         ELSE '1,000+' END AS x, min(ment) AS o, count(*) AS n FROM e WHERE ment IS NOT NULL
                         GROUP BY 1 ORDER BY o"""),
        "lag": q("""SELECT CASE WHEN lag <= 0 THEN 'same day' WHEN lag = 1 THEN '1 day' WHEN lag <= 7 THEN '2–7 days'
                    WHEN lag <= 30 THEN '8–30 days' WHEN lag <= 365 THEN '1–12 months' ELSE 'over a year' END AS x,
                    min(lag) AS o, count(*) AS n FROM e WHERE lag IS NOT NULL GROUP BY 1 ORDER BY o"""),
        "sites": q("SELECT site, count(*) AS n FROM e WHERE site <> '' GROUP BY 1 ORDER BY 2 DESC LIMIT 10"),
        "n_sites": q("SELECT count(DISTINCT site) AS n FROM e")[0]["n"],
        "points": [[round(r["lat"], 1), round(r["lon"], 1), r["kind"]] for r in q(
            """SELECT lat, lon, kind FROM e WHERE lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180
               USING SAMPLE 15000 ROWS (reservoir, 3)""")],
        "quality": {"no_place": 1 - fill["ActionGeo_CountryCode"] / n, "no_actor1": 1 - fill["Actor1Code"] / n,
                    "no_actor2": 1 - fill["Actor2Code"] / n, "near_dup": nd,
                    "late": q("SELECT avg((lag > 7)::INT) AS r FROM e")[0]["r"]},
    }


@app.get("/api/eda")
def eda(day: str = Query(..., pattern=r"^\d{8}$")):
    if not (STAGED / f"{day}.export.CSV.gz").exists():
        raise HTTPException(404, f"no staged file for {day}")
    return _eda(day)


@app.get("/eda")
def eda_page():
    return FileResponse(STATIC / "eda.html")


@app.get("/globe")
def globe_page():
    return FileResponse(STATIC / "globe.html")


@app.get("/story")
def story_page():
    return FileResponse(STATIC / "story.html")


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


app.mount("/static", StaticFiles(directory=STATIC), name="static")
