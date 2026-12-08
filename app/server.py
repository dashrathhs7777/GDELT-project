"""Civilization Pulse: read API + static interface.

Serving layer: DuckDB over the gold Parquet tables written by the Spark job. Every
endpoint is a small, indexed-by-country read; nothing here touches event-level data.

Run: python -m uvicorn app.server:app --port 8000     (from the project root)
"""
from __future__ import annotations

import datetime as dt
import json
import sys
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gdelt_pulse.analytics.pulse import MEASURES, MIN_WEEK_EVENTS  # noqa: E402
from gdelt_pulse.pipeline.schema import ROOT_NAMES  # noqa: E402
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
        "live": live,
        "hdfs": hdfs,
    }


@app.get("/pipeline")
def pipeline_page():
    return FileResponse(STATIC / "pipeline.html")


@app.get("/")
def index():
    return FileResponse(STATIC / "index.html")


app.mount("/static", StaticFiles(directory=STATIC), name="static")
