"""Build the data for the /globe page from one week of raw GDELT files.

Every point on the globe is a real GDELT coordinate (ActionGeo_Lat / ActionGeo_Long, the place
the event happened as geocoded by GDELT from the article text). Nothing is placed by hand.

    python scripts/build_globe.py --start 2024-06-24          # default: the Kenya finance-bill week

Output: app/static/globe/data.json
  cells    events binned to a 1-degree grid: [lat, lon, events, protest, conflict]
  stories  the most-mentioned events of the week, with their coordinates and source article
  places   each place's centre (median event coordinate) and its z-scores for that week
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
STAGED = ROOT / "data" / "staged"
OUT = ROOT / "app" / "static" / "globe" / "data.json"

# 0-based column positions in a GDELT 1.0 daily export (see src/gdelt_pulse/pipeline/schema.py)
COLS = {0: "id", 1: "date", 6: "a1", 16: "a2", 28: "root", 31: "mentions",
        50: "place", 51: "cc", 53: "lat", 54: "lon", 57: "url"}
ROOT_NAMES = {14: "Protest", 15: "Show of force", 16: "Reduce relations", 17: "Coerce",
              18: "Assault", 19: "Fight", 20: "Mass violence", 1: "Statement", 2: "Appeal",
              3: "Intent to cooperate", 4: "Consult", 5: "Diplomatic cooperation",
              6: "Material cooperation", 7: "Aid", 8: "Yield", 9: "Investigate", 10: "Demand",
              11: "Disapprove", 12: "Reject", 13: "Threaten"}


def kind(root: pd.Series) -> pd.Series:
    return np.select([root == 14, root.between(15, 20)], ["protest", "conflict"], "other")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2024-06-24", help="Monday of the week")
    ap.add_argument("--stories", type=int, default=160)
    a = ap.parse_args()
    start = dt.date.fromisoformat(a.start)
    days = [start + dt.timedelta(d) for d in range(7)]

    parts = []
    for d in days:
        f = STAGED / f"{d:%Y%m%d}.export.CSV.gz"
        if not f.exists():
            print("missing", f.name)
            continue
        df = pd.read_csv(f, sep="\t", header=None, usecols=list(COLS), names=None,
                         dtype=str, quoting=3, on_bad_lines="skip")
        df.columns = [COLS[c] for c in df.columns]
        parts.append(df)
    ev = pd.concat(parts, ignore_index=True)
    n_raw = len(ev)
    for c in ("lat", "lon", "mentions", "root"):
        ev[c] = pd.to_numeric(ev[c], errors="coerce")
    ev = ev.dropna(subset=["lat", "lon", "root"])
    ev = ev[(ev.lat.abs() <= 90) & (ev.lon.abs() <= 180) & ~((ev.lat == 0) & (ev.lon == 0))]
    ev = ev.drop_duplicates("id")
    ev["kind"] = kind(ev.root)
    print(f"{n_raw:,} rows read, {len(ev):,} with a coordinate")

    # 1-degree grid: the continents appear from where news happens, no map image needed
    g = ev.assign(la=np.floor(ev.lat) + 0.5, lo=np.floor(ev.lon) + 0.5)
    cells = (g.groupby(["la", "lo"]).agg(events=("id", "size"),
                                         protest=("kind", lambda s: int((s == "protest").sum())),
                                         conflict=("kind", lambda s: int((s == "conflict").sum())))
             .reset_index())
    cells = [[r.la, r.lo, int(r.events), int(r.protest), int(r.conflict)] for r in cells.itertuples()]

    # the most-mentioned events, one per source article
    top = (ev.sort_values("mentions", ascending=False).drop_duplicates("url")
             .head(a.stories))
    stories = [{"lat": round(r.lat, 3), "lon": round(r.lon, 3), "date": r.date, "cc": r.cc,
                "place": r.place, "kind": r.kind, "action": ROOT_NAMES.get(int(r.root), ""),
                "a1": r.a1 if isinstance(r.a1, str) else "", "a2": r.a2 if isinstance(r.a2, str) else "",
                "mentions": int(r.mentions), "url": r.url} for r in top.itertuples()]

    # place centres + that week's departure from the place's own normal (gold table)
    centre = ev.groupby("cc")[["lat", "lon"]].median()
    wk = pd.read_parquet(ROOT / "data" / "processed" / "country_week.parquet")
    wk = wk[pd.to_datetime(wk.week).dt.date == start]
    ctx = pd.read_parquet(ROOT / "data" / "processed" / "country_context.parquet")[["country", "name"]]
    wk = wk.merge(ctx, on="country", how="left").merge(centre, left_on="country", right_index=True)
    places = [{"cc": r.country, "name": r.name if isinstance(r.name, str) else r.country,
               "lat": round(r.lat, 2), "lon": round(r.lon, 2), "events": int(r.total_events),
               "protest_z": None if pd.isna(r.protest_z) else round(float(r.protest_z), 2),
               "conflict_z": None if pd.isna(r.conflict_z) else round(float(r.conflict_z), 2),
               "protest_share": round(float(r.protest_share), 4),
               "conflict_share": round(float(r.conflict_share), 4)}
              for r in wk.itertuples()]

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(json.dumps({"week": a.start, "rows": n_raw, "located": len(ev),
                               "cells": cells, "stories": stories, "places": places},
                              separators=(",", ":")))
    print(f"{len(cells):,} grid cells, {len(stories)} stories, {len(places)} places -> {OUT.relative_to(ROOT)}"
          f" ({OUT.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
