"""Fetch the outside context datasets into data/external/ and log where each came from.

All four are small CSVs on GitHub (a few hundred KB each). See
src/gdelt_pulse/reference/context.py for what each one is used for.
"""
import csv
import datetime as dt
from pathlib import Path

import requests

EXT = Path(__file__).resolve().parents[1] / "data" / "external"
SOURCES = {
    "country-codes.csv": "https://raw.githubusercontent.com/datasets/country-codes/main/data/country-codes.csv",
    "population.csv": "https://raw.githubusercontent.com/datasets/population/main/data/population.csv",
    "gdp.csv": "https://raw.githubusercontent.com/datasets/gdp/main/data/gdp.csv",
    "country-borders.csv": "https://raw.githubusercontent.com/geodatasource/country-borders/master/GEODATASOURCE-COUNTRY-BORDERS.CSV",
}

if __name__ == "__main__":
    EXT.mkdir(parents=True, exist_ok=True)
    rows = []
    for name, url in SOURCES.items():
        r = requests.get(url, timeout=60)
        r.raise_for_status()
        (EXT / name).write_bytes(r.content)
        rows.append([url, name, len(r.content), dt.datetime.now(dt.timezone.utc).replace(tzinfo=None).isoformat()])
        print(f"{name}: {len(r.content) / 1e3:.0f} KB")
    with open(EXT / "manifest.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["url", "file", "bytes", "downloaded_utc"])
        w.writerows(rows)
