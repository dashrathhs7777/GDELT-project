"""Download GDELT 1.0 daily event files and log provenance (size, URL, timestamp).

GDELT 1.0 daily files: http://data.gdeltproject.org/events/YYYYMMDD.export.CSV.zip

Downloads are resumable (existing files are skipped), atomic (written to *.part then
renamed, so an interrupted run never leaves a half file that looks complete) and run a
few at a time, because one day is only 4-9 MB.
"""
from __future__ import annotations

import csv
import datetime as dt
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

BASE = "http://data.gdeltproject.org/events/{date}.export.CSV.zip"
RAW = Path(__file__).resolve().parents[3] / "data" / "raw"
MANIFEST = RAW / "manifest.csv"
_LOCK = threading.Lock()


def download_day(day: dt.date, out_dir: Path = RAW, retries: int = 3) -> Path | None:
    out_dir.mkdir(parents=True, exist_ok=True)
    url = BASE.format(date=day.strftime("%Y%m%d"))
    dest = out_dir / Path(url).name
    if dest.exists():
        return dest
    part = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, stream=True, timeout=60)
            if r.status_code == 404:
                print(f"skip {url} -> HTTP 404 (no file for this day)")
                return None
            r.raise_for_status()
            with open(part, "wb") as f:
                for chunk in r.iter_content(1 << 20):
                    f.write(chunk)
            part.replace(dest)
            _log(url, dest, out_dir)
            return dest
        except requests.RequestException as e:
            print(f"retry {attempt}/{retries} {url}: {e}")
            time.sleep(2 * attempt)
    part.unlink(missing_ok=True)
    return None


def _log(url: str, path: Path, out_dir: Path = RAW) -> None:
    manifest = out_dir / MANIFEST.name
    with _LOCK:
        new = not manifest.exists()
        with open(manifest, "a", newline="") as f:
            w = csv.writer(f)
            if new:
                w.writerow(["url", "file", "bytes", "downloaded_utc"])
            w.writerow([url, path.name, path.stat().st_size,
                        dt.datetime.now(dt.timezone.utc).replace(tzinfo=None).isoformat()])


def download_range(start: dt.date, days: int, workers: int = 6, out_dir: Path = RAW) -> list[Path]:
    dates = [start + dt.timedelta(days=i) for i in range(days)]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        got = list(pool.map(lambda d: download_day(d, out_dir), dates))
    return sorted(p for p in got if p)
