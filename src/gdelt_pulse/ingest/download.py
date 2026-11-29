"""Download GDELT 1.0 daily event files and log provenance (size, URL, timestamp).

GDELT 1.0 daily files: http://data.gdeltproject.org/events/YYYYMMDD.export.CSV.zip

Downloads are resumable (existing files are skipped), atomic (written to *.part, checked,
then renamed, so an interrupted or truncated transfer never leaves a file that looks complete)
and run a few at a time, because one day is only 4-9 MB.

Every day ends in one of three states, and the caller is told which:
  ok        the zip is on disk and its CRC checks pass
  missing   the server answered 404: GDELT has no file for that day (a real gap)
  failed    network errors or a corrupt zip after all retries: rerun to fill it in
"""
from __future__ import annotations

import csv
import datetime as dt
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import requests

BASE = "http://data.gdeltproject.org/events/{date}.export.CSV.zip"
RAW = Path(__file__).resolve().parents[3] / "data" / "raw"
MANIFEST = RAW / "manifest.csv"
_LOCK = threading.Lock()


class MissingAtSource(Exception):
    """GDELT has no file for this day (HTTP 404)."""


def check_zip(path: Path) -> None:
    """Raise zipfile.BadZipFile unless `path` is a complete zip holding exactly one readable member."""
    with zipfile.ZipFile(path) as z:
        members = z.infolist()
        if len(members) != 1:
            raise zipfile.BadZipFile(f"expected one member, found {len(members)}")
        bad = z.testzip()  # reads every byte and checks the CRC
        if bad is not None:
            raise zipfile.BadZipFile(f"CRC error in {bad}")


def download_day(day: dt.date, out_dir: Path = RAW, retries: int = 3, timeout: int = 60) -> Path:
    """Fetch one day. Returns the file; raises MissingAtSource on 404, or the last error."""
    out_dir.mkdir(parents=True, exist_ok=True)
    url = BASE.format(date=day.strftime("%Y%m%d"))
    dest = out_dir / Path(url).name
    if dest.exists():
        return dest
    part = dest.with_suffix(dest.suffix + ".part")
    err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=timeout) as r:
                if r.status_code == 404:
                    raise MissingAtSource(url)
                r.raise_for_status()
                with open(part, "wb") as f:
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
            check_zip(part)
            part.replace(dest)
            _log(url, dest, out_dir)
            return dest
        except MissingAtSource:
            part.unlink(missing_ok=True)
            raise
        except (requests.RequestException, zipfile.BadZipFile, OSError) as e:
            err = e
            print(f"retry {attempt}/{retries} {url}: {e}")
            time.sleep(2 * attempt)
    part.unlink(missing_ok=True)
    assert err is not None
    raise err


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


@dataclass
class Result:
    files: list[Path] = field(default_factory=list)
    missing: list[dt.date] = field(default_factory=list)          # 404 at the source
    failed: dict[dt.date, str] = field(default_factory=dict)      # worth a rerun

    @property
    def complete(self) -> bool:
        return not self.failed


def download_dates(dates: list[dt.date], workers: int = 6, out_dir: Path = RAW, **kw) -> Result:
    def one(d: dt.date):
        try:
            return d, download_day(d, out_dir, **kw), None
        except MissingAtSource:
            return d, None, "missing"
        except Exception as e:  # noqa: BLE001 - reported per day, the others carry on
            return d, None, f"{type(e).__name__}: {e}"

    res = Result()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for d, path, problem in pool.map(one, dates):
            if path:
                res.files.append(path)
            elif problem == "missing":
                res.missing.append(d)
            else:
                res.failed[d] = problem
    res.files.sort()
    return res


def download_range(start: dt.date, days: int, workers: int = 6, out_dir: Path = RAW) -> Result:
    return download_dates([start + dt.timedelta(days=i) for i in range(days)], workers, out_dir)
