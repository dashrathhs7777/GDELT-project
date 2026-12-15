"""Live feed: GDELT 2.0 publishes a new event file every 15 minutes; push each one into Kafka.

This turns the Kafka step from a replay of old days into a real stream. The stream job
(pipeline/stream_job.py) does not change: this module converts each GDELT 2.0 row to the
GDELT 1.0 column layout the rest of the project uses, so batch, replay and live rows are
parsed by the same code.

  http://data.gdeltproject.org/gdeltv2/lastupdate.txt   three lines "<bytes> <md5> <url>":
      the newest .export.CSV.zip (events), .mentions.CSV.zip and .gkg.csv.zip

GDELT 2.0 event rows have 61 columns; GDELT 1.0 rows have 58. Columns 0-34 (event and actor
fields) are identical. Each of the three geography blocks (Actor1Geo, Actor2Geo, ActionGeo)
gained an ADM2Code field after ADM1Code, at 39, 47 and 55; and DATEADDED became
YYYYMMDDHHMMSS. Dropping the three ADM2 columns and cutting DATEADDED to the day gives a
GDELT 1.0 row (GDELT Event Codebook V2.0).
"""
from __future__ import annotations

import hashlib
import io
import json
import zipfile
from dataclasses import dataclass
from pathlib import Path

import requests

LASTUPDATE = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"
V2_COLUMNS = 61
V2_ADM2 = (39, 47, 55)      # Actor1Geo_ADM2Code, Actor2Geo_ADM2Code, ActionGeo_ADM2Code
V2_DATEADDED = 59


@dataclass(frozen=True)
class Update:
    url: str
    size: int
    md5: str


def parse_lastupdate(text: str) -> Update:
    """The events line of lastupdate.txt."""
    for line in text.splitlines():
        parts = line.split()
        if len(parts) == 3 and parts[2].endswith(".export.CSV.zip"):
            return Update(url=parts[2], size=int(parts[0]), md5=parts[1])
    raise ValueError("no .export.CSV.zip line in lastupdate.txt")


def v2_to_v1(line: str) -> str | None:
    """One GDELT 2.0 event row -> the same event in GDELT 1.0 layout, or None if malformed."""
    f = line.rstrip("\r\n").split("\t")
    if len(f) != V2_COLUMNS:
        return None
    f[V2_DATEADDED] = f[V2_DATEADDED][:8]
    for i in sorted(V2_ADM2, reverse=True):
        del f[i]
    return "\t".join(f)


def _rows(body: bytes, url: str) -> list[str]:
    """Unzip one 15-minute file (the zip's own CRC check runs on read) -> GDELT 1.0 rows."""
    with zipfile.ZipFile(io.BytesIO(body)) as z:
        if z.testzip() is not None:
            raise ValueError(f"{url}: corrupt zip")
        text = z.read(z.infolist()[0]).decode("utf-8", errors="replace")
    rows = [v2_to_v1(x) for x in text.splitlines() if x]
    return [x for x in rows if x]


def fetch(update: Update, timeout: int = 60) -> list[str]:
    """Download one 15-minute file, check size and MD5, return its rows in GDELT 1.0 layout."""
    r = requests.get(update.url, timeout=timeout)
    r.raise_for_status()
    body = r.content
    if len(body) != update.size or hashlib.md5(body).hexdigest() != update.md5:  # noqa: S324 - GDELT publishes MD5
        raise ValueError(f"{update.url}: size or MD5 does not match lastupdate.txt")
    return _rows(body, update.url)


def earlier_urls(url: str, n: int) -> list[str]:
    """The n event files published before `url`, oldest first (files are every 15 minutes:
    .../gdeltv2/YYYYMMDDHHMMSS.export.CSV.zip)."""
    import datetime as dt

    base, name = url.rsplit("/", 1)
    t = dt.datetime.strptime(name[:14], "%Y%m%d%H%M%S")
    return [f"{base}/{(t - dt.timedelta(minutes=15 * k)):%Y%m%d%H%M%S}.export.CSV.zip" for k in range(n, 0, -1)]


def backfill(send, flush=lambda: None, n: int = 8, timeout: int = 60) -> int:
    """Send the n files before the newest one (about n/4 hours of events), so a stream that
    has just started has something to show. No MD5 is published for older files, so only the
    zip's CRC is checked; a missing file (GDELT skips some) is reported and skipped. The newest
    file itself is left to poll_once. Returns the number of rows sent."""
    r = requests.get(LASTUPDATE, timeout=timeout)
    r.raise_for_status()
    total = 0
    for url in earlier_urls(parse_lastupdate(r.text).url, n):
        got = requests.get(url, timeout=timeout)
        if got.status_code == 404:
            print(f"backfill: {url.rsplit('/', 1)[1]} not published, skipped", flush=True)
            continue
        got.raise_for_status()
        rows = _rows(got.content, url)
        for line in rows:
            send(line[: line.index("\t")], line)
        total += len(rows)
        print(f"backfill: {url.rsplit('/', 1)[1]} {len(rows):,} events", flush=True)
    flush()
    return total


class State:
    """Remembers the last file sent, so a restarted poller neither skips nor resends a file."""

    def __init__(self, path: Path):
        self.path = path
        self.data = json.loads(path.read_text()) if path.exists() else {"last_url": None, "files": 0, "rows": 0}

    def seen(self, url: str) -> bool:
        return self.data["last_url"] == url

    def done(self, url: str, rows: int) -> None:
        self.data.update(last_url=url, files=self.data["files"] + 1, rows=self.data["rows"] + rows)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=1))
        tmp.replace(self.path)


def poll_once(state: State, send, flush=lambda: None, timeout: int = 60) -> int:
    """Check lastupdate.txt; if there is a new file, send its rows with `send(key, line)`.

    Returns the number of rows sent (0 if nothing new). The state is saved only after every
    row was sent and `flush` confirmed delivery, so a crash means the file is sent again (at
    least once); the stream job's dedupe on GLOBALEVENTID makes that harmless.
    """
    r = requests.get(LASTUPDATE, timeout=timeout)
    r.raise_for_status()
    update = parse_lastupdate(r.text)
    if state.seen(update.url):
        return 0
    rows = fetch(update, timeout)
    for line in rows:
        send(line[: line.index("\t")], line)
    flush()
    state.done(update.url, len(rows))
    return len(rows)
