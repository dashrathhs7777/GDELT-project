"""Download GDELT 1.0 daily event files for a date range (resumable; existing files are skipped).

Examples
  python scripts/pilot_download.py --start 2024-01-01 --days 3              # pilot
  python scripts/pilot_download.py --start 2024-01-01 --end 2025-12-31      # 2-year slice

Exits with status 1 if any day failed (network or corrupt file), so a scheduled or scripted run
notices; rerunning fetches only what is still missing. Days GDELT itself does not have (HTTP 404)
are listed but do not count as a failure.
"""
import argparse
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from gdelt_pulse.ingest.download import download_range  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--start", default="2024-01-01")
p.add_argument("--days", type=int, default=3, help="number of days from --start (ignored if --end is given)")
p.add_argument("--end", help="last day to fetch, inclusive (YYYY-MM-DD)")
p.add_argument("--workers", type=int, default=6)
a = p.parse_args()

start = dt.date.fromisoformat(a.start)
days = (dt.date.fromisoformat(a.end) - start).days + 1 if a.end else a.days
if days < 1:
    p.error("--end is before --start")
res = download_range(start, days, workers=a.workers)
total = sum(f.stat().st_size for f in res.files)
print(f"{len(res.files)} of {days} files present, {total / 1e6:.1f} MB compressed")
if res.missing:
    print(f"not published by GDELT (404): {', '.join(str(d) for d in sorted(res.missing))}")
if res.failed:
    print(f"FAILED, rerun to retry ({len(res.failed)}):")
    for d, why in sorted(res.failed.items()):
        print(f"  {d}: {why}")
    sys.exit(1)
