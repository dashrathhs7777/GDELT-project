"""Pilot: download a few days, report size. Decide the real slice from this."""
import argparse
import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from gdelt_pulse.ingest.download import download_range  # noqa: E402

p = argparse.ArgumentParser()
p.add_argument("--start", default="2024-01-01")
p.add_argument("--days", type=int, default=3)
a = p.parse_args()

files = download_range(dt.date.fromisoformat(a.start), a.days)
total = sum(f.stat().st_size for f in files)
print(f"{len(files)} files, {total / 1e6:.1f} MB compressed")
