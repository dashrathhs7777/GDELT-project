"""Stage raw GDELT zips as gzip so Hadoop and Spark can read them.

Neither engine can open .zip archives, but both read .gz transparently. The raw zips stay
untouched in data/raw (provenance); this writes one .gz per day to data/staged, which is
what gets copied to HDFS. gzip is not splittable, which is fine here: one day is one file
of 25-60 MB uncompressed, well under an HDFS block, so each file is one input split.

Run: python scripts/stage.py
"""
from __future__ import annotations

import gzip
import shutil
import zipfile
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
RAW = ROOT / "data" / "raw"
STAGED = ROOT / "data" / "staged"


def stage_one(src: Path, out_dir: Path = STAGED) -> tuple[str, int]:
    """Re-compress one zip as gz. Returns (file name, uncompressed bytes)."""
    dest = out_dir / src.name.replace(".CSV.zip", ".CSV.gz")
    with zipfile.ZipFile(src) as z:
        info = z.infolist()[0]
        if dest.exists():
            return dest.name, info.file_size
        part = dest.with_suffix(".part")
        with z.open(info) as fin, gzip.open(part, "wb", compresslevel=4) as fout:
            shutil.copyfileobj(fin, fout, 1 << 20)
        part.replace(dest)
    return dest.name, info.file_size


def run(raw_dir: Path = RAW, out_dir: Path = STAGED, workers: int = 4) -> int:
    out_dir.mkdir(parents=True, exist_ok=True)
    zips = sorted(raw_dir.glob("*.export.CSV.zip"))
    if not zips:
        raise SystemExit("no raw zips; run scripts/pilot_download.py first")
    with ProcessPoolExecutor(workers) as pool:
        done = list(pool.map(stage_one, zips, [out_dir] * len(zips)))
    total = sum(n for _, n in done)
    print(f"staged {len(done)} files, {total / 1e9:.2f} GB uncompressed -> {out_dir}")
    return total
