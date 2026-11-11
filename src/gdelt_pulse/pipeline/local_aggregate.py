"""Local (pandas) fallback aggregator: raw GDELT zips -> country-day Parquet.

NOT the BDA deliverable (that is the Spark/MapReduce pipeline). It exists so the dashboard
and tests can run on real data before the Docker stack is up, and as a correctness oracle:
Spark/MapReduce outputs should match these counts on the same files.

Run: python scripts/local_aggregate.py   (writes data/processed/country_day_pandas.parquet)
"""
from __future__ import annotations

import glob
from pathlib import Path

import pandas as pd

from .schema import PROTEST_ROOTS, CONFLICT_ROOTS, COOPERATION_ROOTS, MAX_LAG_DAYS

ROOT = Path(__file__).resolve().parents[3]
# column index -> name (verified against real data, see schema.py)
COLS = {0: "id", 1: "date", 28: "root", 30: "goldstein", 33: "articles", 34: "tone",
        51: "country", 56: "added"}


def group_of(root: pd.Series) -> pd.Series:
    g = pd.Series("other", index=root.index)
    g[root.isin(COOPERATION_ROOTS)] = "cooperation"
    g[root.isin(CONFLICT_ROOTS)] = "conflict"
    g[root.isin(PROTEST_ROOTS)] = "protest"
    return g


def read_file(path: str) -> pd.DataFrame:
    # names=range(58) fixes the width up front: pandas otherwise infers it from the first
    # line, and a daily file that opens with a short (malformed) row then fails to load.
    low = path.lower()
    comp = "zip" if low.endswith(".zip") else "gzip" if low.endswith(".gz") else None
    df = pd.read_csv(path, sep="\t", header=None, names=list(range(58)), usecols=list(COLS),
                     dtype=str, compression=comp, encoding_errors="replace", on_bad_lines="skip",
                     quoting=3)  # 3 = QUOTE_NONE: a stray quote in a name must not swallow rows
    return df.rename(columns=COLS)


def aggregate_frame(df: pd.DataFrame) -> pd.DataFrame:
    df = df.drop_duplicates("id")
    df = df[df["country"].notna() & (df["country"] != "") & df["date"].notna()].copy()
    df["date"] = pd.to_datetime(df["date"], format="%Y%m%d", errors="coerce")
    df = df[df["date"].notna()]
    added = pd.to_datetime(df["added"], format="%Y%m%d", errors="coerce")
    df = df[(added - df["date"]).dt.days <= MAX_LAG_DAYS]  # drop late-reported old events
    for c in ("goldstein", "articles", "tone"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df["group"] = group_of(df["root"].fillna(""))
    counts = (df.groupby(["country", "date", "group"]).size().unstack("group", fill_value=0)
                .reindex(columns=["protest", "conflict", "cooperation", "other"], fill_value=0))
    sums = df.groupby(["country", "date"]).agg(
        total_events=("id", "size"), sum_goldstein=("goldstein", "sum"),
        sum_tone=("tone", "sum"), sum_articles=("articles", "sum"))
    return counts.join(sums).reset_index()


def run(raw_glob: str | None = None, out: Path | None = None) -> pd.DataFrame:
    """Aggregate file by file and add the partial results, so memory stays at one day.

    Because sums are stored (not averages), adding per-file aggregates is exact. Duplicate
    event IDs are removed within a file only; the Spark job removes them across the whole slice.
    """
    files = sorted(glob.glob(raw_glob or str(ROOT / "data" / "raw" / "*.export.CSV*")))
    if not files:
        raise SystemExit("no raw files; run scripts/pilot_download.py first")
    parts = pd.concat([aggregate_frame(read_file(f)) for f in files], ignore_index=True)
    agg = parts.groupby(["country", "date"], as_index=False).sum(numeric_only=True)
    out = out or ROOT / "data" / "processed" / "country_day_pandas.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    agg.to_parquet(out, index=False)
    print(f"{len(files)} files -> {len(agg)} country-day rows -> {out}")
    return agg
