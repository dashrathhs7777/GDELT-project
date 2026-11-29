"""Near-duplicate events: how many distinct real-world events sit behind the coded records.

GDELT assigns a new GLOBALEVENTID to every article-level coding, so one protest reported by
ten outlets can appear as ten "events". Removing repeated IDs (what the batch job does) does
not touch this. Here a record is collapsed with others that share NEAR_DUP_KEY (schema.py):
same day, same two actor codes, same CAMEO event code, same place name. This follows the
duplicate definition of Hong et al. (2025, Data 10(10):158), at day resolution because GDELT
1.0 dates are daily.

The computation is exact over the whole slice while holding only about a week of keys:
the same key can recur in a later daily file (an event reported again the next day), but
never more than MAX_LAG_DAYS files later, because older records are dropped by the lag rule.
Files are read in date order, and a day's counts are final once the file MAX_LAG_DAYS + 1
days later has been read.

Output: one row per (country, date) with record counts and distinct-event counts per group.
"""
from __future__ import annotations

import glob
from collections import deque
from pathlib import Path

import numpy as np
import pandas as pd

from .local_aggregate import group_of
from .schema import MAX_LAG_DAYS

# column index -> name, the fields this needs (verified on 2024-04-01, see schema.py)
COLS = {0: "id", 1: "date", 5: "a1", 15: "a2", 26: "code", 28: "root", 50: "place", 51: "country", 56: "added"}
GROUPS = ("protest", "conflict", "cooperation", "other")


def read_file(path: str) -> pd.DataFrame:
    low = path.lower()
    comp = "zip" if low.endswith(".zip") else "gzip" if low.endswith(".gz") else None
    df = pd.read_csv(path, sep="\t", header=None, names=list(range(58)), usecols=list(COLS), dtype=str,
                     compression=comp, encoding_errors="replace", on_bad_lines="skip", quoting=3,
                     keep_default_na=False)
    return df.rename(columns=COLS)


def _key_hash(df: pd.DataFrame) -> np.ndarray:
    """64-bit hash of the near-duplicate key. Collisions at 1e8 keys: about 3e-4 expected pairs."""
    joined = df["date"] + "|" + df["a1"] + "|" + df["a2"] + "|" + df["code"] + "|" + df["place"]
    return pd.util.hash_pandas_object(joined, index=False, hash_key="gdelt_near_dup01").to_numpy()


def keep_rows(df: pd.DataFrame) -> pd.DataFrame:
    """The batch job's rules (schema.py): one row per ID, a place and a date, reported in time."""
    df = df.drop_duplicates("id")
    date = pd.to_datetime(df["date"], format="%Y%m%d", errors="coerce")
    added = pd.to_datetime(df["added"], format="%Y%m%d", errors="coerce")
    ok = date.notna() & (df["country"] != "") & ((added - date).dt.days <= MAX_LAG_DAYS)
    out = df[ok].copy()
    out["date"] = date[ok]
    out["group"] = group_of(out["root"])
    out["h"] = _key_hash(out.assign(date=out["date"].dt.strftime("%Y%m%d")))
    return out[["id", "country", "date", "group", "h"]]


def _count(rows: pd.DataFrame) -> pd.DataFrame:
    """rows: one per record -> per (country, date): records and distinct events, per group."""
    rec = rows.groupby(["country", "date", "group"]).size()
    dis = rows.drop_duplicates(["country", "date", "group", "h"]).groupby(["country", "date", "group"]).size()
    t = pd.concat({"records": rec, "distinct": dis}, axis=1).unstack("group", fill_value=0)
    t = t.reindex(columns=pd.MultiIndex.from_product([["records", "distinct"], GROUPS]), fill_value=0)
    t.columns = [f"{g}_{k}" if k == "distinct" else g for k, g in t.columns]
    t["total_events"] = t[list(GROUPS)].sum(axis=1)
    t["distinct_events"] = t[[f"{g}_distinct" for g in GROUPS]].sum(axis=1)
    return t.reset_index()


def run(files: list[str]) -> pd.DataFrame:
    """Exact record and distinct-event counts per country-day over all `files` (daily, any order)."""
    files = sorted(files, key=lambda f: Path(f).name)  # YYYYMMDD names sort by date
    # Repeated IDs are dropped too, as in the batch job. Only the IDs of the last few files are
    # remembered: GDELT IDs increase over time, and the whole-slice check (scripts/run_pipeline.py)
    # found no repeats at all, so a window keeps memory flat without changing the result.
    recent_ids: deque[np.ndarray] = deque(maxlen=MAX_LAG_DAYS + 1)  # sorted int64 IDs per file
    buffer: pd.DataFrame | None = None
    done = []
    for f in files:
        rows = keep_rows(read_file(f))
        ids = pd.to_numeric(rows["id"], errors="coerce").fillna(-1).astype("int64").to_numpy()
        if recent_ids:  # np.isin on sorted integer arrays: ~100x faster than isin on a set of strings
            repeat = np.isin(ids, np.concatenate(recent_ids)) & (ids >= 0)
            rows, ids = rows[~repeat], ids[~repeat]
        recent_ids.append(np.sort(ids[ids >= 0]))
        buffer = rows if buffer is None else pd.concat([buffer, rows], ignore_index=True)
        day = pd.Timestamp(Path(f).name[:8])
        final = buffer["date"] < day - pd.Timedelta(days=MAX_LAG_DAYS)  # no later file can add to these
        if final.any():
            done.append(_count(buffer[final]))
            buffer = buffer[~final]
    if buffer is not None and len(buffer):
        done.append(_count(buffer))
    if not done:
        raise SystemExit("no usable rows in the given files")
    out = pd.concat(done, ignore_index=True)
    # a (country, date) can only be split across flushes if its rows were flushed at different times,
    # which the date cut-off prevents; the groupby is a cheap guarantee rather than a fix.
    return out.groupby(["country", "date"], as_index=False).sum()


def redundancy(t: pd.DataFrame) -> float:
    """Share of records that are near-duplicates of another record: 1 - distinct / records."""
    return float(1 - t["distinct_events"].sum() / t["total_events"].sum())


def default_files(root: Path) -> list[str]:
    return sorted(glob.glob(str(root / "data" / "staged" / "*.export.CSV.gz"))) or \
        sorted(glob.glob(str(root / "data" / "raw" / "*.export.CSV.zip")))
