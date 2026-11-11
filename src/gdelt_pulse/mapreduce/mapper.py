#!/usr/bin/env python3
"""Hadoop Streaming mapper: GDELT 1.0 TSV -> "country|month|group<TAB>1".

One composite key field so Hadoop's sort/group (first tab field) puts every record of a
(country, month, group) together. Column indices: 1=SQLDATE, 28=EventRootCode,
51=ActionGeo_CountryCode (verify vs real data in task 5).
"""
import datetime
import sys

PROTEST, CONFLICT, COOP = {"14"}, {"15", "16", "17", "18", "19", "20"}, {"03", "04", "05", "06", "07", "08"}


def classify(root: str) -> str:
    if root in PROTEST:
        return "protest"
    if root in CONFLICT:
        return "conflict"
    if root in COOP:
        return "cooperation"
    return "other"


MAX_LAG_DAYS = 7  # keep identical to pipeline/schema.py


def _ordinal(yyyymmdd: str) -> int:
    return datetime.date(int(yyyymmdd[:4]), int(yyyymmdd[4:6]), int(yyyymmdd[6:8])).toordinal()


def map_line(line: str):
    f = line.rstrip("\n").split("\t")
    if len(f) < 57 or not f[1] or not f[51]:
        return None
    try:
        if _ordinal(f[56]) - _ordinal(f[1]) > MAX_LAG_DAYS:  # late-reported old event
            return None
    except (ValueError, IndexError):
        return None
    return f"{f[51]}|{f[1][:6]}|{classify(f[28])}\t1"


if __name__ == "__main__":
    for line in sys.stdin:
        out = map_line(line)
        if out:
            print(out)
