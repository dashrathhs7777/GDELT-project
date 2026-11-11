#!/usr/bin/env python3
"""Hadoop Streaming reducer (also usable as combiner): sum counts per key.

Input/output format is identical ("key<TAB>count"), so it is combiner-safe.
Input must be sorted by key (Hadoop guarantees this).
"""
import sys


def reduce_lines(lines):
    cur, total = None, 0
    for line in lines:
        key, n = line.rstrip("\n").split("\t")
        if key != cur:
            if cur is not None:
                yield f"{cur}\t{total}"
            cur, total = key, 0
        total += int(n)
    if cur is not None:
        yield f"{cur}\t{total}"


if __name__ == "__main__":
    for out in reduce_lines(sys.stdin):
        print(out)
