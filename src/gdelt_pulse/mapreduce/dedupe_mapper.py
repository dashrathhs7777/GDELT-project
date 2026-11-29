#!/usr/bin/env python3
"""Stage 1 of the two-stage MapReduce job: GDELT TSV -> "<key><TAB>country|month|group".

  default   key = GLOBALEVENTID: drops repeated copies of the same record
  --near    key = day|actor1|actor2|event code|place (schema.NEAR_DUP_KEY): collapses the
            several article-level codings of one real-world event into one

Keying this way makes Hadoop's shuffle bring every copy to the same reducer, which keeps one.
Same row filters as mapper.py (one rule set, imported from it).
"""
import sys

try:
    from mapper import map_line  # as shipped by Hadoop Streaming (-files)
except ImportError:  # imported as a package (tests)
    from gdelt_pulse.mapreduce.mapper import map_line


# SQLDATE, Actor1Code, Actor2Code, EventCode, ActionGeo_FullName (keep in step with schema.py)
NEAR_DUP_COLS = (1, 5, 15, 26, 50)


def map_line_by_id(line: str, near: bool = False):
    out = map_line(line)
    if out is None:
        return None
    f = line.rstrip("\n").split("\t")
    key = "|".join(f[i] for i in NEAR_DUP_COLS) if near else f[0]
    if not key:
        return None
    return f"{key}\t{out.split(chr(9), 1)[0]}"


if __name__ == "__main__":
    near = "--near" in sys.argv[1:]
    for line in sys.stdin:
        out = map_line_by_id(line, near)
        if out:
            print(out)
