#!/usr/bin/env python3
"""Stage 1 reducer: keep one record per event ID.

  --combine  output "id<TAB>key" once per id (same format as the input, so combiner-safe)
  default    output "key<TAB>1" once per id, ready for stage 2 (mapper `cat`, reducer.py)

If one ID carries different keys (should not happen in GDELT), the first in sort order wins,
the same choice in every run, so the result is deterministic.
"""
import sys


def dedupe(lines, combine: bool = False):
    cur = None
    for line in lines:
        event_id, key = line.rstrip("\n").rsplit("\t", 1)  # the near-dup key may hold any text but tabs
        if event_id != cur:
            cur = event_id
            yield f"{event_id}\t{key}" if combine else f"{key}\t1"


if __name__ == "__main__":
    for out in dedupe(sys.stdin, combine="--combine" in sys.argv[1:]):
        print(out)
