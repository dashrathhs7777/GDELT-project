"""Kafka topic -> Spark Structured Streaming -> Cassandra.

  python scripts/run_stream.py          replay: process what is in the topic, compare with batch, stop
  python scripts/run_stream.py --live   keep running (one micro-batch a minute) for scripts/gdelt_live.py
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gdelt_pulse.pipeline.stream_job import check_against_batch, run  # noqa: E402

if __name__ == "__main__":
    if "--live" in sys.argv[1:]:
        run(live=True)  # runs until stopped
    else:
        res = run()
        res["check"] = check_against_batch()
        (ROOT / "data" / "processed" / "stream_check.json").write_text(json.dumps(res, indent=2))
        print(json.dumps(res, indent=2))
