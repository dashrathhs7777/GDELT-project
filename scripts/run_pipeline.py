"""Spark batch pipeline. Examples:
  python scripts/run_pipeline.py                                   # local files, data/staged -> data/warehouse
  python scripts/run_pipeline.py --raw 'hdfs://localhost:9000/gdelt/raw/*.gz' --warehouse hdfs://localhost:9000/gdelt
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from gdelt_pulse.pipeline.clean_aggregate import run  # noqa: E402

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--raw")
    p.add_argument("--warehouse")
    a = p.parse_args()
    run(a.raw, a.warehouse)
