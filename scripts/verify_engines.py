"""MapReduce vs Spark: same keys, same counts? Also times Spark on the identical task.

  python scripts/verify_engines.py [warehouse] [mr_output_name]
  mr_output_name defaults to country_month_group; use country_month_group_dedup for the
  two-stage job from scripts/run_mapreduce_dedupe.sh.
"""
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gdelt_pulse.pipeline.verify import run, spark_same_count  # noqa: E402

if __name__ == "__main__":
    base = sys.argv[1] if len(sys.argv) > 1 else "hdfs://localhost:9000/gdelt"
    mr_name = sys.argv[2] if len(sys.argv) > 2 else "country_month_group"
    res = run(f"{base}/mr/{mr_name}", f"{base}/silver/events")
    res["mapreduce_output"] = mr_name
    keys, secs = spark_same_count(f"{base}/raw/*.gz")
    res["spark_same_count"] = {"keys": keys, "seconds": round(secs, 1)}
    out = ROOT / "data" / "processed"
    (out / "engine_check.json").write_text(json.dumps(res, indent=2))
    tm = json.loads((out / "timings.json").read_text()) if (out / "timings.json").exists() else {}
    tm["spark_same_count"] = round(secs, 1)
    (out / "timings.json").write_text(json.dumps(tm, indent=1))
    print(json.dumps(res, indent=2))
