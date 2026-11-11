import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gdelt_pulse.pipeline.stream_job import check_against_batch, run  # noqa: E402

if __name__ == "__main__":
    res = run()
    res["check"] = check_against_batch()
    (ROOT / "data" / "processed" / "stream_check.json").write_text(json.dumps(res, indent=2))
    print(json.dumps(res, indent=2))
