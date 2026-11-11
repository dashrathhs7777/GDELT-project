import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from gdelt_pulse.ingest.stage import run  # noqa: E402

if __name__ == "__main__":
    t = time.time()
    run()
    print(f"runtime: {time.time() - t:.1f}s")
