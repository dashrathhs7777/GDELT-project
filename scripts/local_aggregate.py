import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from gdelt_pulse.pipeline.local_aggregate import run  # noqa: E402

t = time.time()
run()
print(f"runtime: {time.time() - t:.1f}s")
