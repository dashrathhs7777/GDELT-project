"""Scaling experiment (plan 3.1): how Spark's runtime grows with data size, cores and storage.

Each run is the like-for-like count used in the engine check (raw files -> cleaned counts per
place, month and kind; nothing written), in its own Python/JVM process so memory is released
between runs. Three series:

  size   : 1, 3, 6, 12, 24 months from HDFS, Spark local[2]
  cores  : 6 months from HDFS, local[1], local[2], local[4]
  storage: the same sizes read from plain local files instead of HDFS

  python scripts/scaling_experiment.py            # all series (about 40 minutes on the laptop)
  python scripts/scaling_experiment.py --one SPEC # internal: one run, prints JSON

Results: data/processed/scaling.json, docs/results/scaling.md.
Needs HDFS running and staged files linked at $GP_HOME/staged (no space in the path).
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GP_HOME = Path(os.environ.get("GP_HOME", Path.home() / ".local/share/gdelt-pulse"))
OUT = ROOT / "data" / "processed" / "scaling.json"
SIZES = {1: "202401", 3: "20240[1-3]", 6: "20240[1-6]", 12: "2024", 24: "202[45]"}
MIN_FREE_MB = 1800  # do not start a run unless this much memory is available


def mem_available_mb() -> int:
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable"):
            return int(line.split()[1]) // 1024
    return 0


def one(spec: dict) -> dict:
    sys.path.insert(0, str(ROOT / "src"))
    pat = SIZES[spec["months"]]
    files = sorted((GP_HOME / "staged").glob(f"{pat}*.gz"))
    size = {"files": len(files), "gzip_bytes": sum(f.stat().st_size for f in files)}
    if spec.get("engine") == "mapreduce":  # Hadoop Streaming, same count, HDFS input
        out = "/gdelt/mr/scaling_tmp"
        p = subprocess.run(["bash", str(ROOT / "scripts" / "run_mapreduce.sh"), f"/gdelt/raw/{pat}*.gz", out],
                           capture_output=True, text=True)
        secs = float(p.stdout.split("mapreduce runtime:")[-1].strip().rstrip("s"))
        keys = int(subprocess.run(f"hdfs dfs -cat {out}/part-* | wc -l", shell=True, capture_output=True,
                                  text=True).stdout.strip())
        subprocess.run(["hdfs", "dfs", "-rm", "-r", "-f", "-skipTrash", out], capture_output=True)
        return {**spec, "keys": keys, "seconds": round(secs, 1), **size}
    if spec.get("engine") == "pandas":  # one core, file by file, place-day counts
        from gdelt_pulse.pipeline.local_aggregate import run as pandas_run
        t = time.time()
        agg = pandas_run(f"{GP_HOME / 'staged'}/{pat}*.gz", GP_HOME / "work" / "scaling_pandas.parquet")
        return {**spec, "keys": len(agg), "seconds": round(time.time() - t, 1), **size}
    from gdelt_pulse.pipeline.verify import spark_same_count
    if spec["storage"] == "hdfs":
        glob = f"hdfs://localhost:9000/gdelt/raw/{pat}*.gz"
    else:
        glob = f"file://{GP_HOME / 'staged'}/{pat}*.gz"
    keys, secs = spark_same_count(glob)
    return {**spec, "keys": keys, "seconds": round(secs, 1), **size}


def run_isolated(spec: dict) -> dict | None:
    while mem_available_mb() < MIN_FREE_MB:
        print(f"  waiting: only {mem_available_mb()} MB free", flush=True)
        time.sleep(30)
    env = {**os.environ, "GP_SPARK_MASTER": f"local[{spec['cores']}]", "GP_SPARK_MEM": "1200m"}
    p = subprocess.run([sys.executable, __file__, "--one", json.dumps(spec)], env=env,
                       capture_output=True, text=True, timeout=3600)
    lines = [ln for ln in p.stdout.splitlines() if ln.startswith("{")]
    if p.returncode or not lines:
        print(f"  FAILED {spec}: {p.stderr[-600:]}", flush=True)
        return None
    return json.loads(lines[-1])


def plan() -> list[dict]:
    runs = [{"series": "size", "months": m, "cores": 2, "storage": "hdfs"} for m in SIZES]
    runs += [{"series": "cores", "months": 6, "cores": c, "storage": "hdfs"} for c in (1, 4)]
    runs += [{"series": "storage", "months": m, "cores": 2, "storage": "local"} for m in SIZES]
    runs += [{"series": "engine", "engine": "mapreduce", "months": m, "cores": 4, "storage": "hdfs"} for m in SIZES]
    runs += [{"series": "engine", "engine": "pandas", "months": m, "cores": 1, "storage": "local"} for m in SIZES]
    return runs


def key(r: dict) -> tuple:
    return (r["series"], r.get("engine", "spark"), r["months"], r["cores"], r["storage"])


def main() -> None:
    done = json.loads(OUT.read_text()) if OUT.exists() else []
    have = {key(r) for r in done}
    for spec in plan():
        if key(spec) in have:
            continue  # resumable: finished runs are kept
        print(f"run {spec} (free {mem_available_mb()} MB)", flush=True)
        r = run_isolated(spec)
        if r:
            done.append(r)
            OUT.write_text(json.dumps(done, indent=1))
            print(f"  -> {r['seconds']} s, {r['keys']} keys", flush=True)
    print("done")
    report(done)


def report(runs: list[dict]) -> None:
    def find(series_cores, months, cores, storage, engine="spark"):
        for r in runs:
            if (r.get("engine", "spark"), r["months"], r["cores"], r["storage"]) == (engine, months, cores, storage):
                return r
        return None

    L = ["# Scaling experiment (measured)", "",
         "Generated by `scripts/scaling_experiment.py`. Task: the like-for-like count from the engine check "
         "(raw gzip files -> cleaned counts per place, month and kind; nothing written). Each run is a fresh "
         "Spark process on the laptop (4 cores, 7 GB RAM, desktop running); single runs, so allow a few "
         "seconds of noise.", "",
         "## 1. Data size (HDFS, Spark local[2])", "",
         "| Months | Files | Gzip size | Seconds | Seconds per GB | Keys |", "| ---: | ---: | ---: | ---: | ---: | ---: |"]
    base = None
    for m in SIZES:
        r = find("size", m, 2, "hdfs")
        if r:
            gb = r["gzip_bytes"] / 1e9
            L.append(f"| {m} | {r['files']} | {gb:.2f} GB | {r['seconds']} | {r['seconds'] / gb:.0f} | {r['keys']:,} |")
            base = base or r
    L += ["", "## 2. Cores (6 months from HDFS)", "", "| Spark master | Seconds | Speed-up vs 1 core |", "| --- | ---: | ---: |"]
    one_core = find("cores", 6, 1, "hdfs")
    for c in (1, 2, 4):
        r = find("cores", 6, c, "hdfs")
        if r:
            sp = f"{one_core['seconds'] / r['seconds']:.2f}x" if one_core else "-"
            L.append(f"| local[{c}] | {r['seconds']} | {sp} |")
    L += ["", "## 3. Storage: HDFS vs plain local files (Spark local[2])", "",
          "| Months | HDFS seconds | Local files seconds | Local / HDFS |", "| ---: | ---: | ---: | ---: |"]
    for m in SIZES:
        h, f = find("size", m, 2, "hdfs"), find("storage", m, 2, "local")
        if h and f:
            L.append(f"| {m} | {h['seconds']} | {f['seconds']} | {f['seconds'] / h['seconds']:.2f} |")
    L += ["", "## 4. Engines on the same count (seconds)", "",
          "| Months | MapReduce (HDFS, 4 map threads) | Spark (HDFS, local[2]) | pandas (local files, 1 core) |",
          "| ---: | ---: | ---: | ---: |"]
    for m in SIZES:
        mr, sp, pd_ = find("engine", m, 4, "hdfs", "mapreduce"), find("size", m, 2, "hdfs"), find("engine", m, 1, "local", "pandas")
        if mr or pd_:
            L.append(f"| {m} | {mr['seconds'] if mr else '-'} | {sp['seconds'] if sp else '-'} | {pd_['seconds'] if pd_ else '-'} |")
    L += ["", "pandas counts place-days (a finer key) and removes duplicate IDs only within a file; MapReduce and "
          "Spark count place-month-kind keys. All three read and parse every row, which dominates the time.", ""]
    L += ["", "## Reading this", "",
          "- **Size:** runtime grows roughly in proportion to the data once the fixed start-up cost (JVM, "
          "Spark session, HDFS listing: the 1-month run is mostly this) is paid. Linear growth is what a "
          "scan-and-count job should show; the time per GB is the number to quote.",
          "- **Cores:** the speed-up from more cores is the single-machine stand-in for adding machines. It "
          "flattens because the four cores are shared with the desktop and the job is limited by gunzip and "
          "parsing; on a cluster each machine brings its own cores and disk.",
          "- **Storage:** on one machine HDFS adds a little overhead (NameNode lookups, DataNode streaming over "
          "localhost) and no speed. Its value is spreading blocks over many machines with copies, which one "
          "laptop cannot show. Caveat: the plain files are on the NTFS partition and the HDFS blocks on the "
          "encrypted ext4 partition of the same SSD, so part of the gap is the two file systems.", ""]
    (ROOT / "docs" / "results" / "scaling.md").write_text("\n".join(L))
    print("wrote docs/results/scaling.md")


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--one":
        print(json.dumps(one(json.loads(sys.argv[2]))))
    elif sys.argv[1:] == ["--report"]:
        report(json.loads(OUT.read_text()))
    else:
        main()
