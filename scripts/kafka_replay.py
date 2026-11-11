"""Replay staged GDELT days into Kafka as if they were arriving live.

One message per event row (raw TSV line), keyed by the event id, so the stream consumer
does the same parsing and cleaning as the batch job.

Run: python scripts/kafka_replay.py --days 20240401 20240402 [--topic gdelt.events]
"""
import argparse
import gzip
import time
from pathlib import Path

from kafka import KafkaProducer

ROOT = Path(__file__).resolve().parents[1]

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--days", nargs="+", required=True, help="YYYYMMDD ...")
    p.add_argument("--topic", default="gdelt.events")
    p.add_argument("--bootstrap", default="localhost:9092")
    a = p.parse_args()
    prod = KafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=50, batch_size=1 << 18,
                         compression_type="gzip", acks=1)
    t, n = time.time(), 0
    for d in a.days:
        with gzip.open(ROOT / "data" / "staged" / f"{d}.export.CSV.gz", "rb") as f:
            for line in f:
                prod.send(a.topic, key=line[:line.find(b"\t")], value=line.rstrip(b"\n"))
                n += 1
    prod.flush()
    dt = time.time() - t
    print(f"sent {n} events from {len(a.days)} days to {a.topic} in {dt:.1f}s ({n / dt:,.0f} msg/s)")
