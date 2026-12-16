"""Poll GDELT 2.0 every minute and push each new 15-minute event file into Kafka.

  python scripts/gdelt_live.py                      # run until stopped (Ctrl+C)
  python scripts/gdelt_live.py --once               # one check, then exit (cron-friendly)
  python scripts/gdelt_live.py --once --to-file x   # no Kafka: append rows to a file (to try it)
  python scripts/gdelt_live.py --backfill 8         # first send the 8 files before the newest (2 hours)

Then, in another terminal, keep the stream job running on the same topic:
  python scripts/run_stream.py --live

Needs network access to data.gdeltproject.org and, unless --to-file, a running Kafka
(scripts/stack.sh kafka-start). State (last file sent) is kept in data/interim/live_state.json.
"""
import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gdelt_pulse.ingest.live import State, backfill, poll_once  # noqa: E402

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--topic", default="gdelt.events")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--every", type=int, default=60, help="seconds between checks")
    p.add_argument("--once", action="store_true")
    p.add_argument("--to-file", help="append rows to this file instead of Kafka")
    p.add_argument("--state", default=str(ROOT / "data" / "interim" / "live_state.json"))
    p.add_argument("--backfill", type=int, default=0, metavar="N",
                   help="before polling, send the N files before the newest (4 per hour)")
    a = p.parse_args()

    if a.to_file:
        out = open(a.to_file, "a", encoding="utf-8")  # noqa: SIM115 - kept open for the whole run

        def send(key, line):
            out.write(line + "\n")

        def flush():
            out.flush()
    else:
        from kafka import KafkaProducer

        prod = KafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=50, batch_size=1 << 18,
                             compression_type="gzip", acks="all")

        def send(key, line):
            prod.send(a.topic, key=key.encode(), value=line.encode())

        def flush():
            prod.flush()

    state = State(Path(a.state))
    if a.backfill:
        n = backfill(send, flush, a.backfill)
        print(f"{time.strftime('%Y-%m-%d %H:%M:%S')} backfill done: {n:,} events", flush=True)
    while True:
        try:
            n = poll_once(state, send, flush)
            stamp = time.strftime("%Y-%m-%d %H:%M:%S")
            if n:
                print(f"{stamp} sent {n:,} events from {state.data['last_url'].rsplit('/', 1)[1]} "
                      f"(total {state.data['files']} files, {state.data['rows']:,} events)", flush=True)
            elif a.once:
                print(f"{stamp} nothing new since {state.data['last_url']}")
        except Exception as e:  # noqa: BLE001 - a failed poll is retried at the next tick
            print(f"poll failed: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
            if a.once:
                sys.exit(1)
        if a.once:
            break
        time.sleep(a.every)
