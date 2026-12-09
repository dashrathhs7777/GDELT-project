# ADR-0007: Lambda architecture: Kafka and Spark Structured Streaming as the speed layer

- **Status:** Accepted
- **Date:** 2026-11-24

## Context

GDELT 2.0 publishes a new file every 15 minutes. The batch pipeline takes about an hour, so
recent events need a separate, fast path. The course also expects a messaging system.

## Considered options

1. **Batch only, rerun hourly**: simple, but an hour behind and recomputes everything.
2. **Kappa (stream only)**: one code path, but replaying two years through Kafka on a laptop
   is slow and the batch engines would be unused.
3. **Lambda**: batch layer for history, speed layer for new data, serving layer for both.

## Decision

Lambda. Producers: `scripts/kafka_replay.py` (replays staged days) and `scripts/gdelt_live.py`
(polls the 15-minute feed) write to topic `gdelt.events` (4 partitions). `scripts/run_stream.py`
reads it in micro-batches, drops event IDs seen within 8 days (watermark), updates per place
per day, and writes to Cassandra. Replay and live write **separate tables**
(`country_day_stream`, `country_day_live`): each query owns its running totals.

## Consequences

**Positive:** 960,005 replayed rows at about 16,000 msg/s, processed in 10 micro-batches (34 s);
a complete day equals the batch table exactly.
**Negative:** two code paths to keep in step (mitigated by ADR-0006); a streamed day is final
only after GDELT's 7-day reporting lag.
