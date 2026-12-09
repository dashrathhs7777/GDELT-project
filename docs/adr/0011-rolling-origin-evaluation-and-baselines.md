# ADR-0011: Models are judged by rolling origin against three baselines, then a frozen forward test

- **Status:** Accepted
- **Date:** 2026-11-24 (rolling origin), 2026-12-09 (forward test)

## Context

Weekly shares are strongly persistent, so almost any model looks good against nothing. A random
train/test split would let the model see the future.

## Decision

- Rolling origin: for each of the last 25 weeks, fit on earlier weeks only, predict that week.
- A model "works" only if it beats **all three** baselines: last week, mean of 4 weeks, the
  place's own past median; a paired sign test guards against tiny average gains.
- M2 labels spikes with a past-only z (expanding median and MAD), z >= 3.
- Final check: models frozen at 2026-01-05, scored on 47 weeks of 2026 never seen.

## Consequences

**Positive:** honest results: M1 beats all baselines (also on 2026); M2 does **not** beat the
"already rising" rule, and this is reported, not tuned away.
**Negative:** slower (one refit per week); the strongest baseline (own median for protest)
makes gains look modest.

## Links

`src/gdelt_pulse/models/m1_gbm.py`, `m2_warning.py`; `docs/results/m1_model.md`,
`m2_warning.md`, `forward_test_2026.md`.
