# ADR-0012: Measure near-duplicate events; keep record counts as the headline

- **Status:** Accepted
- **Date:** 2026-11-24

## Context

GDELT codes the same real event once per article. Rule (Hong et al. 2025, day resolution):
same day, both actor codes, CAMEO event code and place = one event.

## Decision

Report near-duplicates (13.0% of records; 23.5% Ukraine, 5.2% Ghana) and keep a distinct-event
column in gold (`distinct_*`), but the interface still shows records.

## Consequences

**Positive:** weekly shares correlate 0.99+ between records and distinct events and the top
anomalies do not change, so the headline is robust; the bias is stated, not hidden.
**Negative:** heavily covered crises remain over-counted in raw volumes.
