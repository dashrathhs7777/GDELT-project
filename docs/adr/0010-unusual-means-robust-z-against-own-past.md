# ADR-0010: "Unusual" = robust z-score of a place's weekly share against its own usual level

- **Status:** Accepted
- **Date:** 2026-11-11

## Context

Raw counts track how much news a place gets (the US and Israel dominate). Daily and
small-country shares are noise: at a 200-event cutoff the top "anomalies" were Grenada and
Luxembourg.

## Decision

Unit = place-week. A week is scored only with at least 1,000 events; a place needs 12 such
weeks. Score = (share - place's median share) / max(1.4826 x MAD, binomial standard error).

## Consequences

**Positive:** places compete only with themselves; top anomalies become real events (Kenya's
finance-bill protests, US campus protests). No trained model is needed to describe the past.
**Negative:** small countries rarely qualify; the score uses the whole period, so it describes
the past and must not be used as a forecast (M2 uses a past-only version, ADR-0011).
