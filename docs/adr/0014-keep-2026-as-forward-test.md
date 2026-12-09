# ADR-0014: Keep 2026 data apart, as a forward test only

- **Status:** Proposed (awaiting the project owner; see `docs/project/INBOX.md`)
- **Date:** 2026-12-09

## Context

2026 (1 Jan to 30 Nov, 334 days, 2.1 GB zipped, 32.6 M kept events) was downloaded on 9 Dec.
Every report, page and demo number refers to the 2024 to 2025 slice.

## Considered options

1. **Forward test only** (current): stored in `data/extension_2026/`, used by
   `scripts/forward_test_2026.py`; nothing else changes.
2. **Make 2024 to 2026 the main slice**: about 2 hours of reruns; every number changes.
3. **Delete it**: frees 4.1 GB.

## Decision

Option 1 until the owner decides.

## Consequences

**Positive:** strongest evidence for M1 (frozen model beats baselines on 47 unseen weeks);
published numbers stay stable before the demo.
**Negative:** 4.1 GB used for one test; scripts that read every staged file must not see 2026
(that is why it lives outside `data/staged`).
