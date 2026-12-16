# ADR-0001: Record architecture decisions as ADRs

- **Status:** Accepted
- **Date:** 2026-12-09 (decisions before this date were logged in `docs/project/decision-log.md`)
- **Deciders:** project owner, Claude

## Context

From 5 Nov to 9 Dec 2026 decisions were kept as one-line rows in a decision log. The rows say
*what* was chosen but rarely *what else was considered* or *what it costs*, which is what an
examiner asks ("why Cassandra and not HBase?", "why not just pandas?").

## Decision drivers

- A reader must be able to defend each design choice without the chat history.
- Records must stay short and stay true (no silent edits after the fact).

## Considered options

1. **Keep the one-line decision log**: cheap, but no alternatives or consequences.
2. **Long design document**: complete, but goes stale and is hard to navigate.
3. **ADRs (MADR format), one file per decision**: small, linkable, immutable once accepted.

## Decision

Use ADRs in `docs/adr/`, numbered `NNNN-title.md`, from `template.md`. The old log stays as
history; ADR-0002 to ADR-0014 restate its significant rows with options and consequences.
An accepted ADR is never rewritten; a change of mind is a new ADR that supersedes it.

## Consequences

**Positive:** every major choice has a page that answers "why" and "at what cost".
**Negative:** one more thing to update; the index in `README.md` must be kept current.
