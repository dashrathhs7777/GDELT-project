# ADR-0009: Interface is FastAPI + DuckDB over gold Parquet, not Streamlit

- **Status:** Accepted
- **Date:** 2026-11-11

## Context

The first dashboard (Streamlit, `dashboard/app.py`) had four tabs, a slider, radios and three
dropdowns before any data appeared, and reran the whole script on each click.

## Considered options

1. **Keep Streamlit**: fastest to write; slow, crowded, hard to design.
2. **Superset / Grafana**: powerful, but another server and not a story.
3. **FastAPI read API + DuckDB + hand-written HTML/JS**: small, fast, fully designed.

## Decision

Option 3 (`app/server.py`, `app/static/`). DuckDB loads the gold Parquet (a few MB) in-process.
Pages: `/` findings, `/eda` one raw day, `/pipeline` how it works with live engine status.

## Consequences

**Positive:** every view in one small request (under 0.4 s); design rules in
`docs/explanation/interface-design.md`.
**Negative:** more front-end code to maintain; Streamlit dashboard kept but secondary.
