"""Weekly "pulse": how far each country's event mix sits from its own usual level.

Input is the gold country_day table. A week is Monday-Sunday. For each country and group
(protest / conflict / cooperation) the usual level is the median weekly share over the
whole span, and the deviation is a robust z-score:

    z = (share - median) / max(1.4826 * MAD, binomial standard error)

The binomial floor stops a quiet country with a tiny MAD from producing huge scores out
of sampling noise; weeks with fewer than MIN_WEEK_EVENTS events get no score at all.
Statistics only: no trained model here.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

MEASURES = ("protest", "conflict", "cooperation")
MIN_WEEK_EVENTS = 1000  # below this (about 140 events a day) a weekly share is too noisy to score
MIN_WEEKS = 12          # a country needs this many scoreable weeks to have a "usual level"


def weekly(country_day: pd.DataFrame) -> pd.DataFrame:
    d = country_day.copy()
    d["week"] = d["date"] - pd.to_timedelta(d["date"].dt.day_of_week, unit="D")
    num = [*MEASURES, "other", "total_events", "sum_goldstein", "sum_tone", "sum_articles"]
    w = d.groupby(["country", "week"], as_index=False)[num].sum()
    days = d.groupby(["country", "week"])["date"].nunique().rename("days").reset_index()
    w = w.merge(days, on=["country", "week"])
    for m in MEASURES:
        w[f"{m}_share"] = w[m] / w["total_events"]
    return w


def score(w: pd.DataFrame) -> pd.DataFrame:
    """Add <measure>_base (usual share) and <measure>_z (robust deviation) columns."""
    w = w.sort_values(["country", "week"]).reset_index(drop=True)
    ok = w["total_events"] >= MIN_WEEK_EVENTS
    enough = w[ok].groupby("country")["week"].transform("size").reindex(w.index).fillna(0) >= MIN_WEEKS
    w["scored"] = ok & enough
    for m in MEASURES:
        s = w[f"{m}_share"].where(w["scored"])
        g = s.groupby(w["country"])
        med = g.transform("median")
        mad = (s - med).abs().groupby(w["country"]).transform("median")
        se = np.sqrt((med * (1 - med)).clip(lower=1e-6) / w["total_events"].clip(lower=1))
        w[f"{m}_base"] = med
        w[f"{m}_z"] = (s - med) / np.maximum(1.4826 * mad, se)
    return w


def build(country_day: pd.DataFrame) -> pd.DataFrame:
    return score(weekly(country_day))
