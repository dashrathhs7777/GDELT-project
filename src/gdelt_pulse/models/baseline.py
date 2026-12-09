"""Next-week forecasting check: simple baselines vs one small model, chronological split.

Target: a country's share of conflict / protest / cooperation events next week.
  persistence   next week = this week
  mean4         next week = mean of the last 4 weeks
  ridge         ridge regression on the last 4 weekly shares + log volume, pooled over countries

Train on the earlier weeks, test on the last TEST_WEEKS weeks. No future information is
used: every feature is a lag. With one half-year of data this is a sanity check of the
method, not evidence of forecasting skill; larger models are in docs/explanation/proposal.md.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

LAGS = 4
TEST_WEEKS = 8


def persistence_baseline(df: pd.DataFrame, col: str, time: str = "month") -> pd.Series:
    """Predict next period = this period, per country."""
    return df.sort_values(["country", time]).groupby("country")[col].shift(1)


def time_split(df: pd.DataFrame, cutoff, time: str = "month"):
    return df[df[time] < cutoff], df[df[time] >= cutoff]


def lag_frame(w: pd.DataFrame, measure: str) -> pd.DataFrame:
    w = w[w["scored"]].sort_values(["country", "week"])
    out = w[["country", "week"]].copy()
    out["y"] = w[f"{measure}_share"]
    g = w.groupby("country")
    for k in range(1, LAGS + 1):
        out[f"lag{k}"] = g[f"{measure}_share"].shift(k)
    out["log_n"] = np.log(g["total_events"].shift(1))
    return out.dropna()


def evaluate(w: pd.DataFrame, measure: str) -> dict:
    from sklearn.linear_model import Ridge

    f = lag_frame(w, measure)
    weeks = sorted(f["week"].unique())
    cutoff = weeks[-TEST_WEEKS]
    train, test = time_split(f, cutoff, "week")
    feats = [f"lag{k}" for k in range(1, LAGS + 1)] + ["log_n"]
    model = Ridge(alpha=1.0).fit(train[feats], train["y"])
    pred = {"persistence": test["lag1"], "mean4": test[[f"lag{k}" for k in range(1, LAGS + 1)]].mean(axis=1),
            "ridge": model.predict(test[feats])}
    mae = {k: float(np.mean(np.abs(v - test["y"]))) for k, v in pred.items()}
    return {"measure": measure, "train_rows": len(train), "test_rows": len(test),
            "countries": int(test["country"].nunique()), "test_from": str(pd.Timestamp(cutoff).date()),
            "mae": mae, "mean_share": float(test["y"].mean())}
