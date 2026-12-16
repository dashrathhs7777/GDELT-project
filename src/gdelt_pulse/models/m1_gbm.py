"""M1 (docs/explanation/proposal.md): gradient-boosted trees on a country-week panel, rolling-origin evaluation.

Question: does anything beat "same as last week" for next week's share of protest / conflict /
cooperation in a place?

Rules (shared evaluation rules in docs/explanation/proposal.md section 4):
- Target: a place's share of <measure> events in week t+1. Only weeks with at least
  MIN_WEEK_EVENTS events are targets (smaller shares are sampling noise).
- Rolling origin: for every test week t, fit on all rows whose target week is before t, predict t,
  move forward one week. No random split.
- Features look backwards only: lags of the place's own share, rolling mean and spread, volume,
  the press-wide share, the share in neighbouring countries (land borders), month of year, and
  World Bank population and GDP per capita from the previous year (reference/context.py).
- Baselines every model must beat: persistence (last week), mean of the last 4 weeks, the place's
  own median of all earlier weeks. Ridge on the same features is reported as a linear reference.
- Metric: mean absolute error in percentage points, plus the share of test rows where the model
  is closer than persistence, and a paired sign test so a tiny average gain is not over-read.
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

from ..analytics.pulse import MEASURES, MIN_WEEK_EVENTS

LAGS = 4
MIN_TRAIN_WEEKS = 8


def panel(w: pd.DataFrame, context: bool = True) -> pd.DataFrame:
    """Complete country x week grid with backward-looking features for every measure."""
    w = w[["country", "week", "total_events", *MEASURES]].copy()
    weeks = pd.Index(sorted(w["week"].unique()), name="week")
    grid = pd.MultiIndex.from_product([sorted(w["country"].unique()), weeks], names=["country", "week"])
    p = w.set_index(["country", "week"]).reindex(grid, fill_value=0).reset_index()
    p = p.sort_values(["country", "week"]).reset_index(drop=True)
    n = p["total_events"]
    g = p.groupby("country")
    p["ok"] = n >= MIN_WEEK_EVENTS
    p["log_n_lag1"] = np.log1p(g["total_events"].shift(1))
    p["vol_change"] = p["log_n_lag1"] - np.log1p(g["total_events"].shift(2))
    p["month"] = p["week"].dt.month
    world = p.groupby("week")[["total_events", *MEASURES]].sum()

    nb = {}
    if context:
        from ..reference import context as ctx
        nb = ctx.neighbours()
    for m in MEASURES:
        share = (p[m] / n.where(n > 0)).where(p["ok"])  # unusable weeks are missing, not zero
        p[f"{m}_y"] = share
        sg = share.groupby(p["country"])
        for k in range(1, LAGS + 1):
            p[f"{m}_lag{k}"] = sg.shift(k)
        lagged = sg.shift(1)
        lg = lagged.groupby(p["country"])
        p[f"{m}_mean4"] = lg.transform(lambda s: s.rolling(4, min_periods=2).mean())
        p[f"{m}_mean8"] = lg.transform(lambda s: s.rolling(8, min_periods=3).mean())
        p[f"{m}_std8"] = lg.transform(lambda s: s.rolling(8, min_periods=3).std())
        p[f"{m}_median_past"] = lg.transform(lambda s: s.expanding(min_periods=3).median())
        ws = (world[m] / world["total_events"]).shift(1)
        p[f"{m}_world_lag1"] = p["week"].map(ws)
        if nb:  # event-weighted share in land neighbours last week
            cnt = p.pivot(index="week", columns="country", values=m).shift(1)
            tot = p.pivot(index="week", columns="country", values="total_events").shift(1)
            vals = {}
            for c in cnt.columns:
                ns = [x for x in nb.get(c, []) if x in cnt.columns]
                if ns:
                    t = tot[ns].sum(axis=1)
                    vals[c] = (cnt[ns].sum(axis=1) / t.where(t >= MIN_WEEK_EVENTS))
            nbdf = pd.DataFrame(vals).stack().rename(f"{m}_nb_lag1").reset_index()
            nbdf.columns = ["week", "country", f"{m}_nb_lag1"]
            p = p.merge(nbdf, on=["week", "country"], how="left")
        else:
            p[f"{m}_nb_lag1"] = np.nan
    if context:
        from ..reference import context as ctx
        p = ctx.attach(p)
        p["log_pop"] = np.log(p["population"])
        p["log_gdp_pc"] = np.log(p["gdp_per_capita"])
        p["region"] = p["region"].astype("category")
    else:
        p["log_pop"] = p["log_gdp_pc"] = np.nan
        p["region"] = pd.Categorical([None] * len(p))
    return p.sort_values(["country", "week"]).reset_index(drop=True)


def features(m: str) -> list[str]:
    return ([f"{m}_lag{k}" for k in range(1, LAGS + 1)]
            + [f"{m}_{s}" for s in ("mean4", "mean8", "std8", "median_past", "world_lag1", "nb_lag1")]
            + ["log_n_lag1", "vol_change", "month", "log_pop", "log_gdp_pc", "region"])


def _sign_test_p(wins: int, losses: int) -> float:
    """Two-sided exact binomial test that wins and losses are equally likely."""
    n = wins + losses
    if n == 0:
        return 1.0
    k = min(wins, losses)
    tail = sum(math.comb(n, i) for i in range(k + 1)) / 2 ** n
    return min(1.0, 2 * tail)


def evaluate(p: pd.DataFrame, measure: str, test_weeks: int | None = None, seed: int = 0) -> dict:
    import lightgbm as lgb
    from sklearn.linear_model import Ridge

    m = measure
    feats = features(m)
    d = p[p[f"{m}_y"].notna() & p[f"{m}_lag1"].notna()].copy()
    weeks = sorted(d["week"].unique())
    if test_weeks is None:
        test_weeks = max(8, len(weeks) // 4)
    test_weeks = min(test_weeks, len(weeks) - MIN_TRAIN_WEEKS)
    if test_weeks < 1:
        raise ValueError(f"need more than {MIN_TRAIN_WEEKS} usable weeks, have {len(weeks)}")
    num = [f for f in feats if f != "region"]
    preds = []
    for t in weeks[-test_weeks:]:
        train, test = d[d["week"] < t], d[d["week"] == t]
        if test.empty:
            continue
        gbm = lgb.LGBMRegressor(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=20,
                                subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
                                random_state=seed, verbose=-1)
        gbm.fit(train[feats], train[f"{m}_y"])
        fill = train[num].median().fillna(0)  # a feature with no values at all (context off) becomes 0
        ridge = Ridge(alpha=1.0).fit(train[num].fillna(fill), train[f"{m}_y"])
        out = test[["country", "week", f"{m}_y"]].rename(columns={f"{m}_y": "y"})
        out["persistence"] = test[f"{m}_lag1"].to_numpy()
        out["mean4"] = test[f"{m}_mean4"].fillna(test[f"{m}_lag1"]).to_numpy()
        out["median_past"] = test[f"{m}_median_past"].fillna(test[f"{m}_lag1"]).to_numpy()
        out["ridge"] = ridge.predict(test[num].fillna(fill))
        out["gbm"] = gbm.predict(test[feats])
        preds.append(out)
    r = pd.concat(preds, ignore_index=True)
    models = ["persistence", "mean4", "median_past", "ridge", "gbm"]
    mae = {k: float(100 * np.mean(np.abs(r[k] - r["y"]))) for k in models}
    err_g, err_p = np.abs(r["gbm"] - r["y"]), np.abs(r["persistence"] - r["y"])
    wins, losses = int((err_g < err_p).sum()), int((err_g > err_p).sum())
    best_base = min(("persistence", "mean4", "median_past"), key=mae.get)
    err_b = np.abs(r[best_base] - r["y"])
    wb, lb = int((err_g < err_b).sum()), int((err_g > err_b).sum())
    gbm_all = lgb.LGBMRegressor(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=20,
                                subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
                                random_state=seed, verbose=-1, importance_type="gain")
    gbm_all.fit(d[feats], d[f"{m}_y"])
    imp = pd.Series(gbm_all.feature_importances_, index=feats)
    imp = (imp / imp.sum()).sort_values(ascending=False)
    beats_all = mae["gbm"] < min(mae["persistence"], mae["mean4"], mae["median_past"])
    return {
        "measure": m, "weeks_total": len(weeks), "test_weeks": test_weeks,
        "test_from": str(pd.Timestamp(weeks[-test_weeks]).date()), "test_rows": len(r),
        "places": int(r["country"].nunique()), "mean_share_pct": float(100 * r["y"].mean()),
        "mae_pp": mae, "best_baseline": best_base,
        "gbm_vs_persistence": {"closer": wins, "further": losses, "sign_test_p": _sign_test_p(wins, losses)},
        "gbm_vs_best_baseline": {"closer": wb, "further": lb, "sign_test_p": _sign_test_p(wb, lb)},
        "beats_all_baselines": bool(beats_all),
        "top_features": {k: round(float(v), 3) for k, v in imp.head(8).items()},
    }
