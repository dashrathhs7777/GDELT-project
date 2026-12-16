"""M2: early warning. Will a place have an unusual spike in protest / conflict / cooperation next week?

M1 predicts next week's share; most of its skill is "about the same as last week". M2 asks the
question an analyst cares about: which places are about to depart sharply from their own normal.

Label (no look-ahead): week t is a spike for a place when its share is far above the place's own
past, using only weeks before t:
    z_past(t) = (share(t) - median(shares before t)) / max(1.4826 * MAD(shares before t), binomial SE)
    spike(t)  = week t has >= MIN_WEEK_EVENTS events and z_past(t) >= SPIKE_Z and at least
                MIN_HISTORY usable earlier weeks.
This is the interface's deviation score made causal: the interface compares a week with the whole
period, which is fine for describing the past but would leak the future into a forecast.

Features for week t use weeks up to t-1 only: M1's share lags / rolling stats / neighbours / world /
context, plus last week's z_past, whether last week was a spike, spike count in the last 8 weeks,
and last week's average tone, Goldstein score and articles per event.

Evaluation: rolling origin over the last test weeks, refit every week (same rule as M1). Scores:
- average precision (area under the precision-recall curve; the base rate is the no-skill level),
- ROC AUC,
- precision in each week's top 10 places (how many of the 10 alarms an analyst would read were real).
Baselines it must beat: last week's z_past ("it is already rising" alarm), and logistic regression
on the same features.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from ..analytics.pulse import MEASURES
from .m1_gbm import features as m1_features
from .m1_gbm import panel as m1_panel

SPIKE_Z = 3.0
MIN_HISTORY = 8
TOP_K = 10


def _past_z(share: pd.Series, n: pd.Series) -> pd.Series:
    """z of each week against the place's earlier weeks only (expanding median and MAD)."""
    vals, ns = share.to_numpy(float), n.to_numpy(float)
    out = np.full(len(vals), np.nan)
    hist: list[float] = []
    for i, (v, k) in enumerate(zip(vals, ns, strict=True)):
        if len(hist) >= MIN_HISTORY and not np.isnan(v):
            h = np.asarray(hist)
            med = np.median(h)
            mad = np.median(np.abs(h - med))
            se = np.sqrt(max(med * (1 - med), 1e-6) / max(k, 1))
            out[i] = (v - med) / max(1.4826 * mad, se)
        if not np.isnan(v):
            hist.append(v)
    return pd.Series(out, index=share.index)


def panel(w: pd.DataFrame) -> pd.DataFrame:
    p = m1_panel(w)
    extra = w[["country", "week", "sum_tone", "sum_goldstein", "sum_articles", "total_events"]].copy()
    tot = extra["total_events"].where(extra["total_events"] > 0)
    extra["tone"] = extra["sum_tone"] / tot
    extra["goldstein"] = extra["sum_goldstein"] / tot
    extra["articles_per_event"] = extra["sum_articles"] / tot
    p = p.merge(extra[["country", "week", "tone", "goldstein", "articles_per_event"]],
                on=["country", "week"], how="left").sort_values(["country", "week"]).reset_index(drop=True)
    g = p.groupby("country")
    for c in ("tone", "goldstein", "articles_per_event"):
        p[f"{c}_lag1"] = g[c].shift(1)
    for m in MEASURES:
        z = p.groupby("country", group_keys=False).apply(
            lambda d, m=m: _past_z(d[f"{m}_y"], d["total_events"]), include_groups=False)
        p[f"{m}_zpast"] = z.sort_index()
        p[f"{m}_spike"] = (p[f"{m}_zpast"] >= SPIKE_Z).astype(float).where(p[f"{m}_zpast"].notna())
        zg = p[f"{m}_zpast"].groupby(p["country"])
        p[f"{m}_zpast_lag1"] = zg.shift(1)
        sg = p[f"{m}_spike"].groupby(p["country"])
        p[f"{m}_spike_lag1"] = sg.shift(1)
        p[f"{m}_spikes8"] = sg.transform(lambda s: s.shift(1).rolling(8, min_periods=1).sum())
    return p


def features(m: str) -> list[str]:
    return m1_features(m) + [f"{m}_zpast_lag1", f"{m}_spike_lag1", f"{m}_spikes8",
                             "tone_lag1", "goldstein_lag1", "articles_per_event_lag1"]


def _ap(y: np.ndarray, s: np.ndarray) -> float:
    from sklearn.metrics import average_precision_score
    return float(average_precision_score(y, s)) if y.sum() else float("nan")


def _auc(y: np.ndarray, s: np.ndarray) -> float:
    from sklearn.metrics import roc_auc_score
    return float(roc_auc_score(y, s)) if 0 < y.sum() < len(y) else float("nan")


CONFIGS = {  # candidate tree settings; chosen on a validation window that ends before the test weeks
    "default": dict(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=20, weighted=True),
    "unweighted": dict(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=20, weighted=False),
    "shallow": dict(n_estimators=200, learning_rate=0.03, num_leaves=7, min_child_samples=60, weighted=False),
    "shallow_weighted": dict(n_estimators=200, learning_rate=0.03, num_leaves=7, min_child_samples=60, weighted=True),
}


def _gbm(cfg: dict, pos: float, seed: int):
    import lightgbm as lgb
    c = dict(cfg)
    w = c.pop("weighted")
    return lgb.LGBMClassifier(**c, subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
                              scale_pos_weight=min(20.0, (1 - pos) / max(pos, 1e-3)) if w else 1.0,
                              random_state=seed, verbose=-1)


def choose_config(p: pd.DataFrame, measure: str, test_weeks: int = 25, val_weeks: int = 15, seed: int = 0) -> tuple[str, dict]:
    """Pick tree settings by average precision on the val_weeks just before the test weeks (no test data used)."""
    m = measure
    feats = features(m)
    d = p[p[f"{m}_spike"].notna() & p[f"{m}_lag1"].notna()]
    weeks = sorted(d["week"].unique())
    val = weeks[-(test_weeks + val_weeks):-test_weeks]
    scores = {}
    for name, cfg in CONFIGS.items():
        ys, ss = [], []
        for t in val:
            train, test = d[d["week"] < t], d[d["week"] == t]
            if test.empty or train[f"{m}_spike"].sum() < 5:
                continue
            g = _gbm(cfg, train[f"{m}_spike"].mean(), seed).fit(train[feats], train[f"{m}_spike"].astype(int))
            ys.append(test[f"{m}_spike"].to_numpy(int))
            ss.append(g.predict_proba(test[feats])[:, 1])
        scores[name] = _ap(np.concatenate(ys), np.concatenate(ss))
    return max(scores, key=scores.get), scores


def evaluate(p: pd.DataFrame, measure: str, test_weeks: int = 25, seed: int = 0,
             config: str = "default") -> tuple[dict, pd.DataFrame]:
    import lightgbm as lgb
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    m = measure
    feats = features(m)
    num = [f for f in feats if f != "region"]
    d = p[p[f"{m}_spike"].notna() & p[f"{m}_lag1"].notna()].copy()
    weeks = sorted(d["week"].unique())
    test_weeks = min(test_weeks, len(weeks) - MIN_HISTORY)
    preds = []
    for t in weeks[-test_weeks:]:
        train, test = d[d["week"] < t], d[d["week"] == t]
        if test.empty or train[f"{m}_spike"].sum() < 5:
            continue
        pos = train[f"{m}_spike"].mean()
        gbm = _gbm(CONFIGS[config], pos, seed)
        gbm.fit(train[feats], train[f"{m}_spike"].astype(int))
        fill = train[num].median().fillna(0)
        logit = make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000, class_weight="balanced"))
        logit.fit(train[num].fillna(fill), train[f"{m}_spike"].astype(int))
        out = test[["country", "week", f"{m}_spike", f"{m}_zpast", f"{m}_y"]].rename(
            columns={f"{m}_spike": "y", f"{m}_zpast": "z", f"{m}_y": "share"})
        out["rising"] = test[f"{m}_zpast_lag1"].fillna(-99).to_numpy()
        out["logit"] = logit.predict_proba(test[num].fillna(fill))[:, 1]
        out["gbm"] = gbm.predict_proba(test[feats])[:, 1]
        preds.append(out)
    r = pd.concat(preds, ignore_index=True)
    y = r["y"].to_numpy(int)
    models = ("rising", "logit", "gbm")
    ap = {k: _ap(y, r[k].to_numpy()) for k in models}
    auc = {k: _auc(y, r[k].to_numpy()) for k in models}
    topk = {}
    for k in models:
        hits = r.sort_values(k, ascending=False).groupby("week").head(TOP_K).groupby("week")["y"].mean()
        topk[k] = float(hits.mean())
    caught = (r.sort_values("gbm", ascending=False).groupby("week").head(TOP_K))
    caught = caught[caught["y"] == 1].sort_values("z", ascending=False)
    imp_model = lgb.LGBMClassifier(n_estimators=300, learning_rate=0.03, num_leaves=15, min_child_samples=20,
                                   subsample=0.8, subsample_freq=1, colsample_bytree=0.8,
                                   random_state=seed, verbose=-1, importance_type="gain")
    imp_model.fit(d[feats], d[f"{m}_spike"].astype(int))
    imp = pd.Series(imp_model.feature_importances_, index=feats)
    imp = (imp / imp.sum()).sort_values(ascending=False)
    best_base = max(("rising", "logit"), key=lambda k: ap[k])
    res = {
        "measure": m, "config": config, "test_weeks": int(r["week"].nunique()),
        "test_from": str(pd.Timestamp(r["week"].min()).date()),
        "test_rows": len(r), "places": int(r["country"].nunique()), "spikes": int(y.sum()),
        "base_rate": float(y.mean()), "train_spike_rate": float(d[d["week"] < r["week"].min()][f"{m}_spike"].mean()),
        "average_precision": ap, "roc_auc": auc, "precision_top10": topk,
        "spikes_per_week": float(r.groupby("week")["y"].sum().mean()),
        "beats_baselines": bool(ap["gbm"] > ap["rising"] and ap["gbm"] > ap["logit"]
                                and topk["gbm"] >= max(topk["rising"], topk["logit"])),
        "best_baseline": best_base,
        "top_features": {k: round(float(v), 3) for k, v in imp.head(8).items()},
        "caught_examples": [{"country": c, "week": str(pd.Timestamp(w).date()), "share": round(float(s), 4),
                             "z": round(float(z), 1), "risk": round(float(g), 3)}
                            for c, w, s, z, g in caught[["country", "week", "share", "z", "gbm"]]
                            .head(12).itertuples(index=False)],
    }
    return res, r
