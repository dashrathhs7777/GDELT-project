"""M1 and context checks on synthetic data (no downloads, no gold tables needed)."""
import numpy as np
import pandas as pd
import pytest

from gdelt_pulse.models.m1_gbm import _sign_test_p, evaluate, panel


def synthetic(weeks=30, places=12, seed=0):
    rng = np.random.default_rng(seed)
    rows = []
    for c in range(places):
        level = rng.uniform(0.02, 0.3)
        for i, wk in enumerate(pd.date_range("2024-01-01", periods=weeks, freq="W-MON")):
            n = 3000
            share = np.clip(level + 0.02 * np.sin(i / 3 + c), 0.001, 0.9)
            k = rng.binomial(n, share, size=3)
            rows.append({"country": f"C{c:02d}", "week": wk, "total_events": n,
                         "protest": k[0], "conflict": k[1], "cooperation": k[2]})
    return pd.DataFrame(rows)


def test_features_look_backwards_only():
    p = panel(synthetic(), context=False)
    one = p[p["country"] == "C00"].reset_index(drop=True)
    # lag1 at week i is exactly the target at week i-1; nothing is aligned with the future
    assert np.allclose(one["conflict_lag1"].iloc[1:].to_numpy(), one["conflict_y"].iloc[:-1].to_numpy())
    assert one["conflict_median_past"].iloc[:3].isna().all()


def test_evaluate_runs_and_reports_baselines():
    pytest.importorskip("lightgbm")
    r = evaluate(panel(synthetic(), context=False), "conflict", test_weeks=4)
    assert set(r["mae_pp"]) == {"persistence", "mean4", "median_past", "ridge", "gbm"}
    assert r["test_rows"] == 4 * 12
    assert 0 <= r["gbm_vs_persistence"]["sign_test_p"] <= 1


def test_sign_test():
    assert _sign_test_p(5, 5) == 1.0
    assert _sign_test_p(20, 0) < 1e-5
