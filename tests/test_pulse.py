import numpy as np
import pandas as pd

from gdelt_pulse.analytics.pulse import MIN_WEEK_EVENTS, build
from gdelt_pulse.models.baseline import evaluate
from gdelt_pulse.reference import countries


def _days(country, n_days, total, conflict_share, spike_week=None):
    dates = pd.date_range("2024-01-01", periods=n_days)
    rows = []
    for i, d in enumerate(dates):
        share = 0.6 if spike_week is not None and i // 7 == spike_week else conflict_share
        c = int(total * share)
        rows.append(dict(country=country, date=d, protest=0, conflict=c, cooperation=total - c, other=0,
                         total_events=total, sum_goldstein=0.0, sum_tone=0.0, sum_articles=total))
    return pd.DataFrame(rows)


def test_weeks_start_on_monday_and_sum_days():
    w = build(_days("AA", 14, 100, 0.2))
    assert list(w["week"].dt.day_of_week.unique()) == [0]
    assert list(w["total_events"]) == [700, 700] and list(w["days"]) == [7, 7]


def test_spike_week_scores_highest_and_small_countries_are_not_scored():
    big = _days("AA", 26 * 7, 200, 0.2, spike_week=10)
    big["conflict"] += (np.arange(len(big)) % 3)  # a little ordinary variation
    small = _days("BB", 26 * 7, MIN_WEEK_EVENTS // 7 - 5, 0.2, spike_week=3)
    w = build(pd.concat([big, small]))
    a = w[w["country"] == "AA"].reset_index(drop=True)
    assert a["conflict_z"].idxmax() == 10 and a["conflict_z"].max() > 3
    assert abs(a["conflict_base"].iloc[0] - 0.21) < 0.02
    b = w[w["country"] == "BB"]
    assert not b["scored"].any() and b["conflict_z"].isna().all()


def test_forecast_split_is_chronological():
    frames = [_days(c, 26 * 7, 200, s) for c, s in [("AA", 0.2), ("BB", 0.3), ("CC", 0.1)]]
    res = evaluate(build(pd.concat(frames)), "conflict")
    assert res["test_rows"] == 3 * 8 and res["train_rows"] == 3 * (26 - 4 - 8)
    assert res["mae"]["persistence"] < 1e-9  # constant series: persistence is exact


def test_country_lookups():
    assert countries.name("CH") == "China" and countries.name("RS") == "Russia"  # FIPS, not ISO
    assert countries.name("ZZZ") == "ZZZ"
    assert countries.fips_to_cameo()["IN"] == "IND"
