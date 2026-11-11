import pandas as pd

from gdelt_pulse.pipeline.local_aggregate import aggregate_frame


def test_aggregate_counts_and_dedup():
    df = pd.DataFrame({
        "id": ["1", "2", "2", "3", "4"],
        "date": ["20240101"] * 5,
        "root": ["14", "19", "19", "04", "01"],
        "goldstein": ["-1", "-5", "-5", "3", "0"],
        "articles": ["1"] * 5,
        "tone": ["-2", "-4", "-4", "1", "0"],
        "country": ["IN", "IN", "IN", "IN", ""],
        "added": ["20240101"] * 5,
    })
    out = aggregate_frame(df).iloc[0]
    assert out["total_events"] == 3          # dup id removed, blank country removed
    assert (out["protest"], out["conflict"], out["cooperation"], out["other"]) == (1, 1, 1, 0)
    assert out["sum_tone"] == -5


def test_stale_events_dropped():
    df = pd.DataFrame({"id": ["1", "2"], "date": ["20240101", "20230101"], "root": ["14", "14"],
                       "goldstein": ["0", "0"], "articles": ["1", "1"], "tone": ["0", "0"],
                       "country": ["IN", "IN"], "added": ["20240102", "20240102"]})
    out = aggregate_frame(df)
    assert out["total_events"].sum() == 1  # 2023 event added in 2024 is late-reported
    assert str(out["date"].iloc[0].date()) == "2024-01-01"
