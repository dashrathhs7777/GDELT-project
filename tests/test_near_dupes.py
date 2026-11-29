import pandas as pd

from gdelt_pulse.pipeline import near_dupes


def row(event_id, date, a1, a2, code, place, country="IN", added=None):
    f = [""] * 58
    f[0], f[1], f[5], f[15], f[26], f[28] = event_id, date, a1, a2, code, code[:2]
    f[50], f[51], f[56] = place, country, added or date
    return "\t".join(f)


def write(path, rows):
    path.write_text("\n".join(rows) + "\n")
    return str(path)


def test_collapses_same_actors_code_place_day_across_files(tmp_path):
    f1 = write(tmp_path / "20240105.export.CSV", [
        row("1", "20240105", "OPP", "GOV", "141", "Delhi, India"),
        row("2", "20240105", "OPP", "GOV", "141", "Delhi, India"),     # same event, other article
        row("3", "20240105", "OPP", "GOV", "141", "Mumbai, India"),    # other place
        row("4", "20240105", "OPP", "GOV", "190", "Delhi, India"),     # other event type
        row("5", "20240105", "OPP", "", "141", "Delhi, India"),        # other participants
    ])
    f2 = write(tmp_path / "20240106.export.CSV", [
        row("6", "20240105", "OPP", "GOV", "141", "Delhi, India", added="20240106"),  # reported again next day
        row("7", "20240106", "OPP", "GOV", "141", "Delhi, India"),                    # a new day: new event
        row("1", "20240105", "OPP", "GOV", "141", "Delhi, India", added="20240106"),  # repeated ID
    ])
    t = near_dupes.run([f2, f1]).set_index("date")  # order of the list does not matter
    d5, d6 = t.loc[pd.Timestamp("2024-01-05")], t.loc[pd.Timestamp("2024-01-06")]
    assert (d5["total_events"], d5["distinct_events"]) == (6, 4)
    assert (d5["protest"], d5["protest_distinct"], d5["conflict_distinct"]) == (5, 3, 1)
    assert (d6["total_events"], d6["distinct_events"]) == (1, 1)
    assert abs(near_dupes.redundancy(t.reset_index()) - (1 - 5 / 7)) < 1e-12


def test_same_rules_as_batch(tmp_path):
    f = write(tmp_path / "20240105.export.CSV", [
        row("1", "20230101", "OPP", "GOV", "141", "Delhi, India", added="20240105"),  # late-reported
        row("2", "20240105", "OPP", "GOV", "141", "", country=""),                     # no place
        row("3", "2024010x", "OPP", "GOV", "141", "Delhi, India"),                      # bad date
        row("4", "20240105", "OPP", "GOV", "141", "Delhi, India"),
    ])
    t = near_dupes.run([f])
    assert t["total_events"].sum() == 1 and t["distinct_events"].sum() == 1
