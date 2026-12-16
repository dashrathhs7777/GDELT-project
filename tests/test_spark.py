"""Spark batch and streaming rules on small synthetic files.

Needs pyspark and a Java runtime (17 or later); skipped otherwise. The checks that matter:
the batch job, the pandas oracle and the streaming job count the same events, and the stream
no longer double counts when the same rows arrive twice.
"""
import shutil

import pandas as pd
import pytest

pyspark = pytest.importorskip("pyspark")
if not shutil.which("java"):
    pytest.skip("no Java runtime", allow_module_level=True)


def line(event_id, date, root, country, added=None, tone="-1.5", url="http://x/a"):
    f = [""] * 58
    f[0], f[1], f[28], f[51], f[56] = event_id, date, root, country, added or date
    f[30], f[31], f[33], f[34], f[57] = "1.0", "3", "2", tone, url
    return "\t".join(f)


ROWS = [
    line("1", "20240105", "14", "IN"), line("1", "20240105", "14", "IN"),   # repeated ID
    line("2", "20240105", "19", "IN"), line("3", "20240105", "04", "IN"),
    line("4", "20240105", "01", "PK"), line("5", "20240106", "18", "PK"),
    line("6", "20240105", "14", ""),                                         # no place
    line("7", "2024010x", "14", "IN"),                                       # bad date
    line("8", "20230101", "14", "IN", added="20240105"),                     # late-reported
]


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[1]").appName("gdelt_tests")
         .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.local.dir", str(tmp_path_factory.mktemp("spark"))).getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def raw_file(tmp_path_factory):
    p = tmp_path_factory.mktemp("raw") / "20240105.export.CSV"
    p.write_text("\n".join(ROWS) + "\n")
    return p


def test_funnel_counts_each_step(spark, raw_file):
    from gdelt_pulse.pipeline.clean_aggregate import funnel, read_raw

    assert funnel(read_raw(spark, str(raw_file))) == {
        "raw_rows": 9, "after_dedupe": 8, "with_country_and_date": 6, "kept": 5}


def test_batch_matches_pandas_oracle(spark, raw_file):
    from gdelt_pulse.pipeline.clean_aggregate import build_gold, clean, read_raw
    from gdelt_pulse.pipeline.local_aggregate import aggregate_frame, read_file

    ev = clean(read_raw(spark, str(raw_file)))
    cd = build_gold(ev, "2024-01-05", "2024-01-06")["country_day"].toPandas()
    pdf = aggregate_frame(read_file(str(raw_file)))
    cols = ["country", "date", "protest", "conflict", "cooperation", "other", "total_events", "sum_articles"]
    cd["date"] = pd.to_datetime(cd["date"])
    a = cd[cols].sort_values(["country", "date"]).reset_index(drop=True)
    b = pdf[cols].sort_values(["country", "date"]).reset_index(drop=True)
    pd.testing.assert_frame_equal(a, b, check_dtype=False)
    assert a["total_events"].sum() == 5


def _stream_counts(spark, src_dir, ckpt, name, dedupe_window):
    from gdelt_pulse.pipeline.stream_job import country_day_counts, events

    lines = spark.readStream.text(str(src_dir))
    q = (country_day_counts(events(lines, dedupe_window)).writeStream.outputMode("complete")
         .format("memory").queryName(name).option("checkpointLocation", str(ckpt))
         .trigger(availableNow=True).start())
    q.awaitTermination()
    return spark.table(name).toPandas().set_index(["country", "date"]).sort_index()


def test_stream_drops_repeated_ids_and_matches_batch(spark, tmp_path):
    src = tmp_path / "in"
    src.mkdir()
    (src / "a.tsv").write_text("\n".join(ROWS) + "\n")
    (src / "b.tsv").write_text("\n".join(ROWS) + "\n")  # the whole file sent twice
    got = _stream_counts(spark, src, tmp_path / "ck1", "dedup", "8 days")
    assert int(got["total_events"].sum()) == 5
    assert got.loc[("IN", pd.Timestamp("2024-01-05").date()), "protest"] == 1
    naive = _stream_counts(spark, src, tmp_path / "ck2", "naive", None)
    assert int(naive["total_events"].sum()) == 12  # what the old job would have stored


def test_near_duplicate_counts_match_pandas(spark, tmp_path):
    from gdelt_pulse.pipeline import near_dupes
    from gdelt_pulse.pipeline.clean_aggregate import build_gold, clean, read_raw

    def r(i, a1, a2, code, place, date="20240105"):
        f = [""] * 58
        f[0], f[1], f[5], f[15], f[26], f[28], f[50], f[51], f[56] = i, date, a1, a2, code, code[:2], place, "IN", date
        return "\t".join(f)

    rows = [r("1", "OPP", "GOV", "141", "Delhi"), r("2", "OPP", "GOV", "141", "Delhi"),
            r("3", "OPP", "", "141", "Delhi"), r("4", "", "OPP", "141", "Delhi"),  # NULL actor must not shift
            r("5", "OPP", "GOV", "190", "Delhi"), r("6", "OPP", "GOV", "141", "Agra")]
    p = tmp_path / "20240105.export.CSV"
    p.write_text("\n".join(rows) + "\n")
    cd = build_gold(clean(read_raw(spark, str(p))), "2024-01-05", "2024-01-05")["country_day"].first()
    pdf = near_dupes.run([str(p)]).iloc[0]
    assert cd["total_events"] == pdf["total_events"] == 6
    assert cd["distinct_events"] == pdf["distinct_events"] == 5
    assert cd["protest_distinct"] == pdf["protest_distinct"] == 4


def test_live_parser_applies_batch_rules(spark):
    """live_sql.parse_live keeps exactly the events the batch job keeps, with readable fields."""
    import datetime as dt

    from gdelt_pulse.pipeline.live_sql import parse_live

    now = dt.datetime(2024, 1, 5, 12, 0, tzinfo=dt.timezone.utc)  # the session runs in UTC
    df = spark.createDataFrame([(r, now) for r in ROWS], "value string, timestamp timestamp")
    out = parse_live(df).toPandas()
    assert sorted(out["id"]) == ["1", "2", "3", "4", "5"]  # repeat, no place, bad date, late: dropped
    kinds = dict(zip(out["id"], out["group"], strict=True))
    assert kinds == {"1": "protest", "2": "conflict", "3": "cooperation", "4": "other", "5": "conflict"}
    assert out["mentions"].tolist() == [3] * 5 and (out["received"] == pd.Timestamp("2024-01-05 12:00")).all()
