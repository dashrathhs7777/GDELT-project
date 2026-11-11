from gdelt_pulse.mapreduce.mapper import map_line
from gdelt_pulse.mapreduce.reducer import reduce_lines


def row(date, root, country, added="20240105"):
    f = [""] * 58
    f[1], f[28], f[51], f[56] = date, root, country, added
    return "\t".join(f)


def test_mapper_composite_key():
    assert map_line(row("20240105", "14", "IN")) == "IN|202401|protest\t1"
    assert map_line(row("20240105", "01", "IN")) == "IN|202401|other\t1"
    assert map_line(row("20240105", "14", "")) is None
    assert map_line(row("20230101", "14", "IN")) is None  # late-reported old event dropped


def test_reducer_sums_and_is_combiner_safe():
    mapped = sorted(map_line(row("20240105", r, c)) for r, c in
                    [("14", "IN"), ("14", "IN"), ("19", "IN"), ("14", "PK")])
    once = list(reduce_lines(mapped))
    assert once == ["IN|202401|conflict\t1", "IN|202401|protest\t2", "PK|202401|protest\t1"]
    assert list(reduce_lines(once)) == once  # combiner-safe (idempotent format)
