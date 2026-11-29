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


def run_two_stage(lines):
    """Simulate Hadoop: map, sort (shuffle), combine, reduce; then stage 2 with an identity map."""
    from gdelt_pulse.mapreduce.dedupe_mapper import map_line_by_id
    from gdelt_pulse.mapreduce.dedupe_reducer import dedupe

    stage1 = sorted(o for o in map(map_line_by_id, lines) if o)
    stage1 = list(dedupe(sorted(dedupe(stage1, combine=True))))
    return list(reduce_lines(sorted(stage1)))


def row_id(event_id, date, root, country):
    f = row(date, root, country).split("\t")
    f[0] = event_id
    return "\t".join(f)


def test_two_stage_dedupe_drops_repeated_ids():
    lines = [row_id("1", "20240105", "14", "IN"), row_id("1", "20240105", "14", "IN"),  # repeated ID
             row_id("2", "20240105", "14", "IN"), row_id("3", "20240106", "19", "PK"),
             row_id("3", "20240106", "19", "PK"), row_id("4", "20230101", "14", "IN")]  # 4: too late
    assert run_two_stage(lines) == ["IN|202401|protest\t2", "PK|202401|conflict\t1"]


def test_two_stage_matches_one_stage_without_duplicates():
    lines = [row_id(str(i), "20240105", r, c) for i, (r, c) in
             enumerate([("14", "IN"), ("19", "IN"), ("04", "US"), ("01", "US")])]
    one = list(reduce_lines(sorted(o for o in map(map_line, lines) if o)))
    assert run_two_stage(lines) == one


def test_near_duplicate_mapreduce_matches_pandas(tmp_path):
    """MapReduce --near (simulated shuffle) and the pandas near-dup counter agree."""
    from gdelt_pulse.mapreduce.dedupe_mapper import map_line_by_id
    from gdelt_pulse.mapreduce.dedupe_reducer import dedupe
    from gdelt_pulse.pipeline import near_dupes

    def r(i, a1, a2, code, place):
        f = [""] * 58
        f[0], f[1], f[5], f[15], f[26], f[28] = i, "20240105", a1, a2, code, code[:2]
        f[50], f[51], f[56] = place, "IN", "20240105"
        return "\t".join(f)

    lines = [r("1", "OPP", "GOV", "141", "Delhi"), r("2", "OPP", "GOV", "141", "Delhi"),
             r("3", "OPP", "", "141", "Delhi"), r("4", "OPP", "GOV", "190", "Delhi")]
    s1 = sorted(o for o in (map_line_by_id(x, near=True) for x in lines) if o)
    got = list(reduce_lines(sorted(dedupe(sorted(dedupe(s1, combine=True))))))
    assert got == ["IN|202401|conflict\t1", "IN|202401|protest\t2"]
    p = tmp_path / "20240105.export.CSV"
    p.write_text("\n".join(lines) + "\n")
    t = near_dupes.run([str(p)]).iloc[0]
    assert (t["protest_distinct"], t["conflict_distinct"]) == (2, 1)
