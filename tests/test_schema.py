from gdelt_pulse.pipeline.schema import USED, PROTEST_ROOTS, CONFLICT_ROOTS


def test_groups_disjoint():
    assert not (PROTEST_ROOTS & CONFLICT_ROOTS)


def test_used_columns_unique():
    assert len(set(USED.values())) == len(USED)


def test_mapreduce_rules_match_schema():
    """The Hadoop mapper ships alone (no package import), so it keeps its own copy of the rules."""
    from gdelt_pulse.mapreduce import mapper
    from gdelt_pulse.pipeline import schema

    assert mapper.PROTEST == schema.PROTEST_ROOTS
    assert mapper.CONFLICT == schema.CONFLICT_ROOTS
    assert mapper.COOP == schema.COOPERATION_ROOTS
    assert mapper.MAX_LAG_DAYS == schema.MAX_LAG_DAYS
    assert {mapper.classify(r) for r in [f"{i:02d}" for i in range(1, 21)]} == set(schema.GROUPS)


def test_mapreduce_near_dup_key_matches_schema():
    from gdelt_pulse.mapreduce.dedupe_mapper import NEAR_DUP_COLS
    from gdelt_pulse.pipeline.schema import NEAR_DUP_KEY, USED

    by_name = {v: k for k, v in USED.items()}
    assert tuple(by_name[c] for c in NEAR_DUP_KEY) == NEAR_DUP_COLS
