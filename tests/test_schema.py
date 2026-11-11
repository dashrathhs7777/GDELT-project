from gdelt_pulse.pipeline.schema import USED, PROTEST_ROOTS, CONFLICT_ROOTS


def test_groups_disjoint():
    assert not (PROTEST_ROOTS & CONFLICT_ROOTS)


def test_used_columns_unique():
    assert len(set(USED.values())) == len(USED)
