"""API smoke tests. They need the gold tables, so they are skipped on a fresh checkout."""
from pathlib import Path

import pytest

GOLD = Path(__file__).resolve().parents[1] / "data" / "processed"
pytestmark = pytest.mark.skipif(not (GOLD / "country_week.parquet").exists(),
                                reason="run the pipeline and scripts/build_analytics.py first")


@pytest.fixture(scope="module")
def client():
    from fastapi.testclient import TestClient

    from app.server import app
    return TestClient(app)


def test_meta_and_pulse(client):
    meta = client.get("/api/meta").json()
    assert meta["span"]["events"] > 0 and meta["countries"]
    p = client.get("/api/pulse?measure=protest").json()
    assert len(p["weeks"]) == len(p["world"])
    grid = [r for r in p["rows"] if r["grid"]]
    assert 0 < len(grid) <= 30
    # an unscored week must never carry a deviation score
    for r in p["rows"]:
        for _share, z, n in r["cells"].values():
            assert z is None or n >= meta["min_week_events"]
    assert all(u["code"] in {r["code"] for r in p["rows"]} for u in p["unusual"])


def test_country_events_and_errors(client):
    code = client.get("/api/meta").json()["countries"][0]["code"]
    c = client.get(f"/api/country/{code}").json()
    assert c["weekly"] and 0 <= c["totals"]["conflict_share"] <= 1
    ev = client.get(f"/api/events?country={code}&week={c['weekly'][3]['week']}").json()
    assert len({e["url"] for e in ev}) == len(ev)  # one row per article
    assert client.get("/api/country/NOPE").status_code == 404
    assert client.get("/api/pulse?measure=drop%20table").status_code == 400
    # malformed or out-of-range parameters are rejected up front (422), not passed to DuckDB
    assert client.get(f"/api/events?country={code}&week=last-tuesday").status_code == 422
    assert client.get(f"/api/events?country={code}&week=2024-01-01&limit=100000").status_code == 422
    assert client.get("/api/pulse?top=0").status_code == 422


def test_attention_when_built(client):
    r = client.get("/api/attention")
    if r.status_code == 404:
        pytest.skip("context datasets not fetched")
    at = r.json()
    assert at and all(a["population"] >= 1_000_000 for a in at)
    c = client.get(f"/api/country/{at[0]['code']}").json()
    assert c["context"]["attention_ratio"] == pytest.approx(at[0]["attention_ratio"])
