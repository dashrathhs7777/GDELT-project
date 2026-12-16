"""Live GDELT 2.0 feed with the network faked."""
import hashlib
import io
import zipfile

import pytest

from gdelt_pulse.ingest import live
from gdelt_pulse.mapreduce.mapper import map_line

V1 = ["1167044543", "20240325"] + [f"c{i}" for i in range(2, 58)]
V1[28], V1[51], V1[56] = "04", "US", "20240401"


def as_v2(v1, dateadded="20240401123000"):
    """Build the GDELT 2.0 row for a GDELT 1.0 row: insert ADM2 codes, long DATEADDED."""
    f = list(v1)
    f[56] = dateadded
    for i in live.V2_ADM2:  # ascending inserts land at the v2 positions
        f.insert(i, f"ADM2_{i}")
    return "\t".join(f)


def test_v2_row_converts_to_v1_layout():
    v2 = as_v2(V1)
    assert len(v2.split("\t")) == 61
    assert live.v2_to_v1(v2) == "\t".join(V1)
    assert map_line(live.v2_to_v1(v2)) == "US|202403|cooperation\t1"  # the batch rules read it unchanged
    assert live.v2_to_v1("too\tshort") is None


def test_parse_lastupdate():
    text = ("150383 297a16b493de7cf6ca809a7cc31d0b93 http://data.gdeltproject.org/gdeltv2/20241124120000.export.CSV.zip\n"
            "318084 bb27f78ba45f69a17ea6ed7755e9f8ff http://data.gdeltproject.org/gdeltv2/20241124120000.mentions.CSV.zip\n"
            "10768507 ea8dde0beb0ba98810a92db068c0ce99 http://data.gdeltproject.org/gdeltv2/20241124120000.gkg.csv.zip\n")
    u = live.parse_lastupdate(text)
    assert u.url.endswith("120000.export.CSV.zip") and u.size == 150383
    with pytest.raises(ValueError):
        live.parse_lastupdate("nothing here")


class R:
    def __init__(self, text=None, content=None):
        self.text, self.content = text, content

    def raise_for_status(self):
        pass


def make_zip(lines):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as z:
        z.writestr("x.export.CSV", "\n".join(lines) + "\n")
    return buf.getvalue()


def test_poll_sends_new_file_once_and_checks_md5(tmp_path, monkeypatch):
    body = make_zip([as_v2(V1), "bad\trow"])
    url = "http://data.gdeltproject.org/gdeltv2/20241124120000.export.CSV.zip"
    lastupdate = f"{len(body)} {hashlib.md5(body).hexdigest()} {url}\n"
    monkeypatch.setattr(live.requests, "get", lambda u, **k: R(text=lastupdate) if u == live.LASTUPDATE else R(content=body))
    sent, flushed = [], []
    state = live.State(tmp_path / "state.json")
    assert live.poll_once(state, lambda k, v: sent.append((k, v)), lambda: flushed.append(1)) == 1
    assert sent == [("1167044543", "\t".join(V1))] and flushed == [1]
    # same file again (also after a restart): nothing is resent
    assert live.poll_once(live.State(tmp_path / "state.json"), lambda k, v: sent.append(k)) == 0
    # corrupted download: refused, state unchanged
    bad = f"{len(body)} {'0' * 32} {url.replace('120000', '121500')}\n"
    monkeypatch.setattr(live.requests, "get", lambda u, **k: R(text=bad) if u == live.LASTUPDATE else R(content=body))
    with pytest.raises(ValueError, match="MD5"):
        live.poll_once(state, lambda k, v: None)
    assert state.data["last_url"] == url and state.data["files"] == 1


def test_earlier_urls_step_back_15_minutes_oldest_first():
    url = "http://data.gdeltproject.org/gdeltv2/20261215000000.export.CSV.zip"
    assert [u.rsplit("/", 1)[1][:14] for u in live.earlier_urls(url, 3)] == \
        ["20261214231500", "20261214233000", "20261214234500"]  # crosses midnight


def test_backfill_sends_older_files_and_skips_missing_ones(monkeypatch):
    newest = "http://data.gdeltproject.org/gdeltv2/20241124120000.export.CSV.zip"
    older = live.earlier_urls(newest, 2)
    body = make_zip([as_v2(V1)])

    class Missing(R):
        status_code = 404

    def get(u, **k):
        if u == live.LASTUPDATE:
            return R(text=f"1 {'0' * 32} {newest}\n")
        r = Missing() if u == older[0] else R(content=body)  # GDELT skips a file now and then
        r.status_code = getattr(r, "status_code", 200)
        return r

    monkeypatch.setattr(live.requests, "get", get)
    sent = []
    assert live.backfill(lambda k, v: sent.append(k), n=2) == 1
    assert sent == ["1167044543"]  # the newest file is left to poll_once
