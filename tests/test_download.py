"""Downloader behaviour with the network faked: truncated files, 404 gaps, resume."""
import datetime as dt
import io
import zipfile

import pytest

from gdelt_pulse.ingest import download as dl


def zip_bytes(body=b"1\t20240101\n"):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("20240101.export.CSV", body)
    return buf.getvalue()


class FakeResponse:
    def __init__(self, status, body=b""):
        self.status_code, self.body = status, body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise dl.requests.HTTPError(f"HTTP {self.status_code}")

    def iter_content(self, n):
        yield self.body

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


@pytest.fixture
def fake_net(monkeypatch):
    plan = {}
    calls = []

    def get(url, **kw):
        calls.append(url)
        day = url.rsplit("/", 1)[1][:8]
        answers = plan[day]
        return answers.pop(0) if len(answers) > 1 else answers[0]

    monkeypatch.setattr(dl.requests, "get", get)
    monkeypatch.setattr(dl.time, "sleep", lambda s: None)
    return plan, calls


def test_truncated_zip_is_retried_not_kept(tmp_path, fake_net):
    plan, calls = fake_net
    good = zip_bytes()
    plan["20240101"] = [FakeResponse(200, good[: len(good) // 2]), FakeResponse(200, good)]
    path = dl.download_day(dt.date(2024, 1, 1), tmp_path)
    assert path.read_bytes() == good and len(calls) == 2
    assert not list(tmp_path.glob("*.part"))


def test_corrupt_after_all_retries_leaves_nothing(tmp_path, fake_net):
    plan, _ = fake_net
    plan["20240101"] = [FakeResponse(200, b"not a zip")]
    with pytest.raises(zipfile.BadZipFile):
        dl.download_day(dt.date(2024, 1, 1), tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_range_separates_gaps_from_failures_and_resumes(tmp_path, fake_net):
    plan, calls = fake_net
    plan["20240101"] = [FakeResponse(200, zip_bytes())]
    plan["20240102"] = [FakeResponse(404)]
    plan["20240103"] = [FakeResponse(500)]
    res = dl.download_range(dt.date(2024, 1, 1), 3, workers=2, out_dir=tmp_path)
    assert [p.name for p in res.files] == ["20240101.export.CSV.zip"]
    assert res.missing == [dt.date(2024, 1, 2)]
    assert list(res.failed) == [dt.date(2024, 1, 3)] and not res.complete
    n = len(calls)
    plan["20240103"] = [FakeResponse(200, zip_bytes())]
    res = dl.download_range(dt.date(2024, 1, 1), 3, workers=2, out_dir=tmp_path)
    assert res.complete and len(res.files) == 2
    assert len(calls) == n + 2  # day 1 skipped (already on disk); 2 and 3 asked again
    assert len((tmp_path / "manifest.csv").read_text().splitlines()) == 1 + 2  # header + one row per file
