import gzip
import zipfile

from gdelt_pulse.ingest.stage import stage_one


def test_stage_keeps_bytes_and_is_idempotent(tmp_path):
    raw, out = tmp_path / "raw", tmp_path / "staged"
    raw.mkdir()
    out.mkdir()
    body = b"1\t20240101\tx\n2\t20240101\ty\n"
    with zipfile.ZipFile(raw / "20240101.export.CSV.zip", "w") as z:
        z.writestr("20240101.export.CSV", body)
    name, size = stage_one(raw / "20240101.export.CSV.zip", out)
    assert name == "20240101.export.CSV.gz" and size == len(body)
    with gzip.open(out / name) as f:
        assert f.read() == body
    assert stage_one(raw / "20240101.export.CSV.zip", out) == (name, size)  # second run: no rewrite
    assert not list(out.glob("*.part"))
