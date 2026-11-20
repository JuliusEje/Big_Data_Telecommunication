"""airflow/download_opencellid.py: skip existing files, --force re-downloads, missing diff fails."""
import gzip
import os
import sys

import pytest

import download_opencellid as dl


@pytest.fixture
def fake_fetch(monkeypatch):
    calls = []

    def fetch(token, dl_type, filename, dest, timeout=120):
        calls.append(filename)
        dest.write_bytes(gzip.compress(f"radio,mcc\nGSM,{len(calls)}\n".encode()))
        return "ok"

    monkeypatch.setattr(dl, "fetch", fetch)
    return calls


def run(monkeypatch, tmp_path, *args):
    monkeypatch.setattr(sys, "argv", ["download_opencellid.py", "--token", "t", "--out", str(tmp_path), *args])
    dl.main()


def test_full_download_and_unpack(monkeypatch, tmp_path, fake_fetch):
    run(monkeypatch, tmp_path, "--mode", "full")
    assert fake_fetch == ["cell_towers.csv.gz"]
    assert (tmp_path / "cell_towers.csv").read_text() == "radio,mcc\nGSM,1\n"


def test_existing_full_dump_is_not_downloaded_again(monkeypatch, tmp_path, fake_fetch):
    run(monkeypatch, tmp_path, "--mode", "full")
    run(monkeypatch, tmp_path, "--mode", "full")
    assert len(fake_fetch) == 1


def test_force_downloads_and_unpacks_a_fresh_dump(monkeypatch, tmp_path, fake_fetch):
    run(monkeypatch, tmp_path, "--mode", "full")
    gz = tmp_path / "cell_towers.csv.gz"
    os.utime(gz, (0, 0))  # pretend the old dump is ancient
    run(monkeypatch, tmp_path, "--mode", "full", "--force")
    assert len(fake_fetch) == 2
    assert (tmp_path / "cell_towers.csv").read_text() == "radio,mcc\nGSM,2\n"  # re-unpacked, not stale
    assert gz.stat().st_mtime > 0  # mtime = download date -> batch name full-<download date>


def test_diff_uses_date_in_file_name(monkeypatch, tmp_path, fake_fetch):
    run(monkeypatch, tmp_path, "--mode", "diff", "--date", "2026-11-18")
    assert fake_fetch == ["OCID-diff-cell-export-2026-11-18-T000000.csv.gz"]
    assert (tmp_path / "diff" / "OCID-diff-cell-export-2026-11-18-T000000.csv").exists()


def test_unpublished_diff_fails_so_airflow_retries(monkeypatch, tmp_path):
    monkeypatch.setattr(dl, "fetch", lambda *a, **k: "missing")
    with pytest.raises(SystemExit, match="not available"):
        run(monkeypatch, tmp_path, "--mode", "diff", "--date", "2026-11-18")
