"""Archive row counting and verification."""
from __future__ import annotations

import gzip

import pytest

from app.verify import VerifyError, count_archive_rows, verify_row_count


def _write(path, lines):
    with gzip.open(path, "wt", encoding="utf-8", newline="") as handle:
        for line in lines:
            handle.write(line + "\n")
    return path


def test_count_archive_rows(tmp_path):
    path = _write(tmp_path / "a.csv.gz", ["1,a", "2,b", "3,c"])
    assert count_archive_rows(path) == 3


def test_count_archive_rows_can_skip_header(tmp_path):
    path = _write(tmp_path / "a.csv.gz", ["id,name", "1,a", "2,b"])
    assert count_archive_rows(path, expects_header=True) == 2


def test_count_archive_rows_missing_file_raises(tmp_path):
    with pytest.raises(VerifyError):
        count_archive_rows(tmp_path / "nope.csv.gz")


def test_count_archive_rows_corrupted_file_raises(tmp_path):
    path = tmp_path / "bad.csv.gz"
    path.write_bytes(b"definitely-not-gzip")
    with pytest.raises(VerifyError):
        count_archive_rows(path)


def test_verify_row_count_matches(tmp_path):
    path = _write(tmp_path / "a.csv.gz", ["1,a", "2,b"])
    result = verify_row_count("p1", 2, path)
    assert result.ok is True
    assert result.archive_rows == 2


def test_verify_row_count_mismatch_raises(tmp_path):
    path = _write(tmp_path / "a.csv.gz", ["1,a", "2,b"])
    with pytest.raises(VerifyError) as excinfo:
        verify_row_count("p1", 3, path)
    assert "mismatch" in str(excinfo.value)
