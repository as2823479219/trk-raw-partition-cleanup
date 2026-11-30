"""Row-count verification between a partition and its archive file."""
from __future__ import annotations

import gzip
from dataclasses import dataclass
from pathlib import Path


class VerifyError(RuntimeError):
    """Raised when the archive and the source partition disagree."""


@dataclass(frozen=True)
class VerifyResult:
    partition: str
    table_rows: int
    archive_rows: int

    @property
    def ok(self) -> bool:
        return self.table_rows == self.archive_rows


def count_archive_rows(path: str | Path, expects_header: bool = False) -> int:
    """Count data rows inside a gzip CSV archive."""
    target = Path(path)
    if not target.exists():
        raise VerifyError(f"archive file not found: {target}")
    rows = 0
    try:
        with gzip.open(target, "rt", encoding="utf-8", newline="") as handle:
            for _ in handle:
                rows += 1
    except OSError as exc:
        # A corrupted or truncated archive must stop the run, never pass as ok.
        raise VerifyError(f"cannot read archive {target}: {exc}") from exc
    if expects_header and rows > 0:
        rows -= 1
    return rows


def verify_row_count(partition: str, table_rows: int, archive_path: str | Path) -> VerifyResult:
    """Compare the live partition row count with the archived row count."""
    result = VerifyResult(
        partition=partition,
        table_rows=table_rows,
        archive_rows=count_archive_rows(archive_path),
    )
    if not result.ok:
        raise VerifyError(
            f"row count mismatch for {partition}: "
            f"table={result.table_rows} archive={result.archive_rows}"
        )
    return result
