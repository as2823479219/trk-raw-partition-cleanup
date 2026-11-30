"""Shared fakes: the suite runs without PostgreSQL or network access."""
from __future__ import annotations

import gzip
from datetime import date
from pathlib import Path

import pytest

from app.archive import ArchiveResult
from app.partitions import Partition


ROWS = {
    "trk_event_raw_2025_01": 3,
    "trk_event_raw_2025_02": 2,
    "trk_event_raw_2025_09": 5,
    "trk_event_raw_2026_10": 7,
}


def _part(name, lower, upper):
    return Partition(name=name, schema="public", lower=lower, upper=upper)


class FakeDb:
    """Records call order and lets each test inject a failure."""

    def __init__(self, partitions=None, fail_on=None, counts=None):
        self.partitions = partitions if partitions is not None else default_partitions()
        self.fail_on = fail_on or set()
        self.calls: list[tuple[str, str | None]] = []
        self.counts = counts or dict(ROWS)
        self.job_log: list[tuple] = []
        self.finished: list[tuple] = []

    # discovery
    def list_partitions(self):
        self.calls.append(("list_partitions", None))
        return list(self.partitions)

    def count_partition(self, partition):
        self.calls.append(("count_partition", partition.name))
        if "count" in self.fail_on:
            raise RuntimeError("count boom")
        return self.counts.get(partition.name, 0)

    def iter_partition_rows(self, partition):
        self.calls.append(("iter_partition_rows", partition.name))
        for index in range(self.counts.get(partition.name, 0)):
            yield [index, f"event-{index}", f"pad-{index}"]

    # state changes
    def detach_partition(self, partition):
        self.calls.append(("detach_partition", partition.name))
        if "detach" in self.fail_on:
            raise RuntimeError("detach boom")

    def drop_partition(self, partition):
        self.calls.append(("drop_partition", partition.name))
        if "drop" in self.fail_on:
            raise RuntimeError("drop boom")

    # job log
    def start_job(self, job_id, retention_months, dry_run, cutoff, detail):
        self.calls.append(("start_job", job_id))
        self.job_log.append(("started", job_id, cutoff, list(detail)))

    def finish_job(self, job_id, status, detail, error=None):
        self.calls.append(("finish_job", job_id))
        self.finished.append((status, error, list(detail)))

    # helpers used by assertions
    def mutation_calls(self):
        return [name for name, _ in self.calls
                if name in {"detach_partition", "drop_partition"}]


class FakeArchiver:
    """Writes a real gzip CSV so verification reads an actual file."""

    def __init__(self, tmp_path: Path, mode: str = "ok"):
        self.tmp_path = Path(tmp_path)
        self.mode = mode
        self.exported: list[str] = []

    def export(self, partition, row_iter):
        self.exported.append(partition.name)
        if self.mode == "error":
            raise RuntimeError("upload boom")
        rows = list(row_iter)
        if self.mode == "truncated":
            rows = rows[:-1] if rows else rows
        path = self.tmp_path / f"{partition.name}.csv.gz"
        if self.mode == "corrupted":
            path.write_bytes(b"not-a-gzip-stream")
        else:
            with gzip.open(path, "wt", encoding="utf-8", newline="") as handle:
                for row in rows:
                    handle.write(",".join(str(cell) for cell in row) + "\n")
        return ArchiveResult(
            partition=partition.name,
            local_path=str(path),
            row_count=len(rows),
            uploaded=False,
            object_key=None,
        )


class FakeAlerter:
    def __init__(self):
        self.sent: list[tuple[str, str]] = []

    def send(self, subject, detail):
        self.sent.append((subject, detail))
        return True


def default_partitions():
    return [
        _part("trk_event_raw_2025_01", date(2025, 1, 1), date(2025, 2, 1)),
        _part("trk_event_raw_2025_02", date(2025, 2, 1), date(2025, 3, 1)),
        _part("trk_event_raw_2025_09", date(2025, 9, 1), date(2025, 10, 1)),
        _part("trk_event_raw_2026_10", date(2026, 10, 1), date(2026, 11, 1)),
        _part("trk_event_raw_default", None, None),
    ]


@pytest.fixture
def settings():
    from app.config import Settings

    return Settings(
        pg_dsn="postgresql://unused",
        raw_table="trk_event_raw",
        partition_schema="public",
        retention_months=13,
        archive_enabled=True,
        archive_dir="/tmp/unused",
        archive_user="archive",
        s3_endpoint=None,
        s3_bucket=None,
        s3_prefix="trk/raw",
        alert_webhook=None,
        dry_run=False,
    )
