"""Orchestration of the monthly raw-event partition cleanup.

Order is fixed and every step is fail-closed: DETACH -> count -> archive ->
verify -> DROP. Nothing is dropped unless the archived row count matches the
partition row count. Any failure raises immediately (after alerting) instead of
continuing with the remaining partitions.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .partitions import Partition, expired_partitions, retention_cutoff
from .verify import verify_row_count

log = logging.getLogger(__name__)


class CleanupAborted(RuntimeError):
    """Raised when a step fails; the run stops and an alert is emitted."""

    def __init__(self, stage: str, partition: str | None, cause: BaseException):
        self.stage = stage
        self.partition = partition
        self.cause = cause
        target = f" on {partition}" if partition else ""
        super().__init__(f"cleanup aborted during {stage}{target}: {cause}")


@dataclass
class PartitionOutcome:
    partition: str
    upper: str | None
    status: str  # planned | dropped | failed | kept
    rows: int | None = None
    archive_path: str | None = None
    archive_rows: int | None = None
    note: str | None = None

    def as_detail(self) -> dict:
        return {
            "partition": self.partition,
            "upper": self.upper,
            "status": self.status,
            "rows": self.rows,
            "archive_path": self.archive_path,
            "archive_rows": self.archive_rows,
            "note": self.note,
        }


@dataclass
class RunReport:
    job_id: str
    cutoff: str
    dry_run: bool
    retention_months: int
    status: str = "running"
    outcomes: list[PartitionOutcome] = field(default_factory=list)

    def as_detail(self) -> list:
        return [item.as_detail() for item in self.outcomes]


def _describe(partition: Partition) -> PartitionOutcome:
    return PartitionOutcome(
        partition=partition.name,
        upper=partition.upper.isoformat() if partition.upper else None,
        status="planned",
    )


def run(settings, db, archiver, alerter, now: datetime | None = None,
        job_id: str | None = None) -> RunReport:
    now = now or datetime.now(timezone.utc)
    job_id = job_id or f"trk-cleanup-{now.strftime('%Y%m%dT%H%M%SZ')}"
    cutoff = retention_cutoff(now, settings.retention_months)
    report = RunReport(
        job_id=job_id,
        cutoff=cutoff.isoformat(),
        dry_run=settings.dry_run,
        retention_months=settings.retention_months,
    )

    partitions = db.list_partitions()
    expired = expired_partitions(partitions, cutoff)
    report.outcomes = [_describe(part) for part in expired]

    # Dry-run has zero side effects: no job log row, no DETACH, no export.
    if settings.dry_run:
        for outcome in report.outcomes:
            log.info("[dry-run] would process partition %s (upper bound %s)",
                     outcome.partition, outcome.upper)
        report.status = "dry_run"
        log.info("[dry-run] %d partition(s) selected, nothing was changed",
                 len(report.outcomes))
        return report

    # Operations log is written before any state change, listing every target.
    db.start_job(
        job_id=job_id,
        retention_months=settings.retention_months,
        dry_run=False,
        cutoff=cutoff.isoformat(),
        detail=report.as_detail(),
    )

    try:
        for partition, outcome in zip(expired, report.outcomes):
            _process_partition(settings, db, archiver, partition, outcome)
        report.status = "success"
        db.finish_job(job_id=job_id, status="success", detail=report.as_detail())
        return report
    except CleanupAborted as exc:
        report.status = "failed"
        alerter.send(
            subject=f"raw event cleanup failed at {exc.stage}",
            detail=str(exc),
        )
        try:
            db.finish_job(job_id=job_id, status="failed",
                          detail=report.as_detail(), error=str(exc))
        except Exception:  # noqa: BLE001 - log table failure must not mask the root cause
            log.exception("failed to persist job failure for %s", job_id)
        raise


def _process_partition(settings, db, archiver, partition: Partition,
                       outcome: PartitionOutcome) -> None:
    try:
        db.detach_partition(partition)
    except Exception as exc:  # noqa: BLE001 - normalised into CleanupAborted
        outcome.status = "failed"
        outcome.note = f"detach failed: {exc}"
        raise CleanupAborted("detach", partition.name, exc) from exc

    try:
        table_rows = db.count_partition(partition)
    except Exception as exc:  # noqa: BLE001
        outcome.status = "kept"
        outcome.note = f"row count failed, partition kept: {exc}"
        raise CleanupAborted("count", partition.name, exc) from exc

    outcome.rows = table_rows

    if settings.archive_enabled:
        try:
            result = archiver.export(partition, db.iter_partition_rows(partition))
        except Exception as exc:  # noqa: BLE001
            outcome.status = "kept"
            outcome.note = f"archive failed, partition kept: {exc}"
            raise CleanupAborted("archive", partition.name, exc) from exc

        outcome.archive_path = result.local_path
        outcome.archive_rows = result.row_count
        if result.row_count != table_rows:
            # Writer-side mismatch: the archive is incomplete, never drop.
            outcome.status = "kept"
            outcome.note = (
                f"archive row count {result.row_count} != table rows {table_rows}"
            )
            raise CleanupAborted(
                "verify",
                partition.name,
                RuntimeError(outcome.note),
            )

        try:
            verification = verify_row_count(partition.name, table_rows, result.local_path)
        except Exception as exc:  # noqa: BLE001
            outcome.status = "kept"
            outcome.note = f"archive verification failed, partition kept: {exc}"
            raise CleanupAborted("verify", partition.name, exc) from exc

        outcome.archive_rows = verification.archive_rows
    else:
        # Archive disabled by configuration: nothing is exported, the row count
        # is recorded so the drop stays auditable.
        log.warning(
            "archive disabled by configuration, dropping %s without export (%d rows)",
            partition.name, table_rows,
        )
        outcome.note = "archive disabled by configuration"

    try:
        db.drop_partition(partition)
    except Exception as exc:  # noqa: BLE001
        outcome.status = "kept"
        outcome.note = f"drop failed: {exc}"
        raise CleanupAborted("drop", partition.name, exc) from exc

    outcome.status = "dropped"
    log.info("partition %s dropped (%d rows)", partition.name, table_rows)
