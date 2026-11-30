"""End-to-end behaviour of the cleanup run, using the fakes from conftest."""
from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timezone

import pytest

from app.cleaner import CleanupAborted, run
from app.partitions import Partition
from conftest import FakeAlerter, FakeArchiver, FakeDb

NOW = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)


def _run(settings, db, archiver, alerter, **kwargs):
    return run(settings, db, archiver, alerter, now=NOW, job_id="job-test", **kwargs)


def test_dry_run_has_no_side_effects(settings):
    db = FakeDb()
    archiver = FakeArchiver("/tmp/never-written")
    alerter = FakeAlerter()

    report = _run(replace(settings, dry_run=True), db, archiver, alerter)

    assert report.status == "dry_run"
    assert [item.partition for item in report.outcomes] == [
        "trk_event_raw_2025_01",
        "trk_event_raw_2025_02",
        "trk_event_raw_2025_09",
    ]
    assert all(item.status == "planned" for item in report.outcomes)
    assert db.mutation_calls() == []
    assert archiver.exported == []
    assert db.job_log == []          # no log row written in dry-run
    assert db.finished == []
    assert alerter.sent == []


def test_expired_partitions_only_and_in_order(settings, tmp_path):
    db = FakeDb()
    report = _run(settings, db, FakeArchiver(tmp_path), FakeAlerter())
    assert [item.partition for item in report.outcomes] == [
        "trk_event_raw_2025_01",
        "trk_event_raw_2025_02",
        "trk_event_raw_2025_09",
    ]
    assert report.status == "success"


def test_detach_happens_before_drop_for_every_partition(settings, tmp_path):
    db = FakeDb()
    _run(settings, db, FakeArchiver(tmp_path), FakeAlerter())

    sequence = [(name, target) for name, target in db.calls
                if name in {"detach_partition", "drop_partition"}]
    for index in range(0, len(sequence), 2):
        assert sequence[index][0] == "detach_partition"
        assert sequence[index + 1][0] == "drop_partition"
        assert sequence[index][1] == sequence[index + 1][1]


def test_job_log_is_written_before_any_mutation(settings, tmp_path):
    db = FakeDb()
    _run(settings, db, FakeArchiver(tmp_path), FakeAlerter())

    first_mutation = min(
        index for index, (name, _) in enumerate(db.calls)
        if name in {"detach_partition", "drop_partition"}
    )
    start_index = next(
        index for index, (name, _) in enumerate(db.calls) if name == "start_job"
    )
    assert start_index < first_mutation
    status, _job_id, cutoff, detail = db.job_log[0]
    assert status == "started"
    assert cutoff == "2025-10-01"
    assert [item["partition"] for item in detail] == [
        "trk_event_raw_2025_01",
        "trk_event_raw_2025_02",
        "trk_event_raw_2025_09",
    ]
    assert db.finished[0][0] == "success"


def test_archive_disabled_drops_without_export_and_records_rows(settings, tmp_path):
    db = FakeDb()
    archiver = FakeArchiver(tmp_path)
    report = _run(replace(settings, archive_enabled=False), db, archiver, FakeAlerter())

    assert archiver.exported == []
    assert report.status == "success"
    assert all(item.status == "dropped" for item in report.outcomes)
    assert [item.rows for item in report.outcomes] == [3, 2, 5]
    assert all(item.note == "archive disabled by configuration"
               for item in report.outcomes)


def test_row_count_mismatch_keeps_partition_and_alerts(settings, tmp_path):
    db = FakeDb(counts={"trk_event_raw_2025_01": 3})
    archiver = FakeArchiver(tmp_path, mode="truncated")
    alerter = FakeAlerter()

    with pytest.raises(CleanupAborted) as excinfo:
        _run(settings, db, archiver, alerter)

    assert excinfo.value.stage == "verify"
    assert excinfo.value.partition == "trk_event_raw_2025_01"
    assert ("drop_partition", "trk_event_raw_2025_01") not in db.calls
    assert db.finished[0][0] == "failed"
    assert len(alerter.sent) == 1
    # run stopped: the later partitions were never touched
    assert ("detach_partition", "trk_event_raw_2025_02") not in db.calls


def test_corrupted_archive_aborts_without_drop(settings, tmp_path):
    db = FakeDb(counts={"trk_event_raw_2025_01": 3})
    archiver = FakeArchiver(tmp_path, mode="corrupted")

    with pytest.raises(CleanupAborted) as excinfo:
        _run(settings, db, archiver, FakeAlerter())

    assert excinfo.value.stage == "verify"
    assert ("drop_partition", "trk_event_raw_2025_01") not in db.calls


def test_archive_upload_failure_aborts_without_drop(settings, tmp_path):
    db = FakeDb(counts={"trk_event_raw_2025_01": 3})
    archiver = FakeArchiver(tmp_path, mode="error")

    with pytest.raises(CleanupAborted) as excinfo:
        _run(settings, db, archiver, FakeAlerter())

    assert excinfo.value.stage == "archive"
    assert ("drop_partition", "trk_event_raw_2025_01") not in db.calls


def test_detach_failure_stops_the_whole_run(settings, tmp_path):
    db = FakeDb(fail_on={"detach"})
    alerter = FakeAlerter()

    with pytest.raises(CleanupAborted) as excinfo:
        _run(settings, db, FakeArchiver(tmp_path), alerter)

    assert excinfo.value.stage == "detach"
    assert db.mutation_calls().count("detach_partition") == 1
    assert ("drop_partition", "trk_event_raw_2025_01") not in db.calls
    assert len(alerter.sent) == 1
    assert db.finished[0][0] == "failed"


def test_count_failure_keeps_partition(settings, tmp_path):
    db = FakeDb(counts={"trk_event_raw_2025_01": 3}, fail_on={"count"})
    with pytest.raises(CleanupAborted) as excinfo:
        _run(settings, db, FakeArchiver(tmp_path), FakeAlerter())
    assert excinfo.value.stage == "count"
    assert ("drop_partition", "trk_event_raw_2025_01") not in db.calls


def test_aggregate_table_is_never_targeted(settings, tmp_path):
    db = FakeDb()
    _run(settings, db, FakeArchiver(tmp_path), FakeAlerter())
    touched = {target for name, target in db.calls
               if name in {"detach_partition", "drop_partition", "count_partition"}
               and target}
    assert "trk_event_daily" not in touched
    assert all(name.startswith("trk_event_raw_") for name in touched)


def test_no_expired_partition_is_a_clean_noop(settings, tmp_path):
    only_fresh = FakeDb(partitions=[
        Partition("trk_event_raw_2026_10", "public", date(2026, 10, 1), date(2026, 11, 1)),
    ])
    report = _run(settings, only_fresh, FakeArchiver(tmp_path), FakeAlerter())
    assert report.outcomes == []
    assert only_fresh.mutation_calls() == []
    assert only_fresh.finished[0][0] == "success"
