"""Retention maths and partition boundary parsing."""
from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from app.partitions import (
    Partition,
    add_months,
    expired_partitions,
    parse_partition_bound,
    quote_ident,
    retention_cutoff,
)


def test_add_months_crosses_year_boundary():
    assert add_months(date(2026, 2, 1), 13) == date(2025, 1, 1)


def test_add_months_clamps_day_of_month():
    assert add_months(date(2026, 3, 31), 1) == date(2026, 2, 28)


def test_add_months_keeps_first_of_month_exact():
    assert add_months(date(2026, 1, 1), 1) == date(2025, 12, 1)


def test_retention_cutoff_default_13_months():
    now = datetime(2026, 11, 30, tzinfo=timezone.utc)
    # window starts 2025-10-30; rounded down to the month => 2025-10-01,
    # so September 2025 and older partitions are the ones that expire.
    assert retention_cutoff(now, 13) == date(2025, 10, 1)


def test_retention_cutoff_never_removes_data_inside_the_window():
    now = datetime(2026, 11, 30, tzinfo=timezone.utc)
    cutoff = retention_cutoff(now, 13)
    # a partition covering the last day of the window start month is kept
    assert cutoff <= date(2025, 10, 30)


def test_retention_cutoff_is_timezone_aware():
    naive = datetime(2026, 1, 15)
    assert retention_cutoff(naive, 13) == date(2024, 12, 1)


def test_retention_cutoff_rejects_invalid_months():
    with pytest.raises(ValueError):
        retention_cutoff(datetime(2026, 1, 1), 0)


def test_parse_partition_bound_reads_dates():
    expression = "FOR VALUES FROM ('2025-01-01 00:00:00+00') TO ('2025-02-01 00:00:00+00')"
    assert parse_partition_bound(expression) == (date(2025, 1, 1), date(2025, 2, 1))


def test_parse_partition_bound_handles_default_partition():
    assert parse_partition_bound("DEFAULT") == (None, None)
    assert parse_partition_bound(None) == (None, None)


def test_parse_partition_bound_handles_minvalue():
    expression = "FOR VALUES FROM (MINVALUE) TO ('2025-02-01 00:00:00+00')"
    assert parse_partition_bound(expression) == (None, date(2025, 2, 1))


def test_expired_partitions_selects_only_fully_elapsed_months():
    cutoff = date(2025, 11, 1)
    partitions = [
        Partition("p_2025_01", "public", date(2025, 1, 1), date(2025, 2, 1)),
        Partition("p_2025_10", "public", date(2025, 10, 1), date(2025, 11, 1)),
        Partition("p_2025_11", "public", date(2025, 11, 1), date(2025, 12, 1)),
        Partition("p_default", "public", None, None),
    ]
    expired = expired_partitions(partitions, cutoff)
    assert [part.name for part in expired] == ["p_2025_01", "p_2025_10"]


def test_expired_partitions_never_includes_unbounded_partition():
    partitions = [Partition("p_default", "public", None, None)]
    assert expired_partitions(partitions, date(2099, 1, 1)) == []


def test_expired_partitions_is_ordered_by_upper_bound():
    partitions = [
        Partition("b", "public", date(2025, 2, 1), date(2025, 3, 1)),
        Partition("a", "public", date(2025, 1, 1), date(2025, 2, 1)),
    ]
    expired = expired_partitions(partitions, date(2025, 11, 1))
    assert [part.name for part in expired] == ["a", "b"]


def test_quote_ident_rejects_injection():
    with pytest.raises(ValueError):
        quote_ident("trk_event_raw; DROP TABLE users")
    assert quote_ident("trk_event_raw") == '"trk_event_raw"'
