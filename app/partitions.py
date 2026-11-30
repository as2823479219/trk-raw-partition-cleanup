"""Partition discovery, boundary parsing and retention cut-off maths.

All functions here are pure (no database access) so the retention rules can be
unit tested without a PostgreSQL instance.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timezone

_BOUND_RE = re.compile(
    r"FOR\s+VALUES\s+FROM\s*\(([^)]*)\)\s*TO\s*\(([^)]*)\)",
    re.IGNORECASE | re.DOTALL,
)
_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})")


@dataclass(frozen=True)
class Partition:
    """A single child partition of the raw event table."""

    name: str
    schema: str
    lower: date | None  # inclusive
    upper: date | None  # exclusive

    @property
    def qualified_name(self) -> str:
        return f"{quote_ident(self.schema)}.{quote_ident(self.name)}"

    @property
    def is_bounded(self) -> bool:
        return self.upper is not None


def quote_ident(raw: str) -> str:
    """Quote an SQL identifier, rejecting anything unexpected."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", raw):
        raise ValueError(f"unsafe identifier: {raw!r}")
    return f'"{raw}"'


def _parse_token(token: str) -> date | None:
    token = token.strip()
    if len(token) >= 2 and token[0] == "'" and token[-1] == "'":
        token = token[1:-1].strip()
    upper = token.upper()
    if upper in {"MINVALUE", "MAXVALUE", "NULL", "DEFAULT"}:
        return None
    match = _DATE_RE.match(token)
    if not match:
        # A non-date bound is treated as unbounded: safer to never expire it.
        return None
    year, month, day = (int(g) for g in match.groups())
    return date(year, month, day)


def parse_partition_bound(expression: str | None) -> tuple[date | None, date | None]:
    """Parse ``pg_get_expr(relpartbound, ...)`` output.

    Returns ``(lower, upper)`` where ``lower`` is inclusive and ``upper`` is
    exclusive. Any bound that cannot be interpreted as a date yields ``None``
    so that the partition is never considered expired.
    """
    if not expression:
        return (None, None)
    match = _BOUND_RE.search(expression)
    if not match:
        return (None, None)
    return (_parse_token(match.group(1)), _parse_token(match.group(2)))


def add_months(anchor: date, months: int) -> date:
    """Shift ``anchor`` by ``months`` keeping the day of month where possible."""
    total = (anchor.year * 12 + (anchor.month - 1)) - months
    year, month = divmod(total, 12)
    month += 1
    day = anchor.day
    while day > 28:
        try:
            return date(year, month, day)
        except ValueError:
            day -= 1
    return date(year, month, day)


def retention_cutoff(now: datetime, retention_months: int) -> date:
    """First day of the month in which the retention window starts.

    A partition is expired when its exclusive upper bound is on or before this
    date, i.e. the whole month lies outside the retention window. Rounding the
    window start down to the first of its month makes the job slightly more
    conservative than the configured retention: data is kept a little longer,
    never removed early.
    """
    if retention_months < 1:
        raise ValueError("retention_months must be >= 1")
    if now.tzinfo is not None:
        now = now.astimezone(timezone.utc)
    anchor = date(now.year, now.month, 1)
    return add_months(anchor, retention_months)


def expired_partitions(partitions, cutoff: date) -> list[Partition]:
    """Return bounded partitions whose whole range ends on or before ``cutoff``."""
    expired = [
        part
        for part in partitions
        if part.is_bounded and part.upper is not None and part.upper <= cutoff
    ]
    return sorted(expired, key=lambda part: (part.upper, part.name))
