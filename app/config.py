"""Configuration for the raw-event partition retention job.

Every value is read from the environment only. No secret is ever hardcoded and
no default value is a credential.
"""
from __future__ import annotations

import os
from dataclasses import dataclass


class ConfigError(RuntimeError):
    """Raised when a required configuration item is missing or invalid."""


def _get_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _get_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw.strip())
    except ValueError as exc:  # pragma: no cover - defensive
        raise ConfigError(f"{name} must be an integer") from exc
    if value < 1:
        raise ConfigError(f"{name} must be >= 1")
    return value


def _get_str(name: str, default: str = "") -> str:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip()


@dataclass(frozen=True)
class Settings:
    """Immutable runtime settings for one cleanup run."""

    pg_dsn: str
    raw_table: str
    partition_schema: str
    retention_months: int
    archive_enabled: bool
    archive_dir: str
    archive_user: str
    s3_endpoint: str | None
    s3_bucket: str | None
    s3_prefix: str
    alert_webhook: str | None
    dry_run: bool

    @classmethod
    def from_env(cls, dry_run: bool = False) -> "Settings":
        dsn = _get_str("TRK_PG_DSN") or _get_str("DATABASE_URL")
        if not dsn:
            raise ConfigError("TRK_PG_DSN (or DATABASE_URL) is required")

        endpoint = _get_str("TRK_ARCHIVE_S3_ENDPOINT") or None
        bucket = _get_str("TRK_ARCHIVE_S3_BUCKET") or None
        archive_enabled = _get_bool("TRK_ARCHIVE_ENABLED", True)
        if archive_enabled and bucket is not None and endpoint is None:
            raise ConfigError(
                "TRK_ARCHIVE_S3_ENDPOINT is required when a bucket is configured"
            )

        return cls(
            pg_dsn=dsn,
            raw_table=_get_str("TRK_RAW_TABLE", "trk_event_raw") or "trk_event_raw",
            partition_schema=_get_str("TRK_RAW_SCHEMA", "public") or "public",
            retention_months=_get_int("TRK_RAW_RETENTION_MONTHS", 13),
            archive_enabled=archive_enabled,
            archive_dir=_get_str("TRK_ARCHIVE_DIR", "./archive") or "./archive",
            archive_user=_get_str("TRK_ARCHIVE_USER", "archive") or "archive",
            s3_endpoint=endpoint,
            s3_bucket=bucket,
            s3_prefix=_get_str("TRK_ARCHIVE_S3_PREFIX", "trk/raw").strip("/"),
            alert_webhook=_get_str("TRK_ALERT_WEBHOOK") or None,
            dry_run=dry_run,
        )
