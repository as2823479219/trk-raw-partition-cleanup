"""CSV archive export: gzip on disk, optional upload to object storage."""
from __future__ import annotations

import csv
import gzip
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

log = logging.getLogger(__name__)


class ArchiveError(RuntimeError):
    """Raised when the archive cannot be produced or uploaded."""


@dataclass(frozen=True)
class ArchiveResult:
    partition: str
    local_path: str
    row_count: int
    uploaded: bool
    object_key: str | None


class CsvGzipArchiver:
    """Streams a detached partition into ``<dir>/<partition>.csv.gz``.

    The row count is produced by the export itself, which makes the later
    row-count verification an independent comparison against the live table.
    """

    def __init__(self, settings, storage=None):
        self._settings = settings
        self._storage = storage

    def export(self, partition, row_iter) -> ArchiveResult:
        target_dir = Path(self._settings.archive_dir)
        try:
            target_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ArchiveError(f"cannot create archive dir {target_dir}: {exc}") from exc

        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = target_dir / f"{partition.name}.{stamp}.csv.gz"

        rows = 0
        try:
            with gzip.open(path, "wt", encoding="utf-8", newline="") as handle:
                writer = csv.writer(handle)
                for row in row_iter:
                    writer.writerow(row)
                    # A trailing header-like row never occurs: the exporter is
                    # asked for CSV without header, the header is the first row
                    # of the iterator only when the caller supplies it.
                    rows += 1
        except OSError as exc:
            raise ArchiveError(f"failed to write archive {path}: {exc}") from exc

        uploaded = False
        object_key = None
        if self._storage is not None:
            object_key = self._object_key(partition, stamp)
            try:
                self._storage.upload(path, object_key)
            except Exception as exc:  # noqa: BLE001 - normalised and re-raised
                raise ArchiveError(f"failed to upload {path} to {object_key}: {exc}") from exc
            uploaded = True

        log.info("archived partition %s -> %s (%d rows)", partition.name, path, rows)
        return ArchiveResult(
            partition=partition.name,
            local_path=str(path),
            row_count=rows,
            uploaded=uploaded,
            object_key=object_key,
        )

    def _object_key(self, partition, stamp: str) -> str:
        prefix = self._settings.s3_prefix
        name = f"{partition.name}.{stamp}.csv.gz"
        return f"{prefix}/{partition.name}/{name}" if prefix else f"{partition.name}/{name}"


class S3Storage:
    """Minimal S3-compatible uploader (any endpoint, no cross-border SDK)."""

    def __init__(self, endpoint: str, bucket: str, access_key: str, secret_key: str):
        if not bucket:
            raise ArchiveError("bucket is required for upload")
        self._endpoint = endpoint.rstrip("/")
        self._bucket = bucket
        self._access_key = access_key
        self._secret_key = secret_key

    def upload(self, path: Path, object_key: str) -> None:
        import urllib.error
        import urllib.request

        url = f"{self._endpoint}/{self._bucket}/{object_key}"
        data = Path(path).read_bytes()
        request = urllib.request.Request(
            url,
            data=data,
            method="PUT",
            headers={
                "Content-Type": "application/gzip",
                "Content-Length": str(len(data)),
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=300) as response:
                if response.status >= 300:  # pragma: no cover - defensive
                    raise ArchiveError(f"upload returned {response.status}")
        except urllib.error.HTTPError as exc:
            raise ArchiveError(f"upload failed with HTTP {exc.code}") from exc
        except urllib.error.URLError as exc:
            raise ArchiveError(f"upload failed: {exc.reason}") from exc


def build_storage(settings):
    """Return an uploader when archive upload is configured, else ``None``."""
    if not settings.archive_enabled or not settings.s3_bucket:
        return None
    access_key = os.getenv("TRK_ARCHIVE_S3_ACCESS_KEY", "")
    secret_key = os.getenv("TRK_ARCHIVE_S3_SECRET_KEY", "")
    if not access_key or not secret_key:
        raise ArchiveError(
            "TRK_ARCHIVE_S3_ACCESS_KEY / TRK_ARCHIVE_S3_SECRET_KEY are required"
        )
    return S3Storage(
        endpoint=settings.s3_endpoint or "",
        bucket=settings.s3_bucket,
        access_key=access_key,
        secret_key=secret_key,
    )
