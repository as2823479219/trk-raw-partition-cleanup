"""CLI entry point: ``python -m app --dry-run``."""
from __future__ import annotations

import argparse
import json
import logging
import sys

from .alert import Alerter
from .archive import CsvGzipArchiver, build_storage
from .cleaner import CleanupAborted, run
from .config import ConfigError, Settings
from .pg import PostgresAdapter


def _configure_logging(verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Raw event partition retention cleanup (fail-closed)."
    )
    parser.add_argument("--dry-run", action="store_true",
                        help="only list the partitions that would be processed")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args(argv)

    _configure_logging(args.verbose)

    try:
        settings = Settings.from_env(dry_run=args.dry_run)
    except ConfigError as exc:
        logging.error("configuration error: %s", exc)
        return 2

    db = PostgresAdapter(
        dsn=settings.pg_dsn,
        raw_table=settings.raw_table,
        schema=settings.partition_schema,
    )
    alerter = Alerter(settings.alert_webhook)
    archiver = CsvGzipArchiver(settings, storage=build_storage(settings))

    db.connect()
    try:
        report = run(settings, db, archiver, alerter)
    except CleanupAborted as exc:
        print(json.dumps({"status": "failed", "reason": str(exc),
                          "stage": exc.stage, "partition": exc.partition},
                         ensure_ascii=False))
        return 1
    finally:
        db.close()

    print(json.dumps(
        {
            "status": report.status,
            "job_id": report.job_id,
            "cutoff": report.cutoff,
            "retention_months": report.retention_months,
            "dry_run": report.dry_run,
            "partitions": report.as_detail(),
        },
        ensure_ascii=False,
        indent=2,
    ))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
