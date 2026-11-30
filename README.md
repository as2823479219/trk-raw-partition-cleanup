# Raw Event Partition Retention Cleanup

Monthly cleanup job for the raw tracking-event table (`trk_event_raw`): it
detaches partitions that fall outside the retention window, exports them to a
compressed CSV archive, verifies the archived row count against the source
partition, and only then drops the partition. The rolling aggregate table
(`trk_event_daily`) is never touched.

Fail-closed by design: any failed step stops the run, keeps the affected
partition, and raises an alert. No broad `except` swallows an error and
continues.

## 1. Execution order

| # | Step | On failure |
|---|------|-----------|
| 1 | Compute the cut-off from `TRK_RAW_RETENTION_MONTHS` (default `13`) | exit 2 (config error) |
| 2 | Discover child partitions and select those whose **exclusive upper bound** is `<=` the cut-off | exit 1 |
| 3 | Write the operations log (`ops_job_log`) listing every target partition **before** any state change | exit 1, alert |
| 4 | `DETACH PARTITION` each target | abort, alert, partition untouched |
| 5 | `COPY` the detached table to `CSV` -> `gzip` -> upload to object storage (skipped when `TRK_ARCHIVE_ENABLED=false`) | abort, alert, partition kept |
| 6 | Verify: rows written == rows in the table, **and** rows re-read from the `.csv.gz` file == rows in the table | abort, alert, partition kept, **never dropped** |
| 7 | `DROP TABLE` the detached partition | abort, alert |
| 8 | Persist the final status back into `ops_job_log` | logged, original error re-raised |

The retention cut-off is rounded down to the first day of its month, so data is
held slightly longer than the configured retention, never removed early.

## 2. Dry-run

```bash
python -m app --dry-run
```

Prints the partitions that *would* be processed. Dry-run has **zero side
effects**: no `DETACH`, no export, no `DROP`, and no row written to
`ops_job_log` (the operations log is only written on a real run, which is what
keeps dry-run auditable and safe at the same time).

Example output:

```json
{
  "status": "dry_run",
  "cutoff": "2025-10-01",
  "retention_months": 13,
  "dry_run": true,
  "partitions": [
    {"partition": "trk_event_raw_2025_01", "upper": "2025-02-01", "status": "planned"},
    {"partition": "trk_event_raw_2025_02", "upper": "2025-03-01", "status": "planned"}
  ]
}
```

## 3. Environment variables

| Variable | Required | Default | Purpose |
|----------|----------|---------|---------|
| `TRK_PG_DSN` (or `DATABASE_URL`) | yes | – | PostgreSQL connection string |
| `TRK_RAW_RETENTION_MONTHS` | no | `13` | Retention window in months |
| `TRK_RAW_TABLE` | no | `trk_event_raw` | Parent partitioned table |
| `TRK_RAW_SCHEMA` | no | `public` | Schema of the parent table |
| `TRK_ARCHIVE_ENABLED` | no | `true` | Set `false` to skip export/upload |
| `TRK_ARCHIVE_DIR` | no | `./archive` | Local staging directory for `.csv.gz` |
| `TRK_ARCHIVE_S3_ENDPOINT` | when uploading | – | S3-compatible endpoint |
| `TRK_ARCHIVE_S3_BUCKET` | when uploading | – | Target bucket |
| `TRK_ARCHIVE_S3_PREFIX` | no | `trk/raw` | Object key prefix |
| `TRK_ARCHIVE_S3_ACCESS_KEY` | when uploading | – | Object storage credential |
| `TRK_ARCHIVE_S3_SECRET_KEY` | when uploading | – | Object storage credential |
| `TRK_ALERT_WEBHOOK` | recommended | – | Alert endpoint (JSON POST) |

Credentials are read from the environment only; nothing is committed to the
repository.

## 4. Run and test

```bash
python -m pip install -r requirements-dev.txt

# unit tests (no PostgreSQL, no network)
python -m pytest tests -v

# real run against a database
export TRK_PG_DSN="postgresql://user:pass@host:5432/db"
python -m app --dry-run
python -m app
```

The unit tests use fakes for the database and the archiver, so the retention
rules, the ordering guarantee (`DETACH` before `DROP`, log before mutation),
every abort path and the aggregate table isolation are all verified without
infrastructure. See `TEST_RESULTS.txt` for the recorded run.

Fixture schema for a local database: `migrations/001_init.sql`.

## 5. Scheduling

`k8s/cronjob.yaml` runs the job at 02:30 on the 1st of every month with
`backoffLimit: 0` (a failure stays failed and alerts instead of being retried
blindly) and `concurrencyPolicy: Forbid`.

Plain crontab equivalent:

```cron
30 2 1 * * cd /opt/trk-cleanup && /usr/bin/python3 -m app >> /var/log/trk-cleanup.log 2>&1
```

## 6. Alerting and recovery

* Alerts are a JSON `POST` to `TRK_ALERT_WEBHOOK` with `level`, `subject` and
  `detail`. Delivery failure is logged but never masks the original error.
* After an abort, inspect `ops_job_log` for the failing `job_id`, `status` and
  `error`. The `detail` column holds the per-partition outcome.
* A partition that failed verification stays as a detached standalone table
  (same name, no longer part of the parent). Recover by re-exporting it and
  comparing `SELECT count(*)` with the `.csv.gz` line count manually; drop it
  only after the counts match. Never re-run the job until the kept partition is
  resolved — the next run will not see it as a child partition.
* The job is idempotent per month: it discovers current children at runtime, so
  re-running after a successful run is a no-op.

## 7. Integration points (stubs)

* **Ingestion side** (dependency `S2-INFRA` / tracking SDKs): creating next
  month's partition and rolling up into `trk_event_daily` are outside this job;
  the daily aggregate is assumed to be maintained by ingestion.
* **Object storage**: any S3-compatible endpoint; the uploader speaks plain
  HTTP `PUT` and does not depend on a vendor SDK.
* **CI/CD**: image build and secret injection are handled by the platform's
  pipeline (`secretRef: trk-cleanup-secrets` in the CronJob manifest).
* **Metrics/alerts**: `ops_job_log` is the single source of truth; hook the
  platform's alertmanager to `status='failed'` rows.

## 8. Data handling

Only synthetic fixture data is used. Table and column names are neutral, the
repository contains no customer identifier, and no third-party SDK that could
send data abroad is used. All SQL identifiers coming from the database are
quoted and validated before use.

## 9. Layout

```
app/config.py       environment-driven settings
app/partitions.py   boundary parsing, retention cut-off, expiry selection (pure)
app/archive.py      CSV + gzip export, optional object-storage upload
app/verify.py       archive row counting and comparison
app/alert.py        webhook alerting
app/pg.py           PostgreSQL adapter (discovery, DETACH/DROP, job log)
app/cleaner.py      orchestration, fail-closed
app/__main__.py     CLI
migrations/         fixture schema
k8s/                CronJob manifest
tests/              32 unit tests
```
