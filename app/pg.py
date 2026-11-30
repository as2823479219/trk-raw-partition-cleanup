"""PostgreSQL adapter: partition discovery, DETACH/DROP, job log.

psycopg is imported lazily so the pure logic and its unit tests run on a host
without a PostgreSQL driver or server.
"""
from __future__ import annotations

import json
import logging
from contextlib import contextmanager

from .partitions import Partition, parse_partition_bound, quote_ident

log = logging.getLogger(__name__)

_PARTITION_SQL = """
SELECT c.relname AS name,
       n.nspname AS schema,
       pg_get_expr(c.relpartbound, c.oid) AS bound
FROM pg_inherits i
JOIN pg_class c ON c.oid = i.inhrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
JOIN pg_class p ON p.oid = i.inhparent
JOIN pg_namespace pn ON pn.oid = p.relnamespace
WHERE p.relname = %s AND pn.nspname = %s
ORDER BY c.relname
"""


class PostgresAdapter:
    """Thin, explicit wrapper around the few statements the job needs."""

    def __init__(self, dsn: str, raw_table: str, schema: str = "public"):
        self._dsn = dsn
        self._raw_table = raw_table
        self._schema = schema
        self._conn = None

    # -- connection ---------------------------------------------------
    def connect(self) -> None:
        import psycopg

        self._conn = psycopg.connect(self._dsn, autocommit=False)
        log.info("connected to PostgreSQL")

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    @contextmanager
    def _cursor(self):
        if self._conn is None:
            raise RuntimeError("database connection is not open")
        with self._conn.cursor() as cur:
            yield cur

    # -- discovery ----------------------------------------------------
    def list_partitions(self) -> list[Partition]:
        with self._cursor() as cur:
            cur.execute(_PARTITION_SQL, (self._raw_table, self._schema))
            rows = cur.fetchall()
        partitions = []
        for name, schema, bound in rows:
            lower, upper = parse_partition_bound(bound)
            partitions.append(Partition(name=name, schema=schema, lower=lower, upper=upper))
        return partitions

    def count_partition(self, partition: Partition) -> int:
        with self._cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {partition.qualified_name}")
            return int(cur.fetchone()[0])

    def iter_partition_rows(self, partition: Partition, batch_size: int = 5000):
        """Yield CSV-ready rows from a detached partition."""
        with self._cursor() as cur:
            cur.execute(f"SELECT * FROM {partition.qualified_name}")
            while True:
                batch = cur.fetchmany(batch_size)
                if not batch:
                    return
                for row in batch:
                    yield list(row)

    # -- state changes ------------------------------------------------
    def detach_partition(self, partition: Partition) -> None:
        sql = (
            f"ALTER TABLE {quote_ident(self._schema)}.{quote_ident(self._raw_table)} "
            f"DETACH PARTITION {partition.qualified_name}"
        )
        with self._cursor() as cur:
            cur.execute(sql)
        self._conn.commit()
        log.info("detached partition %s", partition.name)

    def drop_partition(self, partition: Partition) -> None:
        with self._cursor() as cur:
            cur.execute(f"DROP TABLE {partition.qualified_name}")
        self._conn.commit()
        log.info("dropped partition %s", partition.name)

    # -- job log ------------------------------------------------------
    def start_job(self, job_id: str, retention_months: int, dry_run: bool,
                  cutoff: str, detail: list) -> None:
        sql = (
            "INSERT INTO ops_job_log "
            "(job_id, job_type, retention_months, dry_run, cutoff_date, status, detail) "
            "VALUES (%s, 'trk_raw_partition_cleanup', %s, %s, %s, 'running', %s)"
        )
        with self._cursor() as cur:
            cur.execute(sql, (job_id, retention_months, dry_run, cutoff,
                              json.dumps(detail, ensure_ascii=False)))
        self._conn.commit()

    def finish_job(self, job_id: str, status: str, detail: list, error: str | None = None) -> None:
        sql = (
            "UPDATE ops_job_log SET status = %s, detail = %s, error = %s, "
            "finished_at = now() WHERE job_id = %s"
        )
        with self._cursor() as cur:
            cur.execute(sql, (status, json.dumps(detail, ensure_ascii=False), error, job_id))
        self._conn.commit()
