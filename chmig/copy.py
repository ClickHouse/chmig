"""Initial data copy: parallel COPY streams sharing one exported snapshot.

Correctness argument: capture triggers are committed on every table *before*
the snapshot is taken, so every change not visible in the snapshot is in a
delta table. The applier re-reads current rows by key, so changes that *are*
in the snapshot and also queued are simply re-applied (idempotent).

Because of that, the copy is resumable table by table: a table finished in an
earlier attempt (and an older snapshot) is still made correct by the deltas
queued since capture was installed. Unfinished tables are emptied and redone.
"""
from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import psycopg
from psycopg import sql

from .catalog import Table
from .db import SCHEMA, qcols, stream_copy

log = logging.getLogger("chmig")


def _done(dst) -> set[str]:
    return {r[0] for r in dst.execute(f"SELECT tbl FROM {SCHEMA}.copy_progress WHERE status = 'done'").fetchall()}


def _size_order(src, tables: list[Table]) -> list[Table]:
    sizes = {}
    for t in tables:
        sizes[t.fqn] = src.execute(
            "SELECT GREATEST(pg_total_relation_size(%(o)s::oid), "
            "COALESCE((SELECT sum(pg_total_relation_size(relid)) FROM pg_partition_tree(%(o)s::oid)), 0))",
            {"o": t.oid}).fetchone()[0]
    # Largest first so the long pole starts immediately.
    return sorted(tables, key=lambda t: sizes[t.fqn], reverse=True)


def copy_table(src_url: str, dst_url: str, snapshot: str | None, t: Table, replica_role: bool) -> tuple[int, int]:
    with psycopg.connect(src_url, autocommit=True, application_name="chmig-copy") as src, \
         psycopg.connect(dst_url, autocommit=True, application_name="chmig-copy") as dst:
        src.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        dst.execute("BEGIN")
        if snapshot:
            src.execute(sql.SQL("SET TRANSACTION SNAPSHOT {}").format(sql.Literal(snapshot)))
        if replica_role:
            dst.execute("SET LOCAL session_replication_role = replica")
        dst.execute(f"INSERT INTO {SCHEMA}.copy_progress(tbl, status, started_at) VALUES (%s, 'copying', now()) "
                    "ON CONFLICT (tbl) DO UPDATE SET status='copying', started_at=now(), error=NULL", (t.fqn,))
        # Leftovers from an interrupted attempt. DELETE, not TRUNCATE, because
        # TRUNCATE refuses tables referenced by foreign keys.
        if dst.execute(sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(t.ident)).fetchone()[0]:
            log.info("%s: clearing partial data from an earlier attempt", t.fqn)
            dst.execute(sql.SQL("DELETE FROM {}").format(t.ident))
        cols = qcols(t.cols)
        moved = stream_copy(
            src.cursor(), sql.SQL("COPY (SELECT {} FROM {}) TO STDOUT").format(cols, t.from_clause),
            dst.cursor(), sql.SQL("COPY {} ({}) FROM STDIN").format(t.ident, cols))
        rows = dst.execute(sql.SQL("SELECT count(*) FROM {}").format(t.ident)).fetchone()[0]
        dst.execute(f"UPDATE {SCHEMA}.copy_progress SET status='done', rows=%s, bytes=%s, finished_at=now() "
                    "WHERE tbl=%s", (rows, moved, t.fqn))
        dst.execute("COMMIT")
        src.execute("COMMIT")
        return rows, moved


def initial_copy(src_url: str, dst_url: str, tables: list[Table], workers: int, replica_role: bool) -> list[str]:
    with psycopg.connect(dst_url, autocommit=True) as dst:
        done = _done(dst)
    with psycopg.connect(src_url, autocommit=True) as s:
        todo = _size_order(s, [t for t in tables if t.fqn not in done])
    if done:
        log.info("resuming copy: %d tables already done, %d to go", len(done), len(todo))
    if not todo:
        return []

    # Hold an exporting transaction open for the whole copy so every worker
    # reads the same snapshot (consistent across tables, and FKs line up).
    coord = psycopg.connect(src_url, autocommit=True, application_name="chmig-snapshot")
    coord.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    snapshot = coord.execute("SELECT pg_export_snapshot()").fetchone()[0]
    log.info("exported snapshot %s; copying %d tables with %d workers", snapshot, len(todo), workers)

    failures: list[str] = []
    started = time.time()
    lock = threading.Lock()
    total = {"rows": 0, "bytes": 0, "n": 0}
    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {pool.submit(copy_table, src_url, dst_url, snapshot, t, replica_role): t for t in todo}
            for f in as_completed(futs):
                t = futs[f]
                try:
                    rows, moved = f.result()
                    with lock:
                        total["rows"] += rows
                        total["bytes"] += moved
                        total["n"] += 1
                    log.info("[%d/%d] copied %s: %s rows, %.1f MB", total["n"], len(todo), t.fqn,
                             f"{rows:,}", moved / 1e6)
                except Exception as e:  # keep going; report at the end
                    failures.append(t.fqn)
                    log.error("copy of %s failed: %s", t.fqn, e)
                    with psycopg.connect(dst_url, autocommit=True) as dst:
                        dst.execute(f"UPDATE {SCHEMA}.copy_progress SET status='failed', error=%s WHERE tbl=%s",
                                    (str(e), t.fqn))
    finally:
        coord.execute("ROLLBACK")
        coord.close()
    secs = time.time() - started
    log.info("initial copy finished in %.0fs: %s rows, %.1f MB (%.1f MB/s)", secs, f"{total['rows']:,}",
             total["bytes"] / 1e6, total["bytes"] / 1e6 / max(secs, 1e-9))
    return failures
