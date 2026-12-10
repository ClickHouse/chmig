"""Bookkeeping and index handling on the ClickHouse managed Postgres target."""
from __future__ import annotations

import json
import logging
import re
from concurrent.futures import ThreadPoolExecutor, as_completed

import psycopg
from psycopg import sql

from .catalog import Table
from .db import SCHEMA

log = logging.getLogger("chmig")


def ensure(dst) -> None:
    dst.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
    dst.execute(f"CREATE TABLE IF NOT EXISTS {SCHEMA}.state (k text PRIMARY KEY, v jsonb, at timestamptz DEFAULT now())")
    dst.execute(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.copy_progress (
        tbl text PRIMARY KEY, status text NOT NULL, rows bigint, bytes bigint,
        started_at timestamptz, finished_at timestamptz, error text)""")
    dst.execute(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.deferred_indexes (
        nsp text, name text, tbl text, def text NOT NULL, status text NOT NULL DEFAULT 'dropped',
        error text, PRIMARY KEY (nsp, name))""")
    dst.execute(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.disabled_triggers (
        tbl text, name text, mode "char" NOT NULL, PRIMARY KEY (tbl, name))""")


def set_state(dst, key: str, value) -> None:
    dst.execute(f"INSERT INTO {SCHEMA}.state(k, v) VALUES (%s, %s) "
                "ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v, at = now()", (key, json.dumps(value)))


def get_state(dst, key: str, default=None):
    try:
        row = dst.execute(f"SELECT v FROM {SCHEMA}.state WHERE k = %s", (key,)).fetchone()
    except psycopg.errors.UndefinedTable:
        dst.rollback() if not dst.autocommit else None
        return default
    return row[0] if row else default


def can_disable_fk_triggers(dst) -> bool:
    """session_replication_role=replica skips FK checks and user triggers while
    applying. ClickHouse managed Postgres grants superuser, so this normally works."""
    try:
        with dst.transaction():
            dst.execute("SET LOCAL session_replication_role = replica")
        return True
    except psycopg.Error:
        return False


# The app's own triggers on the migrated tables and their partitions (not FK or
# other internal triggers, and not partition clones: those follow their parent).
USER_TRIGGERS = """
SELECT t.tgrelid::regclass::text, t.tgname, t.tgenabled
FROM pg_trigger t
WHERE NOT t.tgisinternal AND t.tgparentid = 0
  AND t.tgrelid IN (SELECT to_regclass(n) FROM unnest(%s::text[]) n
                    UNION SELECT p.relid FROM unnest(%s::text[]) n, pg_partition_tree(to_regclass(n)) p)
ORDER BY 1, 2
"""
_ENABLE = {"O": "ENABLE TRIGGER", "A": "ENABLE ALWAYS TRIGGER", "R": "ENABLE REPLICA TRIGGER"}


def disable_triggers(dst, tables: list[Table]) -> int:
    """Disable the app's triggers on the target until cutover.

    The rows chmig copies and applies are the source rows as its triggers
    already left them, so firing them again on the target would apply their
    effect twice (an audit row written twice, a counter bumped twice).
    session_replication_role=replica only skips ORIGIN triggers: ALWAYS and
    REPLICA triggers still fire, and without superuser nothing is skipped.
    Each trigger's original mode is recorded so enable_triggers() restores
    exactly that, and a trigger that was already disabled stays so."""
    names = [t.ident.as_string(dst) for t in tables]
    n = 0
    for tbl, name, mode in dst.execute(USER_TRIGGERS, (names, names)).fetchall():
        if mode == "D":
            continue
        with dst.transaction():
            dst.execute(f"INSERT INTO {SCHEMA}.disabled_triggers(tbl, name, mode) VALUES (%s, %s, %s) "
                        "ON CONFLICT DO NOTHING", (tbl, name, mode))
            dst.execute(sql.SQL("ALTER TABLE {} DISABLE TRIGGER {}").format(sql.SQL(tbl), sql.Identifier(name)))
        n += 1
    if n:
        log.info("disabled %d app trigger(s) on the target until cutover, so they don't fire twice", n)
    return n


def enable_triggers(dst) -> int:
    """Restore the triggers disable_triggers() turned off, each in its original mode."""
    try:
        rows = dst.execute(f"SELECT tbl, name, mode FROM {SCHEMA}.disabled_triggers ORDER BY 1, 2").fetchall()
    except psycopg.errors.UndefinedTable:
        return 0
    for tbl, name, mode in rows:
        dst.execute(sql.SQL("ALTER TABLE {} {} {}").format(
            sql.SQL(tbl), sql.SQL(_ENABLE.get(mode, "ENABLE TRIGGER")), sql.Identifier(name)))
    if rows:
        log.info("re-enabled %d app trigger(s) on the target", len(rows))
    return len(rows)


def defer_indexes(dst, tables: list[Table]) -> int:
    """Drop secondary indexes that do not back a constraint, recording their
    definitions so they can be rebuilt in bulk after the initial copy.

    Primary keys, unique indexes, constraints and their indexes stay, so the
    applier's key lookups remain indexed and uniqueness is still enforced.
    Child indexes of a partitioned index are skipped (dropping the parent
    index removes them, and rebuilding it recreates them).
    """
    names = [t.fqn for t in tables]
    rows = dst.execute("""
        SELECT n.nspname, ic.relname, tn.nspname || '.' || tc.relname, pg_get_indexdef(i.indexrelid)
        FROM pg_index i
        JOIN pg_class ic ON ic.oid = i.indexrelid
        JOIN pg_namespace n ON n.oid = ic.relnamespace
        JOIN pg_class tc ON tc.oid = i.indrelid
        JOIN pg_namespace tn ON tn.oid = tc.relnamespace
        WHERE NOT i.indisprimary
          -- Unique indexes stay too. Chunks are read at different moments, so
          -- a value that moved between two rows mid-copy can be copied twice;
          -- with the index in place that chunk is deduplicated, and the queued
          -- change fixes it. Rebuilding it after the copy would fail instead.
          AND NOT i.indisunique
          AND NOT EXISTS (SELECT 1 FROM pg_constraint c WHERE c.conindid = i.indexrelid)
          AND NOT EXISTS (SELECT 1 FROM pg_inherits h WHERE h.inhrelid = i.indexrelid)
          AND tn.nspname || '.' || tc.relname = ANY(%s)
        ORDER BY 1, 2""", (names,)).fetchall()
    for nsp, name, tbl, idef in rows:
        with dst.transaction():
            dst.execute(f"INSERT INTO {SCHEMA}.deferred_indexes(nsp, name, tbl, def) VALUES (%s,%s,%s,%s) "
                        "ON CONFLICT DO NOTHING", (nsp, name, tbl, idef))
            dst.execute(sql.SQL("DROP INDEX {}").format(sql.Identifier(nsp, name)))
    log.info("deferred %d secondary indexes until after the initial copy", len(rows))
    return len(rows)


def rebuild_indexes(dst_url: str, workers: int = 4, maintenance_work_mem: str = "1GB") -> list[tuple[str, str]]:
    """Rebuild deferred indexes in parallel. Returns [(index, error)] for failures."""
    with psycopg.connect(dst_url, autocommit=True) as dst:
        todo = dst.execute(f"SELECT nsp, name, def FROM {SCHEMA}.deferred_indexes "
                           "WHERE status <> 'built' ORDER BY name").fetchall()
    if not todo:
        return []
    log.info("rebuilding %d deferred indexes with %d workers", len(todo), workers)

    def build(nsp, name, idef):
        # pg_get_indexdef emits "ON ONLY parent" for partitioned indexes;
        # replayed verbatim that creates an invalid, childless index.
        stmt = re.sub(r"\bON ONLY\b", "ON", idef, count=1)
        # IF NOT EXISTS: a build that finished just before a restart (dyno
        # cycling, crash) is not redone or reported as a failure.
        stmt = re.sub(r"^CREATE (UNIQUE )?INDEX ", r"CREATE \1INDEX IF NOT EXISTS ", stmt, count=1)
        with psycopg.connect(dst_url, autocommit=True, application_name="chmig-index") as c:
            c.execute(sql.SQL("SET maintenance_work_mem = {}").format(sql.Literal(maintenance_work_mem)))
            try:
                c.execute(stmt)
                c.execute(f"UPDATE {SCHEMA}.deferred_indexes SET status='built', error=NULL WHERE nsp=%s AND name=%s",
                          (nsp, name))
                return None
            except psycopg.Error as e:
                c.execute(f"UPDATE {SCHEMA}.deferred_indexes SET status='failed', error=%s WHERE nsp=%s AND name=%s",
                          (str(e).strip(), nsp, name))
                return str(e).strip()

    failures = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futs = {pool.submit(build, *row): f"{row[0]}.{row[1]}" for row in todo}
        for f in as_completed(futs):
            err = f.result()
            if err:
                log.error("index %s failed: %s", futs[f], err)
                failures.append((futs[f], err))
            else:
                log.info("index %s built", futs[f])
    return failures
