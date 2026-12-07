"""Primary key integrity checks on the source.

Old Postgres releases (and some collation changes, e.g. a glibc upgrade under
text keys) left some databases with corrupt btree indexes: two heap rows with
the same primary key, or heap rows the index does not point to. A migration
must not hide that:
  * the copy relies on the target's unique index, and its dedup path
    (ON CONFLICT DO NOTHING) would silently keep one of two duplicates;
  * apply looks rows up by key, normally through the source index, so a row
    the index misses would be deleted on the target.

So before capture is installed, `setup` (and `chmig check-keys`) runs:
  1. amcheck's bt_index_check(heapallindexed => true) on every primary key and
     unique index of the tables in scope, with checkunique => true where
     amcheck supports it (1.4+, PostgreSQL 17+). It takes only AccessShareLock.
  2. A duplicate-key scan that reads the heap with index scans disabled, so a
     corrupt index cannot hide duplicates. Skipped when amcheck already ran
     with checkunique.
  3. When amcheck could not run (managed Postgres often installs it but
     withholds EXECUTE), the heap row count against the count reached through
     the key index, in one snapshot: catches rows the index misses.
Apply cannot see a duplicate key: the planner treats the key as unique and
joins to the first matching row, so one of the duplicates reaches the target.
Exact verify also hashes the source with index scans disabled, so a row the
index misses or duplicates show up as a mismatch there too.
"""
from __future__ import annotations

import logging

import psycopg
from psycopg import errors, sql

from .catalog import Table
from .db import qcols

log = logging.getLogger("chmig")

NO_INDEX_SCANS = ("SET LOCAL enable_indexscan = off", "SET LOCAL enable_indexonlyscan = off",
                  "SET LOCAL enable_bitmapscan = off")

UNIQUE_INDEXES = """
SELECT i.indexrelid::regclass::text, i.indexrelid
FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am am ON am.oid = c.relam
WHERE i.indisunique AND i.indisvalid AND am.amname = 'btree'
  AND (i.indrelid = %(t)s::regclass  -- pg_partition_tree is empty for a plain table
       OR i.indrelid IN (SELECT relid FROM pg_partition_tree(%(t)s::regclass) WHERE isleaf))
ORDER BY 1
"""


EXIT_KEY_CORRUPTION = 3


class KeyCorruption(RuntimeError):
    """Source keys are corrupt. Retrying cannot help, so workers stop instead of looping."""


def _amcheck(src) -> tuple[str | None, bool]:
    """(version, created_here). Creates the extension if allowed; None if unavailable."""
    v = src.execute("SELECT extversion FROM pg_extension WHERE extname = 'amcheck'").fetchone()
    if v:
        return v[0], False
    try:
        with src.transaction():
            src.execute("CREATE EXTENSION amcheck")
    except (errors.InsufficientPrivilege, errors.UndefinedFile, errors.FeatureNotSupported,
            errors.RaiseException, errors.ObjectNotInPrerequisiteState) as e:
        log.warning("amcheck is not available on the source (%s); using the heap scan only",
                    str(e).splitlines()[0])
        return None, False
    v = src.execute("SELECT extversion FROM pg_extension WHERE extname = 'amcheck'").fetchone()
    return v[0], True


def _ver(v: str) -> tuple[int, ...]:
    return tuple(int(x) for x in v.split(".") if x.isdigit())


def duplicate_keys(conn, t: Table, limit: int = 5) -> list[tuple]:
    """Keys that appear more than once in the heap (index scans off). Runs in one statement, so one snapshot."""
    with conn.transaction():
        for q in NO_INDEX_SCANS:
            conn.execute(q)
        return conn.execute(sql.SQL("SELECT {k}, count(*) FROM {frm} GROUP BY {k} HAVING count(*) > 1 LIMIT {n}").format(
            k=qcols(t.key_cols), frm=t.from_clause, n=sql.Literal(limit))).fetchall()


def index_vs_heap(conn, t: Table) -> tuple[int, int] | None:
    """(rows in the heap, rows reached through the key index) in one snapshot; None if no index plan.

    The amcheck-free way to find heap rows the key index does not point to
    (heapallindexed needs amcheck, which managed Postgres often withholds).
    """
    by_index = sql.SQL("SELECT count(*) FROM (SELECT {k} FROM {frm} ORDER BY {k}) s").format(
        k=qcols(t.key_cols), frm=t.from_clause)
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        for q in NO_INDEX_SCANS:
            conn.execute(q)
        heap = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(t.from_clause)).fetchone()[0]
        for q in ("SET LOCAL enable_indexscan = on", "SET LOCAL enable_indexonlyscan = on",
                  "SET LOCAL enable_seqscan = off", "SET LOCAL enable_sort = off"):
            conn.execute(q)
        plan = "\n".join(r[0] for r in conn.execute(sql.SQL("EXPLAIN ") + by_index).fetchall())
        if "Seq Scan" in plan or "Index" not in plan:
            return None
        return heap, conn.execute(by_index).fetchone()[0]


def check_keys(src_url: str, tables: list[Table], use_amcheck: bool = True) -> list[str]:
    """Returns a list of problems (empty when every key checks out)."""
    problems: list[str] = []
    with psycopg.connect(src_url, autocommit=True, application_name="chmig-keycheck") as src:
        version, created = _amcheck(src) if use_amcheck else (None, False)
        amcheck = bool(version)  # turned off below if this role may not execute it
        checkunique = amcheck and _ver(version) >= (1, 4)
        try:
            for t in tables:
                mine = len(problems)
                checked = False  # amcheck covered every key index of this table
                if amcheck:
                    checked = True
                    for name, oid in src.execute(UNIQUE_INDEXES, {"t": t.ident.as_string(src)}).fetchall():
                        q = "SELECT bt_index_check(index => %s, heapallindexed => true" + \
                            (", checkunique => true)" if checkunique else ")")
                        try:
                            src.execute(q, (oid,))
                        except errors.InsufficientPrivilege:
                            log.warning("amcheck %s is installed but this role may not execute bt_index_check "
                                        "(usual on managed Postgres); checking with heap scans instead", version)
                            amcheck = checkunique = checked = False
                            break
                        except (errors.IndexCorrupted, errors.DataCorrupted, errors.UniqueViolation) as e:
                            problems.append(f"{t.fqn}: index {name} is corrupt: {str(e).splitlines()[0]}")
                if not (checked and checkunique):
                    dups = duplicate_keys(src, t)
                    if dups:
                        shown = ", ".join(f"{d[:-1]} x{d[-1]}" for d in dups)
                        problems.append(f"{t.fqn}: duplicate primary key values in the heap: {shown}")
                if not checked:
                    counts = index_vs_heap(src, t)
                    if counts is None:
                        log.warning("%s: no index plan for the key; rows the index misses cannot be checked", t.fqn)
                    elif counts[0] != counts[1]:
                        problems.append(f"{t.fqn}: the key index reaches {counts[1]:,} rows but the heap has "
                                        f"{counts[0]:,} (index entries missing)")
                if len(problems) > mine:
                    log.error("CORRUPT  %s", t.fqn)
                else:
                    log.info("keys ok  %s", t.fqn)
        finally:
            if created:
                src.execute("DROP EXTENSION IF EXISTS amcheck")
    if amcheck:
        how = f"amcheck {version}" + (" with checkunique" if checkunique else " + heap duplicate scan")
    else:
        how = "heap duplicate scan + index-vs-heap row counts" + (" (amcheck not executable)" if version else "")
    if problems:
        log.error("key check (%s) found %d problem(s). Resolve duplicates on the source (keep the right row, "
                  "delete the others), then REINDEX the affected indexes, before migrating.", how, len(problems))
    else:
        log.info("key check (%s): %d tables ok", how, len(tables))
    return problems
