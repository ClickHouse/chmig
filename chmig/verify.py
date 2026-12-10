"""Source vs target comparison.

When capture is installed on the source, verify is exact even while the
source keeps taking writes: it applies one final round that takes every queued
key, then hashes each table on the source inside that round's snapshot and on
the target right after the round commits (the approach comes from
pg_triggerfish). Without capture it compares the two sides as they are, which
only holds once writes have stopped.
"""
from __future__ import annotations

import logging

import psycopg
from psycopg import sql

from .apply import Applier
from .catalog import Table, sequences, table_sequences
from .db import SCHEMA, SESSION, qcols
from .keycheck import NO_INDEX_SCANS

# Same text form for every value on both sides, whatever each server's defaults.
_SESSION = SESSION

log = logging.getLogger("chmig")


def _count(conn, t: Table, timeout_ms: int) -> int | None:
    try:
        with conn.transaction():
            conn.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(timeout_ms)))
            for q in NO_INDEX_SCANS:  # count heap rows, not index entries
                conn.execute(q)
            return conn.execute(sql.SQL("SELECT count(*) FROM {}").format(t.from_clause)).fetchone()[0]
    except psycopg.errors.QueryCanceled:
        return None


def _checksum(conn, t: Table, timeout_ms: int) -> str | None:
    """Order-independent: a sum of per-row hashes, so no sort and no collation dependence."""
    try:
        with conn.transaction():
            conn.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(timeout_ms)))
            for q in NO_INDEX_SCANS:
                conn.execute(q)
            return conn.execute(_hash_sql(t)).fetchone()[1]
    except psycopg.errors.QueryCanceled:
        return None


def _hash_sql(t: Table) -> sql.Composable:
    return sql.SQL("SELECT count(*), coalesce(sum(('x' || substr(md5(ROW({cols})::text), 1, 15))::bit(60)::bigint), 0)::text "
                   "FROM {frm}").format(cols=qcols(t.cols), frm=t.from_clause)


def _capture_installed(src, tables: list[Table]) -> bool:
    return bool(tables) and all(
        src.execute("SELECT to_regclass(%s) IS NOT NULL", (t.delta_ident.as_string(src),)).fetchone()[0]
        for t in tables)


def _copy_unfinished(dst) -> list[str]:
    if not dst.execute("SELECT to_regclass(%s) IS NOT NULL", (f"{SCHEMA}.copy_progress",)).fetchone()[0]:
        return []
    return [r[0] for r in dst.execute(f"SELECT tbl FROM {SCHEMA}.copy_progress WHERE status <> 'done' ORDER BY 1")]


def verify_exact(src_url: str, dst_url: str, tables: list[Table], timeout_s: int = 3600,
                 replica_role: bool = True) -> dict[str, tuple]:
    """Hash every table at one consistent point. Returns {fqn: (src_count, src_hash, dst_count, dst_hash)}.

    Holds the apply lock, one source snapshot and ACCESS SHARE locks on every
    table while it hashes, so a running `chmig sync` pauses and TRUNCATE or DDL
    waits until it finishes. Writes carry on.
    """
    out: dict[str, tuple] = {}

    def check(s, d):
        for c in (s, d):
            for q in _SESSION:
                c.execute(q.replace("SET ", "SET LOCAL ", 1) if c is s else q)
        s.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(timeout_s * 1000)))
        for q in NO_INDEX_SCANS:  # read the heap, so a corrupt source index cannot hide rows or duplicates
            s.execute(q)
        d.execute(sql.SQL("SET statement_timeout = {}").format(sql.Literal(timeout_s * 1000)))
        for t in tables:
            # A timeout on one table must not discard the others' results:
            # a savepoint keeps the snapshot usable for the next table.
            s.execute("SAVEPOINT h")
            try:
                a = s.execute(_hash_sql(t)).fetchone()
                s.execute("RELEASE SAVEPOINT h")
                b = d.execute(_hash_sql(t)).fetchone()
            except psycopg.errors.QueryCanceled:
                if s.info.transaction_status == psycopg.pq.TransactionStatus.INERROR:
                    s.execute("ROLLBACK TO SAVEPOINT h")
                out[t.fqn] = None
                continue
            out[t.fqn] = (a[0], a[1], b[0], b[1])

    ap = Applier(src_url, dst_url, tables, replica_role=replica_role)
    try:
        ap.drain()  # most of the backlog first, in normal batches, so the final round is small
        while True:
            ap.round(check=check)
            if not ap.blocked:
                return out
    finally:
        ap.close()


def verify(src_url: str, dst_url: str, tables: list[Table], checksum: bool = False,
           timeout_s: int = 300, live: bool | None = None, replica_role: bool = True,
           schemas: list[str] | None = None) -> int:
    """Returns 0 when everything matches, 1 for warnings only, 2 for mismatches.

    live: True = exact verify through the capture queue (see verify_exact);
    False = compare the tables as they are; None = live when capture is installed.
    """
    worst = 0
    with psycopg.connect(src_url, autocommit=True) as src, psycopg.connect(dst_url, autocommit=True) as dst:
        for c in (src, dst):
            for q in _SESSION:
                c.execute(q)
        missing = [t for t in tables if not dst.execute(
            "SELECT to_regclass(%s) IS NOT NULL", (t.ident.as_string(dst),)).fetchone()[0]]
        for t in missing:
            log.error("MISSING  %s does not exist on target", t.fqn)
            worst = 2
        if live is None:
            live = _capture_installed(src, tables)
        unfinished = _copy_unfinished(dst)
        if live and unfinished:
            log.error("the initial copy has not finished for %s; run `chmig copy` first", ", ".join(unfinished))
            return 2
    if live and not missing:
        log.info("exact verify: applying the queue and hashing both sides at one snapshot")
        res = verify_exact(src_url, dst_url, tables, timeout_s, replica_role)
        for t in tables:
            if res.get(t.fqn) is None:
                # Not shown to match: that is a failure, not a warning.
                log.error("TIMEOUT  %s hashing did not finish in %ss (raise --timeout); NOT verified", t.fqn, timeout_s)
                worst = 2
                continue
            a, ha, b, hb = res[t.fqn]
            if a != b:
                log.error("MISMATCH %s rows source=%s target=%s", t.fqn, a, b)
                worst = 2
            elif ha != hb:
                log.error("MISMATCH %s content differs (%s rows each)", t.fqn, f"{a:,}")
                worst = 2
            else:
                log.info("OK       %s (%s rows, exact)", t.fqn, f"{a:,}")
    with psycopg.connect(src_url, autocommit=True) as src, psycopg.connect(dst_url, autocommit=True) as dst:
        for c in (src, dst):
            for q in _SESSION:
                c.execute(q)
        for t in ([] if live else tables):
            if t in missing:
                continue
            a, b = _count(src, t, timeout_s * 1000), _count(dst, t, timeout_s * 1000)
            if a is None or b is None:
                log.error("TIMEOUT  %s count did not finish in %ss; NOT verified", t.fqn, timeout_s)
                worst = 2
                continue
            if a != b:
                log.error("MISMATCH %s rows source=%s target=%s", t.fqn, a, b)
                worst = 2
                continue
            if checksum:
                ca, cb = _checksum(src, t, timeout_s * 1000), _checksum(dst, t, timeout_s * 1000)
                if ca is None or cb is None:
                    log.error("TIMEOUT  %s checksum did not finish; NOT verified", t.fqn)
                    worst = 2
                    continue
                if ca != cb:
                    log.error("MISMATCH %s content checksum differs (%s rows each)", t.fqn, a)
                    worst = 2
                    continue
            log.info("OK       %s (%s rows%s)", t.fqn, f"{a:,}", ", checksum ok" if checksum else "")
        used = set(map(tuple, src.execute(
            "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE c.oid = ANY(%s::oid[])", (table_sequences(src, tables),)).fetchall()))
        for nsp, name in sequences(src, schemas, tables=tables):  # what cutover syncs
            ident = sql.Identifier(nsp, name)
            sv, sc, inc = src.execute(sql.SQL("SELECT s.last_value, s.is_called, p.seqincrement FROM {} s, "
                                              "pg_sequence p WHERE p.seqrelid = %s::regclass").format(ident),
                                      (ident.as_string(src),)).fetchone()
            # Missing on the target (left out of the schema copy) is what cutover warns about too;
            # but a sequence a migrated table's default draws from is needed there.
            if dst.execute("SELECT to_regclass(%s)", (ident.as_string(dst),)).fetchone()[0] is None:
                if (nsp, name) in used:
                    log.error("MISSING  sequence %s.%s on target, used by a migrated table's default", nsp, name)
                    worst = 2
                else:
                    log.warning("MISSING  sequence %s.%s on target (not synced)", nsp, name)
                    worst = max(worst, 1)
                continue
            tv, tc = dst.execute(sql.SQL("SELECT last_value, is_called FROM {}").format(ident)).fetchone()
            # Position as (last_value, is_called): nextval() returns last_value
            # itself while is_called is false, so 5000|f is behind 5000|t.
            behind = (tv, tc) < (sv, sc) if inc > 0 else (tv, not tc) > (sv, not sc)
            if behind:
                log.warning("SEQUENCE %s.%s target=%s%s behind source=%s%s (run cutover to sync)", nsp, name,
                            tv, "" if tc else " (not called)", sv, "" if sc else " (not called)")
                worst = max(worst, 1)
    log.info({0: "ALL CHECKS PASSED", 1: "VERIFIED WITH WARNINGS", 2: "FAILED"}[worst])
    return worst
