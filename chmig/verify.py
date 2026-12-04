"""Source vs target comparison. Read-only on both sides."""
from __future__ import annotations

import logging

import psycopg
from psycopg import sql

from .catalog import Table, schemas_of, sequences
from .db import qcols

log = logging.getLogger("chmig")


def _count(conn, t: Table, timeout_ms: int) -> int | None:
    try:
        with conn.transaction():
            conn.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(timeout_ms)))
            return conn.execute(sql.SQL("SELECT count(*) FROM {}").format(t.from_clause)).fetchone()[0]
    except psycopg.errors.QueryCanceled:
        return None


def _checksum(conn, t: Table, timeout_ms: int) -> str | None:
    q = sql.SQL("SELECT coalesce(md5(string_agg(md5(ROW({cols})::text), '' ORDER BY {keys})), 'empty') FROM {frm}").format(
        cols=qcols(t.cols), keys=qcols(t.key_cols), frm=t.from_clause)
    try:
        with conn.transaction():
            conn.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(sql.Literal(timeout_ms)))
            return conn.execute(q).fetchone()[0]
    except psycopg.errors.QueryCanceled:
        return None


def verify(src_url: str, dst_url: str, tables: list[Table], checksum: bool = False,
           timeout_s: int = 300) -> int:
    """Returns 0 when everything matches, 1 for warnings only, 2 for mismatches."""
    worst = 0
    with psycopg.connect(src_url, autocommit=True) as src, psycopg.connect(dst_url, autocommit=True) as dst:
        for t in tables:
            exists = dst.execute("SELECT to_regclass(%s) IS NOT NULL",
                                 (t.ident.as_string(dst),)).fetchone()[0]
            if not exists:
                log.error("MISSING  %s does not exist on target", t.fqn)
                worst = 2
                continue
            a, b = _count(src, t, timeout_s * 1000), _count(dst, t, timeout_s * 1000)
            if a is None or b is None:
                log.warning("TIMEOUT  %s count did not finish in %ss", t.fqn, timeout_s)
                worst = max(worst, 1)
                continue
            if a != b:
                log.error("MISMATCH %s rows source=%s target=%s", t.fqn, a, b)
                worst = 2
                continue
            if checksum:
                ca, cb = _checksum(src, t, timeout_s * 1000), _checksum(dst, t, timeout_s * 1000)
                if ca is None or cb is None:
                    log.warning("TIMEOUT  %s checksum did not finish", t.fqn)
                    worst = max(worst, 1)
                    continue
                if ca != cb:
                    log.error("MISMATCH %s content checksum differs (%s rows each)", t.fqn, a)
                    worst = 2
                    continue
            log.info("OK       %s (%s rows%s)", t.fqn, f"{a:,}", ", checksum ok" if checksum else "")
        for nsp, name in sequences(src, schemas_of(tables)):
            ident = sql.Identifier(nsp, name)
            sv = src.execute(sql.SQL("SELECT last_value FROM {}").format(ident)).fetchone()[0]
            try:
                tv = dst.execute(sql.SQL("SELECT last_value FROM {}").format(ident)).fetchone()[0]
            except psycopg.errors.UndefinedTable:
                log.error("MISSING  sequence %s.%s on target", nsp, name)
                worst = 2
                continue
            if tv < sv:
                log.warning("SEQUENCE %s.%s target=%s behind source=%s (run cutover to sync)", nsp, name, tv, sv)
                worst = max(worst, 1)
    log.info({0: "ALL CHECKS PASSED", 1: "VERIFIED WITH WARNINGS", 2: "FAILED"}[worst])
    return worst
