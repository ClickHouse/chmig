"""Connection helpers and small SQL utilities."""
from __future__ import annotations

import logging
import os

import psycopg
from psycopg import sql

log = logging.getLogger("chmig")

SCHEMA = "_chmig"  # migrator bookkeeping schema, created on both source and target

# Fixed output/input settings for every session that moves rows as text (copy,
# apply) or hashes them (verify), on both sides. A per-database or per-role
# DateStyle, IntervalStyle, extra_float_digits, lc_monetary or lc_numeric on
# either side would otherwise change values in transit (a DMY date read as MDY,
# a float rounded, money in another locale) or make verify's text hash differ.
SESSION = ("SET TimeZone = 'UTC'", "SET DateStyle = 'ISO, YMD'", "SET IntervalStyle = 'postgres'",
           "SET extra_float_digits = 3", "SET bytea_output = 'hex'", "SET lc_monetary = 'C'",
           "SET lc_numeric = 'C'")


def set_session(conn) -> None:
    for q in SESSION:
        conn.execute(q)


def connect(url: str, *, autocommit: bool = True, app: str = "chmig") -> psycopg.Connection:
    conn = psycopg.connect(url, autocommit=autocommit, application_name=app)
    return conn


def qident(*parts: str) -> sql.Composable:
    return sql.Identifier(*parts)


def qcols(cols, prefix: str | None = None) -> sql.Composable:
    if prefix:
        return sql.SQL(", ").join(sql.Identifier(prefix, c) for c in cols)
    return sql.SQL(", ").join(sql.Identifier(c) for c in cols)


def writable(url: str) -> str:
    """The source URL with default_transaction_read_only=off added, so chmig's
    own sessions keep working after a read-only cutover fence (the queue and
    bookkeeping live on the source, and revert must lift the fence)."""
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
    try:
        opts = conninfo_to_dict(url).get("options") or ""
    except psycopg.ProgrammingError:
        return url  # not a valid conninfo: let connect() report it
    if "default_transaction_read_only" in opts:
        return url
    return make_conninfo(url, options=(opts + " -c default_transaction_read_only=off").strip())


def server_version_num(conn) -> int:
    return int(conn.execute("SHOW server_version_num").fetchone()[0])


def scalar(conn, query, params=None):
    row = conn.execute(query, params).fetchone()
    return row[0] if row else None


def env_url(name: str) -> str | None:
    return os.environ.get(name) or None


def stream_copy(src_cur, src_query: sql.Composable, dst_cur, dst_query: sql.Composable) -> int:
    """Pipe a COPY ... TO STDOUT on one connection into COPY ... FROM STDIN on another.

    Returns the number of bytes moved.
    """
    moved = 0
    with src_cur.copy(src_query) as cin, dst_cur.copy(dst_query) as cout:
        for chunk in cin:
            cout.write(chunk)
            moved += len(chunk)
    return moved
