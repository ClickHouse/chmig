"""Connection helpers and small SQL utilities."""
from __future__ import annotations

import logging
import os

import psycopg
from psycopg import sql

log = logging.getLogger("chmig")

SCHEMA = "_chmig"  # migrator bookkeeping schema, created on both source and target


def connect(url: str, *, autocommit: bool = True, app: str = "chmig") -> psycopg.Connection:
    conn = psycopg.connect(url, autocommit=autocommit, application_name=app)
    return conn


def qident(*parts: str) -> sql.Composable:
    return sql.Identifier(*parts)


def qcols(cols, prefix: str | None = None) -> sql.Composable:
    if prefix:
        return sql.SQL(", ").join(sql.Identifier(prefix, c) for c in cols)
    return sql.SQL(", ").join(sql.Identifier(c) for c in cols)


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
