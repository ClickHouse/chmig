"""Cutover: freeze writes on Heroku, drain the queue, sync sequences."""
from __future__ import annotations

import logging
import time

import psycopg
from psycopg import sql

from .apply import Applier
from .capture import pending
from .catalog import Table, schemas_of, sequences
from .db import SCHEMA

log = logging.getLogger("chmig")

PRIVS = ("INSERT", "UPDATE", "DELETE", "TRUNCATE")


def _roles(src, roles: list[str] | None) -> list[str]:
    return roles or [src.execute("SELECT current_user").fetchone()[0]]


def freeze_writes(src, tables: list[Table], roles: list[str] | None) -> None:
    """Revoke write privileges table by table, recording exactly what each role
    held so revert restores the original ACLs rather than over-granting."""
    for role in _roles(src, roles):
        for t in tables:
            held = [p for p in PRIVS if src.execute(
                "SELECT has_table_privilege(%s, %s::oid, %s)", (role, t.oid, p)).fetchone()[0]]
            if not held:
                continue
            with src.transaction():
                src.execute(f"INSERT INTO {SCHEMA}.revoked(nsp, rel, role, privs) VALUES (%s,%s,%s,%s) "
                            "ON CONFLICT DO NOTHING", (t.schema, t.name, role, held))
                src.execute(sql.SQL("REVOKE {} ON {} FROM {}").format(
                    sql.SQL(", ").join(sql.SQL(p) for p in held), t.ident, sql.Identifier(role)))
        log.info("revoked %s on %d tables from role %s", "/".join(PRIVS), len(tables), role)
    # A role can still write through a group role it belongs to, or PUBLIC.
    # Those grants are not ours to revoke, so check and refuse to go on.
    left = [(role, t.fqn) for role in _roles(src, roles) for t in tables
            if any(src.execute("SELECT has_table_privilege(%s, %s::oid, %s)", (role, t.oid, p)).fetchone()[0]
                   for p in PRIVS)]
    if left:
        unfreeze_writes(src)
        sample = ", ".join(f"{r} on {t}" for r, t in left[:5])
        raise RuntimeError(
            f"{len(left)} (role, table) pairs can still write after the freeze ({sample}), through a group "
            "role or PUBLIC grant. Writes were restored. Pass that group role with --role too, or revoke "
            "the grant, then retry")


def unfreeze_writes(src) -> int:
    rows = src.execute(f"SELECT nsp, rel, role, privs FROM {SCHEMA}.revoked").fetchall()
    for nsp, rel, role, privs in rows:
        with src.transaction():
            src.execute(sql.SQL("GRANT {} ON {} TO {}").format(
                sql.SQL(", ").join(sql.SQL(p) for p in privs if p in PRIVS),
                sql.Identifier(nsp, rel), sql.Identifier(role)))
            src.execute(f"DELETE FROM {SCHEMA}.revoked WHERE nsp=%s AND rel=%s AND role=%s", (nsp, rel, role))
    log.info("restored write privileges on %d (table, role) pairs", len(rows))
    return len(rows)


def wait_for_older_transactions(src, since, timeout: float) -> None:
    """A transaction that began before the REVOKE may already have passed its
    privilege check, so wait for those to finish before the final drain."""
    deadline = time.time() + timeout
    while True:
        n = src.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
            "AND pid <> pg_backend_pid() AND xact_start IS NOT NULL "
            "AND xact_start < %s AND backend_type = 'client backend'", (since,)).fetchone()[0]
        if n == 0:
            return
        if time.time() > deadline:
            raise TimeoutError(f"{n} transactions that started before the write freeze are still open")
        log.info("waiting for %d transactions that predate the freeze", n)
        time.sleep(1)


def sync_sequences(src, dst, schemas: list[str]) -> int:
    seqs = sequences(src, schemas)
    for nsp, name in seqs:
        last, called = src.execute(sql.SQL("SELECT last_value, is_called FROM {}").format(
            sql.Identifier(nsp, name))).fetchone()
        dst.execute("SELECT setval(%s::regclass, %s, %s)",
                    (sql.Identifier(nsp, name).as_string(dst), last, called))
    log.info("synced %d sequences", len(seqs))
    return len(seqs)


def cutover(src_url: str, dst_url: str, tables: list[Table], roles: list[str] | None,
            replica_role: bool, wait_timeout: float = 120) -> None:
    with psycopg.connect(src_url, autocommit=True) as src, psycopg.connect(dst_url, autocommit=True) as dst:
        backlog = sum(pending(src, tables).values())
        log.info("backlog before freeze: %s keys", f"{backlog:,}")
        t0 = time.time()
        # The server's clock, not ours: a migrator clock behind the server's
        # would skip transactions that started just before the freeze.
        frozen_at = src.execute("SELECT clock_timestamp()").fetchone()[0]
        freeze_writes(src, tables, roles)
        wait_for_older_transactions(src, frozen_at, wait_timeout)
        ap = Applier(src_url, dst_url, tables, replica_role=replica_role)
        try:
            n = ap.drain(until_empty=True)
        finally:
            ap.close()
        left = pending(src, tables)
        if left:
            raise RuntimeError(f"queue not empty after final drain: {left}")
        log.info("final drain applied %s keys; queue empty", f"{n:,}")
        sync_sequences(src, dst, schemas_of(tables))
        log.info("write freeze + drain took %.1fs. Point the app at the target now.", time.time() - t0)
