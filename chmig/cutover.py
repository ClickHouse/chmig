"""Cutover: freeze writes on the source, drain the queue, sync sequences."""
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


def freeze_writes(src, tables: list[Table], roles: list[str] | None, timeout: float = 120) -> None:
    """Revoke write privileges, recording exactly what each role held so revert
    restores the original ACLs rather than over-granting.

    All in one transaction that first takes SHARE locks on every table. SHARE
    conflicts with the ROW EXCLUSIVE lock a writer holds until it ends, so this
    waits for every transaction, of any role, that has already written (other
    roles' transactions are invisible in pg_stat_activity without extra
    privileges). Writers arriving meanwhile queue behind the lock and then fail
    the privilege check. If a role can still write afterwards, through a group
    role or PUBLIC, the transaction rolls back and nothing changes."""
    role_list = _roles(src, roles)
    for attempt in range(1, 4):
        try:
            t0 = time.time()
            with src.transaction():
                src.execute(sql.SQL("SET LOCAL lock_timeout = {}").format(sql.Literal(f"{int(timeout * 1000)}ms")))
                if tables:
                    src.execute(sql.SQL("LOCK TABLE {} IN SHARE MODE").format(
                        sql.SQL(", ").join(t.ident for t in tables)))
                if time.time() - t0 > 0.5:
                    log.info("waited %.1fs for transactions that wrote before the freeze", time.time() - t0)
                for role in role_list:
                    for t in tables:
                        held = [p for p in PRIVS if src.execute(
                            "SELECT has_table_privilege(%s, %s::oid, %s)", (role, t.oid, p)).fetchone()[0]]
                        if not held:
                            continue
                        src.execute(f"INSERT INTO {SCHEMA}.revoked(nsp, rel, role, privs) VALUES (%s,%s,%s,%s) "
                                    "ON CONFLICT DO NOTHING", (t.schema, t.name, role, held))
                        src.execute(sql.SQL("REVOKE {} ON {} FROM {}").format(
                            sql.SQL(", ").join(sql.SQL(p) for p in held), t.ident, sql.Identifier(role)))
                    log.info("revoked %s on %d tables from role %s", "/".join(PRIVS), len(tables), role)
                # A role can still write through a group role it belongs to, or
                # PUBLIC. Those grants are not ours to revoke: refuse to go on.
                left = [(role, t.fqn) for role in role_list for t in tables
                        if any(src.execute("SELECT has_table_privilege(%s, %s::oid, %s)",
                                           (role, t.oid, p)).fetchone()[0] for p in PRIVS)]
                if left:
                    sample = ", ".join(f"{r} on {t}" for r, t in left[:5])
                    raise RuntimeError(
                        f"{len(left)} (role, table) pairs could still write after the freeze ({sample}), "
                        "through a group role or PUBLIC grant. Nothing was changed. Pass that group role "
                        "with --role too, or revoke the grant, then retry")
            return
        except psycopg.errors.LockNotAvailable:
            raise TimeoutError(f"transactions that wrote before the freeze are still open after {timeout:.0f}s; "
                               "nothing was changed")
        except psycopg.errors.DeadlockDetected:
            if attempt == 3:
                raise
            log.info("deadlock while taking freeze locks; retrying")


def fence_read_only(src, roles: list[str] | None) -> int:
    """The generic fence, for sources where per-table REVOKE doesn't fit (from
    pg_triggerfish): new sessions start read-only, and the app roles' existing
    sessions are ended so pooled connections come back read-only. Needs the
    database owner. Returns the number of sessions ended."""
    db = src.execute("SELECT current_database()").fetchone()[0]
    src.execute(sql.SQL("ALTER DATABASE {} SET default_transaction_read_only = on").format(sql.Identifier(db)))
    try:
        return _end_app_sessions(src, db, roles)
    except BaseException:
        unfence_read_only(src)
        raise


def _end_app_sessions(src, db: str, roles: list[str] | None) -> int:
    ended = 0
    for (pid,) in src.execute(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() "
            "AND usename = ANY(%s) AND coalesce(application_name, '') NOT LIKE 'chmig%%'",
            (_roles(src, roles),)).fetchall():
        try:
            ended += bool(src.execute("SELECT pg_terminate_backend(%s)", (pid,)).fetchone()[0])
        except psycopg.errors.InsufficientPrivilege:
            pass  # reported below
    # Only sessions of our own role (or roles we're a member of) can be ended
    # without superuser. A survivor keeps its writable session, so stop here.
    for _ in range(10):
        left = src.execute(
            "SELECT usename, count(*) FROM pg_stat_activity WHERE datname = current_database() "
            # No backend_type filter: it reads NULL for other roles' sessions.
            "AND pid <> pg_backend_pid() AND usename = ANY(%s) "
            "AND coalesce(application_name, '') NOT LIKE 'chmig%%' GROUP BY 1", (_roles(src, roles),)).fetchall()
        if not left:
            break
        time.sleep(0.2)
    if left:
        raise RuntimeError(
            "could not end these sessions, so they could still write: "
            + ", ".join(f"{u} ({n})" for u, n in left)
            + ". The fence was lifted. Use the default --fence revoke for roles other than the migrator's, "
              "or grant it pg_signal_backend, then retry")
    log.info("database %s is read-only for new sessions; ended %d app sessions", db, ended)
    return ended


def unfence_read_only(src) -> bool:
    db = src.execute("SELECT current_database()").fetchone()[0]
    set_ = src.execute(
        "SELECT EXISTS (SELECT 1 FROM pg_db_role_setting s JOIN pg_database d ON d.oid = s.setdatabase "
        "WHERE d.datname = current_database() AND s.setrole = 0 "
        "AND 'default_transaction_read_only=on' = ANY(s.setconfig))").fetchone()[0]
    if set_:
        src.execute(sql.SQL("ALTER DATABASE {} RESET default_transaction_read_only").format(sql.Identifier(db)))
        log.info("database %s is writable again for new sessions", db)
    return set_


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


def wait_for_older_transactions(src, since, timeout: float, writes_only: bool = False) -> None:
    """A transaction that began before the freeze may already have passed its
    privilege check, or be read-write, so wait for those to finish before the
    final drain. With writes_only, wait only for those that hold a write xid."""
    deadline = time.time() + timeout
    while True:
        n = src.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
            "AND pid <> pg_backend_pid() AND xact_start IS NOT NULL "
            "AND xact_start < %s AND backend_type = 'client backend'"
            + (" AND backend_xid IS NOT NULL AND coalesce(application_name, '') NOT LIKE 'chmig%%'"
               if writes_only else ""), (since,)).fetchone()[0]
        if n == 0:
            return
        if time.time() > deadline:
            raise TimeoutError(f"{n} transactions that started before the write freeze are still open")
        log.info("waiting for %d transactions that predate the freeze", n)
        time.sleep(1)


def wait_for_writers(src, tables: list[Table], timeout: float) -> None:
    """Wait for every transaction, of any role, that has already written to a
    migrated table. Without extra privileges, pg_stat_activity hides other
    roles' xact_start, so it can't show them. A SHARE lock conflicts with the
    ROW EXCLUSIVE lock each writer holds until it ends, so taking it (and
    releasing it at once) waits for exactly those. New writes are already
    refused by the freeze."""
    if not tables:
        return
    t0 = time.time()
    with src.transaction():
        src.execute(sql.SQL("SET LOCAL lock_timeout = {}").format(sql.Literal(f"{int(timeout * 1000)}ms")))
        try:
            src.execute(sql.SQL("LOCK TABLE {} IN SHARE MODE").format(
                sql.SQL(", ").join(t.ident for t in tables)))
        except psycopg.errors.LockNotAvailable:
            raise TimeoutError(f"transactions that wrote before the freeze are still open after {timeout:.0f}s")
    if time.time() - t0 > 0.5:
        log.info("waited %.1fs for transactions that wrote before the freeze", time.time() - t0)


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
            replica_role: bool, wait_timeout: float = 120, fence: str = "revoke") -> None:
    with psycopg.connect(src_url, autocommit=True) as src, psycopg.connect(dst_url, autocommit=True) as dst:
        # Drain while writes continue, so the frozen window only has to cover the
        # changes made since. (A backlog left by a long verify or a paused sync
        # once made the frozen drain take minutes.)
        ap = Applier(src_url, dst_url, tables, replica_role=replica_role)
        try:
            t_pre = time.time()
            n_pre = ap.drain()
        finally:
            ap.close()
        q = pending(src, tables)
        backlog = sum(k for _, k, _ in q.values())
        log.info("pre-freeze drain applied %s keys in %.1fs; %s%s keys queued at the freeze",
                 f"{n_pre:,}", time.time() - t_pre, "at least " if any(c for *_, c in q.values()) else "",
                 f"{backlog:,}")
        t0 = time.time()
        # The server's clock, not ours: a migrator clock behind the server's
        # would skip transactions that started just before the freeze.
        frozen_at = src.execute("SELECT clock_timestamp()").fetchone()[0]
        if fence == "read-only":
            fence_read_only(src, roles)
            wait_for_older_transactions(src, frozen_at, wait_timeout, writes_only=True)
            wait_for_writers(src, tables, wait_timeout)
        else:
            freeze_writes(src, tables, roles, wait_timeout)  # also waits for pre-freeze writers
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
