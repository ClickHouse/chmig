"""Cutover: freeze writes on the source, drain the queue, sync sequences."""
from __future__ import annotations

import logging
import time

import psycopg
from psycopg import sql

from .apply import Applier
from .capture import pending
from .catalog import Table, sequences
from .db import SCHEMA, writable

log = logging.getLogger("chmig")

PRIVS = ("INSERT", "UPDATE", "DELETE", "TRUNCATE")


# Every direct grant of a write privilege on a table, PUBLIC included (grantee 0).
# A NULL relacl means the owner's default privileges, which acldefault spells out.
DIRECT_GRANTS = """
SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END,
       array_agg(DISTINCT a.privilege_type ORDER BY a.privilege_type)
FROM pg_class c, aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) a
WHERE c.oid = %s AND a.privilege_type = ANY(%s)
GROUP BY 1
"""

# Column-level INSERT/UPDATE grants live in pg_attribute.attacl, not relacl.
COLUMN_GRANTS = """
SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END, a.privilege_type, att.attname
FROM pg_attribute att, aclexplode(att.attacl) a
WHERE att.attrelid = %s AND att.attnum > 0 AND NOT att.attisdropped AND att.attacl IS NOT NULL
  AND a.privilege_type IN ('INSERT', 'UPDATE')
ORDER BY 1, 2, 3
"""

# Roles that could write to any of these tables, however they got the privilege.
WRITERS = """
SELECT r.rolname, r.rolsuper, r.rolcanlogin FROM pg_roles r
WHERE r.rolname NOT LIKE 'pg\\_%%'
  AND EXISTS (SELECT 1 FROM unnest(%s::oid[]) t(oid), unnest(%s::text[]) p(priv)
              WHERE has_table_privilege(r.oid, t.oid, p.priv)
                 OR (p.priv IN ('INSERT', 'UPDATE') AND has_any_column_privilege(r.oid, t.oid, p.priv)))
ORDER BY 1
"""


def writer_roles(src, tables: list[Table]) -> list[tuple[str, bool, bool]]:
    """[(role, superuser, can_login)] for every role that can write to a migrated table."""
    return src.execute(WRITERS, ([t.oid for t in tables], list(PRIVS))).fetchall()


def _grantee(role: str) -> sql.Composable:
    return sql.SQL("PUBLIC") if role == "PUBLIC" else sql.Identifier(role)


def _priv_list(privs: list[str]) -> sql.Composable:
    """A recorded privilege list as GRANT/REVOKE syntax. "UPDATE:col" is a column grant."""
    out = []
    for p in privs:
        priv, _, col = p.partition(":")
        if priv not in PRIVS:
            continue
        out.append(sql.SQL("{} ({})").format(sql.SQL(priv), sql.Identifier(col)) if col else sql.SQL(priv))
    return sql.SQL(", ").join(out)


def freeze_writes(src, tables: list[Table], timeout: float = 120) -> None:
    """Revoke every write privilege granted on the migrated tables, from every
    role (and PUBLIC), recording exactly what was granted so revert restores the
    original ACLs rather than over-granting. No list of app roles is needed:
    Heroku's additional credentials, group roles and PUBLIC grants are all
    found in the tables' ACLs.

    All in one transaction that first takes SHARE locks on every table. SHARE
    conflicts with the ROW EXCLUSIVE lock a writer holds until it ends, so this
    waits for every transaction, of any role, that has already written (other
    roles' transactions are invisible in pg_stat_activity without extra
    privileges). Writers arriving meanwhile queue behind the lock and then fail
    the privilege check. If a login role other than a superuser can still write
    afterwards (a grant made by a role we can't revoke for), the transaction
    rolls back and nothing changes."""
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
                by_role: dict[str, int] = {}
                for t in tables:
                    grants: dict[str, list[str]] = {}
                    for role, held in src.execute(DIRECT_GRANTS, (t.oid, list(PRIVS))).fetchall():
                        grants.setdefault(role, []).extend(held)
                    for role, priv, col in src.execute(COLUMN_GRANTS, (t.oid,)).fetchall():
                        grants.setdefault(role, []).append(f"{priv}:{col}")
                    for role, held in grants.items():
                        src.execute(f"INSERT INTO {SCHEMA}.revoked(nsp, rel, role, privs) VALUES (%s,%s,%s,%s) "
                                    "ON CONFLICT DO NOTHING", (t.schema, t.name, role, held))
                        src.execute(sql.SQL("REVOKE {} ON {} FROM {}").format(
                            _priv_list(held), t.ident, _grantee(role)))
                        by_role[role] = by_role.get(role, 0) + 1
                for role, n in sorted(by_role.items()):
                    log.info("revoked %s on %d tables from role %s", "/".join(PRIVS), n, role)
                me = src.execute("SELECT current_user").fetchone()[0]
                left = [(r, su) for r, su, login in writer_roles(src, tables) if login]
                supers = [r for r, su in left if su]
                if [r for r in supers if r != me]:
                    log.warning("superuser role(s) %s can still write to the source after the freeze; "
                                "make sure no app connects as them", ", ".join(r for r in supers if r != me))
                stuck = [r for r, su in left if not su]
                if stuck:
                    raise RuntimeError(
                        f"role(s) {', '.join(stuck)} could still write after the freeze, through a grant "
                        f"this role ({me}) can't revoke. Nothing was changed. Revoke it as its grantor "
                        "(or connect as the tables' owner), then retry")
            return
        except psycopg.errors.LockNotAvailable:
            raise TimeoutError(f"transactions that wrote before the freeze are still open after {timeout:.0f}s; "
                               "nothing was changed")
        except psycopg.errors.DeadlockDetected:
            if attempt == 3:
                raise
            log.info("deadlock while taking freeze locks; retrying")


def fence_read_only(src, tables: list[Table]) -> int:
    """The generic fence, for sources where per-table REVOKE doesn't fit (from
    pg_triggerfish): new sessions start read-only, and the app roles' existing
    sessions are ended so pooled connections come back read-only. Needs the
    database owner. Returns the number of sessions ended.

    Not a real fence behind a pooler: default_transaction_read_only is only a
    session default, and PgBouncer (in front of most Heroku apps) sets it back
    to off on each new server connection. Stop the app's writes first."""
    log.warning("--fence read-only: a connection pooler such as PgBouncer can override "
                "default_transaction_read_only, so writes through it are NOT blocked. "
                "Stop the app's writes before cutover (see RUNBOOK.md)")
    db = src.execute("SELECT current_database()").fetchone()[0]
    src.execute(sql.SQL("ALTER DATABASE {} SET default_transaction_read_only = on").format(sql.Identifier(db)))
    try:
        return _end_app_sessions(src, db, [r for r, _, login in writer_roles(src, tables) if login])
    except BaseException:
        unfence_read_only(src)
        raise


def _end_app_sessions(src, db: str, roles: list[str]) -> int:
    ended = 0
    for (pid,) in src.execute(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid() "
            "AND usename = ANY(%s) AND coalesce(application_name, '') NOT LIKE 'chmig%%'",
            (roles,)).fetchall():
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
            "AND coalesce(application_name, '') NOT LIKE 'chmig%%' GROUP BY 1", (roles,)).fetchall()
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
                _priv_list(privs), sql.Identifier(nsp, rel), _grantee(role)))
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


def sync_sequences(src, dst, schemas: list[str] | None = None, tables: list[Table] | None = None) -> int:
    """Copy every sequence's position (see catalog.sequences: all of them, not
    only those the migrated tables use, plus, with --schema, the ones those
    tables use in other schemas). A sequence missing on the target is
    reported, not fatal: it was left out of the schema copy on purpose."""
    seqs, missing = sequences(src, schemas, tables=tables), []
    hidden = sequences(src, schemas, readable=False, tables=tables)
    if hidden:
        log.warning("%d sequence(s) can't be read by this role and were not synced: %s", len(hidden),
                    ", ".join(f"{a}.{b}" for a, b in hidden[:20]))
    for nsp, name in seqs:
        last, called = src.execute(sql.SQL("SELECT last_value, is_called FROM {}").format(
            sql.Identifier(nsp, name))).fetchone()
        ident = sql.Identifier(nsp, name).as_string(dst)
        if dst.execute("SELECT to_regclass(%s)", (ident,)).fetchone()[0] is None:
            missing.append(f"{nsp}.{name}")
            continue
        dst.execute("SELECT setval(%s::regclass, %s, %s)", (ident, last, called))
    log.info("synced %d sequences", len(seqs) - len(missing))
    if missing:
        log.warning("%d source sequence(s) don't exist on the target and were not synced: %s",
                    len(missing), ", ".join(missing[:20]))
    return len(seqs) - len(missing)


def cutover(src_url: str, dst_url: str, tables: list[Table], replica_role: bool,
            wait_timeout: float = 120, fence: str = "revoke", schemas: list[str] | None = None,
            finish=None) -> None:
    """finish: callable(dst) run last while the source is still frozen, so a
    failure in it lifts the freeze like any other (cli uses it to switch the
    target's app triggers back on)."""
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
            fence_read_only(src, tables)
        else:
            freeze_writes(src, tables, wait_timeout)  # also waits for pre-freeze writers
        # From here the source refuses writes. Any failure must lift the freeze
        # again: a cutover that stops half way must not leave the app down.
        try:
            if fence == "read-only":
                wait_for_older_transactions(src, frozen_at, wait_timeout, writes_only=True)
                wait_for_writers(src, tables, wait_timeout)
            else:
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
            sync_sequences(src, dst, schemas, tables)
            if finish:
                finish(dst)
        except BaseException as e:
            log.error("cutover failed while source writes were frozen (%s): %s", type(e).__name__,
                      str(e).splitlines()[0] if str(e) else "")
            _lift_freeze(src_url, fence)
            raise
        log.info("write freeze + drain took %.1fs. Point the app at the target now.", time.time() - t0)


def _lift_freeze(src_url: str, fence: str) -> None:
    """Undo the freeze on a fresh connection (the old one may be what failed)."""
    try:
        with psycopg.connect(writable(src_url), autocommit=True, application_name="chmig-cutover") as c:
            if fence == "read-only":
                unfence_read_only(c)
            else:
                unfreeze_writes(c)
        log.error("source writes were restored; the source is still the primary. Fix the cause, "
                  "then run `chmig sync` and retry cutover")
    except Exception as e2:  # noqa: BLE001  (the cutover's own error is the one to raise)
        log.critical("SOURCE WRITES ARE STILL FROZEN and could not be restored (%s). "
                     "Run `chmig revert` now", str(e2).splitlines()[0])
