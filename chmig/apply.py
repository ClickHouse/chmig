"""Apply queued changes from the source delta tables to the target.

Each round:
  1. Opens a REPEATABLE READ transaction on the source (one snapshot for the
     whole round, so truncates and row changes are seen consistently).
  2. Consumes queued TRUNCATE markers, then for each table DELETEs up to
     ``batch`` queued keys from its delta table (RETURNING them).
  3. On the target, in one transaction with FK checks disabled
     (session_replication_role = replica): deletes those keys, then COPYs the
     current version of those rows from the source. A key whose row no longer
     exists on the source therefore ends up deleted on the target.
  4. Commits the target, then the source. A crash between the two re-applies
     the same keys next round, which is harmless (state-based, idempotent).

Uncommitted source changes are invisible to the DELETE, so they stay queued
until their transaction commits; there is no high-water-mark gap problem.
"""
from __future__ import annotations

import logging
import time

import psycopg
from psycopg import sql

from .catalog import Table
from .db import SCHEMA, qcols, set_session, stream_copy, writable

log = logging.getLogger("chmig")

# Advisory lock key that serializes apply rounds across chmig processes.
APPLY_LOCK = 0x63686D6967  # "chmig"


def _key_eq(t: Table, a: str, b: str) -> sql.Composable:
    return sql.SQL(" AND ").join(
        sql.SQL("{} = {}").format(sql.Identifier(a, c), sql.Identifier(b, c)) for c in t.key_cols)


def _key_defs(t: Table) -> sql.Composable:
    return sql.SQL(", ").join(sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(ty)) for c, ty in t.key)


class Applier:
    def __init__(self, src_url: str, dst_url: str, tables: list[Table], *, batch: int = 20000,
                 replica_role: bool = True):
        self._src_url, self._dst_url = src_url, dst_url
        self.src = self.dst = None
        self._reconnect()
        self.tables = tables
        self.by_oid = {t.oid: t for t in tables}
        self.batch = batch
        self.base_batch = batch
        self.replica_role = replica_role
        self.applied_total = 0
        self.saturated = False
        self.blocked = False  # last round hit a lock timeout
        self.rounds_idle = 0

    def close(self):
        self.src.close()
        self.dst.close()

    def _truncate_target(self, t: Table) -> None:
        self.dst.execute("SAVEPOINT trunc")
        try:
            self.dst.execute(sql.SQL("TRUNCATE {}").format(t.ident))
            self.dst.execute("RELEASE SAVEPOINT trunc")
        except psycopg.errors.FeatureNotSupported:
            # Referenced by a foreign key: fall back to DELETE.
            self.dst.execute("ROLLBACK TO SAVEPOINT trunc")
            self.dst.execute(sql.SQL("DELETE FROM {}").format(t.ident))

    def _pending(self) -> set[int]:
        """One round trip: which tables have queued keys (0 = a TRUNCATE is queued).

        Runs before the round's transaction. A key it sees is committed, so the
        round's snapshot sees it too. Idle rounds and tables with nothing queued
        then cost no further round trips, which matters when the migrator sits
        far from the source or the target.
        """
        probes = [sql.SQL("SELECT 0::bigint WHERE EXISTS (SELECT 1 FROM {}.truncates)").format(
            sql.Identifier(SCHEMA))]
        probes += [sql.SQL("SELECT {}::bigint WHERE EXISTS (SELECT 1 FROM {})").format(
            sql.Literal(t.oid), t.delta_ident) for t in self.tables]
        found: set[int] = set()
        for i in range(0, len(probes), 500):
            q = sql.SQL(" UNION ALL ").join(probes[i:i + 500])
            found.update(r[0] for r in self.src.execute(q).fetchall())
        return found

    def _apply_table(self, t: Table, limit: int) -> int:
        batch = sql.Identifier(f"chmig_b_{t.oid}")
        n = self._take(t, batch, sql.SQL(
            "CREATE TEMP TABLE {b} ON COMMIT DROP AS "
            "WITH q AS (DELETE FROM {delta} WHERE ctid = ANY(ARRAY(SELECT ctid FROM {delta} LIMIT {n})) "
            "RETURNING {k}) SELECT DISTINCT {k} FROM q"
        ).format(b=batch, delta=t.delta_ident, k=qcols(t.key_cols), n=sql.Literal(limit)))
        # Saturated = more is queued for this table. Not n >= limit: n counts
        # DISTINCT keys, and a batch of `limit` queued rows dedupes below `limit`
        # (hot rows always do), which made drain() stop with most of the queue left.
        if n > 0 and self.src.execute(sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(t.delta_ident)).fetchone()[0]:
            self.saturated = True
        if n > 0:
            self._fill(t, batch)
        return max(n, 0)

    def _apply_table_all(self, t: Table) -> int:
        """Every queued key, for the exact-verify round, in batch-sized slices.

        One unbounded batch of millions of keys gets a merge join that walks the
        whole key index (35 min on 250M rows), so keys are taken and looked up a
        slice at a time. All slices are deleted on the target before any row is
        inserted, as one batch would be, so a unique value that moved between two
        queued rows cannot collide. A key queued twice lands in one slice only.
        """
        s = self.src
        seen = sql.Identifier(f"chmig_a_{t.oid}")
        s.execute(sql.SQL("CREATE TEMP TABLE {} ({}, PRIMARY KEY ({})) ON COMMIT DROP").format(
            seen, _key_defs(t), qcols(t.key_cols)))
        slices, total = [], 0
        while True:
            batch = sql.Identifier(f"chmig_b_{t.oid}_{len(slices)}")
            total += max(self._take(t, batch, sql.SQL(
                "CREATE TEMP TABLE {b} ON COMMIT DROP AS "
                "WITH q AS (DELETE FROM {delta} WHERE ctid = ANY(ARRAY(SELECT ctid FROM {delta} LIMIT {n})) "
                "RETURNING {k}), "
                "fresh AS (INSERT INTO {seen} SELECT DISTINCT {k} FROM q WHERE {nn} ON CONFLICT DO NOTHING RETURNING {k}) "
                "SELECT {k} FROM fresh"
            ).format(b=batch, delta=t.delta_ident, k=qcols(t.key_cols), n=sql.Literal(self.batch), seen=seen,
                # A NULL can't be a key of any row (stray queue entry); the PK of {seen} rejects it.
                nn=sql.SQL(" AND ").join(sql.SQL("{} IS NOT NULL").format(sql.Identifier(c)) for c in t.key_cols))), 0)
            slices.append(batch)
            # Our own DELETEs are visible to us: stop once this snapshot's queue is empty.
            if not s.execute(sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(t.delta_ident)).fetchone()[0]:
                break
        for batch in slices:
            self._fill(t, batch)
        return total

    def _take(self, t: Table, batch, create: sql.Composable) -> int:
        """Run `create` (makes source temp table `batch` of keys), copy those keys to
        the target and delete them there. Returns the number of keys."""
        s, d = self.src, self.dst
        # Temp tables are dropped at commit, and the CREATE ... AS row count
        # avoids a separate count(*): fewer round trips.
        n = s.execute(create).rowcount
        d.execute(sql.SQL("CREATE TEMP TABLE {} ({}) ON COMMIT DROP").format(batch, _key_defs(t)))
        if n > 0:
            stream_copy(s.cursor(), sql.SQL("COPY {} TO STDOUT").format(batch),
                        d.cursor(), sql.SQL("COPY {} FROM STDIN").format(batch))
            d.execute(sql.SQL("DELETE FROM {} t USING {} b WHERE {}").format(t.ident, batch, _key_eq(t, "t", "b")))
        return n

    def _fill(self, t: Table, batch) -> None:
        """Copy the current source rows for the keys in `batch` to the target."""
        # A source key held by two heap rows reaches the target as one row: the
        # planner knows the key is unique and stops at the first match. Apply
        # cannot see that corruption; check-keys (before setup) and verify can.
        stream_copy(
            self.src.cursor(),
            sql.SQL("COPY (SELECT {cols} FROM {frm} t JOIN {b} b ON {eq}) TO STDOUT").format(
                cols=qcols(t.cols, "t"), frm=t.from_clause, b=batch, eq=_key_eq(t, "t", "b")),
            self.dst.cursor(), sql.SQL("COPY {} ({}) FROM STDIN").format(t.ident, qcols(t.cols)))

    def round(self, check=None, all_keys: bool = False) -> int:
        """Apply one round across all tables. Returns keys applied.

        Rounds are serialized across processes with a session advisory lock on
        the source, so a one-off `chmig cutover` (e.g. `heroku run`) can drain
        safely while the long-running worker keeps syncing. The lock is taken
        outside the round's REPEATABLE READ transaction so the snapshot is
        fresh once we hold it.
        """
        self.src.execute("SELECT pg_advisory_lock(%s)", (APPLY_LOCK,))
        try:
            return self._round(check, all_keys)
        finally:
            try:
                self.src.execute("SELECT pg_advisory_unlock(%s)", (APPLY_LOCK,))
            except psycopg.Error:
                pass  # connection gone; the server released the lock with it

    def _round(self, check=None, all_keys: bool = False) -> int:
        """check: if given, a callable(src, dst) run after the target commits but
        while the source transaction (its snapshot and locks) is still open.
        Such a round applies every queued key, with no batch limit, and locks
        every table, so the source as of the snapshot and the target right then
        must hold exactly the same rows. This is what exact verify uses.

        all_keys: apply every queued key of the tables that have any, in one
        round (no per-table batch limit), without the check. A unique or
        exclusion value that moved between two rows whose changes fell into
        different batches can't collide then: the round's snapshot is one
        consistent source state. This is how conflicts are resolved.
        """
        s, d = self.src, self.dst
        self.saturated = False
        self.blocked = False
        pending = {t.oid for t in self.tables} | {0} if check else self._pending()
        if not pending:
            self.rounds_idle += 1
            return 0
        # TRUNCATE is not MVCC-safe: one that commits after this round's
        # snapshot would make its table look empty to the round, which would
        # then delete the queued keys on the target. ACCESS SHARE locks taken
        # before the snapshot exists (LOCK does not take one) mean any TRUNCATE
        # of these tables either committed first, with its marker visible, or
        # waits for the round to finish. pg_dump does the same; the fix comes
        # from pg_triggerfish.
        locked = [t.ident for t in self.tables if t.oid in pending]
        s.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        try:
            if locked:
                s.execute("SET LOCAL lock_timeout = '2s'")
                s.execute(sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE").format(sql.SQL(", ").join(locked)))
                s.execute("SET LOCAL lock_timeout = 0")
        except BaseException as e:
            try:
                s.execute("ROLLBACK")
            except psycopg.Error:
                pass  # keep the original exception, not a secondary one
            if isinstance(e, psycopg.errors.LockNotAvailable):
                # Not an empty queue: drain() must keep going, not stop here.
                log.info("a table is locked (TRUNCATE or DDL running); retrying")
                self.blocked = True
                return 0
            raise
        d.execute("BEGIN")
        try:
            if self.replica_role:
                d.execute("SET LOCAL session_replication_role = replica")
            # Key lookups: a merge join would walk the whole key index; nested loop or hash join only.
            for c in (s, d):  # source lookups and the target's DELETE ... USING alike
                c.execute("SET LOCAL enable_mergejoin = off")
            applied = 0
            # Always consume TRUNCATE markers inside the snapshot, not only when
            # the probe saw one: a TRUNCATE that committed between the probe and
            # the snapshot must be applied before this round's keys, or the next
            # round would truncate rows whose keys this round already used.
            if pending:
                truncated = s.execute(f"DELETE FROM {SCHEMA}.truncates RETURNING relid::bigint").fetchall()
                for oid in dict.fromkeys(r[0] for r in truncated):
                    t = self.by_oid.get(oid)
                    if t:
                        log.info("applying TRUNCATE of %s", t.fqn)
                        self._truncate_target(t)
                        applied += 1
            for t in self.tables:
                if t.oid in pending:
                    applied += (self._apply_table_all(t) if check or all_keys
                                else self._apply_table(t, self.batch))
            d.execute("COMMIT")
            if check:
                check(s, d)
            s.execute("COMMIT")
        except BaseException:
            for c in (d, s):
                try:
                    c.execute("ROLLBACK")
                except psycopg.Error:
                    pass
            raise
        self.applied_total += applied
        return applied

    def round_resolving_conflicts(self) -> int:
        """round(), but a unique or exclusion conflict is retried once as an
        all-keys round. Such a conflict means a value moved between two rows
        whose changes fell into different batches (or rounds); applying every
        queued key of those tables together lands both. A conflict that
        survives that is real (for example duplicate keys on the source) and is
        raised. Used by sync, verify and cutover alike: drain() used to have no
        conflict handling, so a cross-batch move failed cutover after the freeze."""
        try:
            return self.round()
        except (psycopg.errors.UniqueViolation, psycopg.errors.ExclusionViolation) as e:
            log.warning("%s while applying (%s); retrying with every queued key in one round",
                        type(e).__name__, str(e).splitlines()[0])
        return self.round(all_keys=True)

    def drain(self, until_empty: bool = False) -> int:
        """Apply until caught up.

        Default: stop once a round no longer hits the per-table batch limit,
        i.e. the backlog that existed has been applied (terminates under live
        traffic). until_empty=True (used at cutover, when writes are frozen)
        keeps going until two consecutive rounds find nothing at all.
        """
        total, idle = 0, 0
        while True:
            n = self.round_resolving_conflicts()
            total += n
            if self.blocked:
                idle = 0  # a blocked round saw nothing: it must not count toward the empty streak
                time.sleep(0.5)
                continue
            if until_empty:
                idle = idle + 1 if n == 0 else 0
                if idle >= 2:
                    return total
            elif not self.saturated:
                return total

    def run_forever(self, interval: float = 1.0, stop=None, report_every: float = 30.0) -> None:
        last_report, since = time.time(), 0
        backoff = interval
        while not (stop and stop()):
            try:
                n = self.round_resolving_conflicts()
                backoff = interval
            except psycopg.errors.SerializationFailure:
                # Another applier consumed the same keys concurrently. Safe to
                # retry: applying is state-based and idempotent.
                n = 0
            except psycopg.OperationalError as e:
                log.warning("connection problem (%s); reconnecting in %.0fs", e, backoff)
                time.sleep(backoff)
                backoff = min(backoff * 2, 60)
                try:
                    self._reconnect()
                except psycopg.OperationalError as e2:  # still down (a restart or failover): keep backing off
                    log.warning("reconnect failed (%s)", str(e2).splitlines()[0])
                continue
            since += n
            if time.time() - last_report >= report_every:
                log.info("applied %s changes in the last %.0fs", f"{since:,}", time.time() - last_report)
                last_report, since = time.time(), 0
            if n == 0:
                time.sleep(interval)

    def _reconnect(self):
        for c in (self.src, self.dst):
            try:
                if c is not None:
                    c.close()
            except Exception:
                pass
        # Writable even after a read-only cutover fence: the applier consumes the queue on the source.
        self.src = psycopg.connect(writable(self._src_url), autocommit=True, application_name="chmig-apply")
        self.dst = psycopg.connect(self._dst_url, autocommit=True, application_name="chmig-apply")
        for c in (self.src, self.dst):
            set_session(c)  # rows travel as text: see db.SESSION
