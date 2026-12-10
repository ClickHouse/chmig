"""Initial data copy: parallel, resumable ctid-range chunks.

Correctness argument: capture triggers are committed on every table *before*
the copy starts, so every change made after a chunk was read is in a delta
table, and the applier (which only runs once the copy is done) re-reads those
rows by key. A chunk can therefore be read at any moment after capture was
installed, in its own short transaction:

* a row unchanged since capture started is copied correctly;
* a row changed since then is queued and re-applied later, whatever version
  of it the chunk saw.

So no snapshot spans the copy. That keeps the source's vacuum horizon moving
(a long exported snapshot stops autovacuum on the source for hours on a big
database), lets one large table be split across workers, and makes the copy
resumable chunk by chunk. This chunked design follows pg_triggerfish by
Colton Shepard.

A row moved to another chunk by a non-HOT update while the copy runs can be
read twice. Chunks are COPYed straight into the target table; a chunk that
hits a duplicate key is redone through a temp table with
`INSERT ... ON CONFLICT DO NOTHING` in key order (ordered so that two workers
never deadlock on each other's keys). The duplicate's newer version arrives
through the change queue anyway.

`snapshot=True` keeps the older mode: every chunk reads one exported
snapshot, so the copy is a single consistent image. That suits small
databases; on large ones it pins the source's vacuum horizon for the whole
copy.
"""
from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass

import psycopg
from psycopg import errors, sql

from .catalog import Table
from .db import SCHEMA, qcols, server_version_num, set_session, stream_copy
from .keycheck import KeyCorruption


class ConstraintConflict(RuntimeError):
    """Source rows conflict under a target constraint other than the key (an
    exclusion constraint, or a unique index that compares differently there,
    say under another collation). Retrying cannot help, so the copy stops
    instead of looping."""


# The target's unique index on exactly the key columns (as the copy's key).
KEY_INDEX_NAMES = """
SELECT ic.relname FROM pg_index i JOIN pg_class ic ON ic.oid = i.indexrelid
WHERE i.indisunique AND i.indpred IS NULL
  AND (i.indrelid = %(t)s::regclass
       OR i.indrelid IN (SELECT relid FROM pg_partition_tree(%(t)s::regclass)))
  AND (SELECT array_agg(a.attname::text ORDER BY a.attname) FROM unnest(i.indkey) k
       JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k) = %(cols)s
"""


def _is_key_conflict(dst, t: Table, e: Exception) -> bool:
    """True when a UniqueViolation is on the key's own index (dst must be idle)."""
    name = getattr(e.diag, "constraint_name", None)
    if not name or not t.key_cols:
        return True  # can't tell: treat it as the key, the stricter reading
    names = {r for (r,) in dst.execute(KEY_INDEX_NAMES, {"t": t.ident.as_string(dst),
                                                        "cols": sorted(t.key_cols)}).fetchall()}
    return name in names


QUEUE_BATCH = 1000  # keys per lookup in the change queue

log = logging.getLogger("chmig")

DEFAULT_CHUNK_MB = 128
_DEDUP_TABLES: set[str] = set()  # tables that hit a duplicate this run
RETRIES = 5


@dataclass
class Chunk:
    table: Table
    part: str        # schema.name of the heap the chunk reads: the table, or one leaf partition
    part_ident: sql.Composable
    index: int
    count: int
    pages: int       # pages per chunk; 0 = whole relation in one chunk
    part_oid: int = 0
    filenode: int | None = None  # the heap's relfilenode when it was planned

    @property
    def unit(self) -> str:
        return f"{self.part}#{self.index}"

    def where(self) -> sql.Composable:
        if self.pages == 0 or self.count == 1:
            return sql.SQL("")
        lo = sql.SQL("ctid >= {}::tid").format(sql.Literal(f"({self.index * self.pages},0)"))
        if self.index == self.count - 1:  # open-ended: covers growth since planning
            return sql.SQL(" WHERE ") + lo
        hi = sql.SQL("ctid < {}::tid").format(sql.Literal(f"({(self.index + 1) * self.pages},0)"))
        return sql.SQL(" WHERE ") + lo + sql.SQL(" AND ") + hi


class Rewritten(Exception):
    """The heap was rewritten (VACUUM FULL, CLUSTER, a rewriting ALTER, TRUNCATE)
    since its chunks were planned: rows may have moved into chunks already
    copied, and nothing queued them. The whole heap must be copied again."""


def ensure_tables(dst) -> None:
    dst.execute(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.copy_plan (
        part text PRIMARY KEY, tbl text NOT NULL, chunks int NOT NULL, pages int NOT NULL)""")
    dst.execute(f"ALTER TABLE {SCHEMA}.copy_plan ADD COLUMN IF NOT EXISTS filenode bigint")
    dst.execute(f"""CREATE TABLE IF NOT EXISTS {SCHEMA}.copy_chunks (
        unit text PRIMARY KEY, tbl text NOT NULL, rows bigint, bytes bigint, dedup bool NOT NULL DEFAULT false,
        finished_at timestamptz NOT NULL DEFAULT now())""")


def _heaps(src, t: Table) -> list[tuple[str, str, int, int, int]]:
    """The heaps a table's rows live in, as (schema, name, size in pages, oid,
    relfilenode): the table itself, or each leaf partition of a partitioned table."""
    rels = ("SELECT p.relid FROM pg_partition_tree(%(o)s::oid) p JOIN pg_class c ON c.oid = p.relid "
            "WHERE p.isleaf AND c.relkind = 'r'") if t.kind == "p" else "SELECT %(o)s::oid"
    return [tuple(r) for r in src.execute(
        f"SELECT n.nspname, c.relname, (pg_relation_size(c.oid) / current_setting('block_size')::int)::bigint, "
        f"c.oid::bigint, pg_relation_filenode(c.oid)::bigint "
        f"FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid IN ({rels}) ORDER BY 1, 2",
        {"o": t.oid}).fetchall()]


def plan(src, dst, tables: list[Table], chunk_mb: float) -> list[Chunk]:
    """Fix each heap's chunk count the first time it is seen, so a resumed copy
    reuses the same boundaries. Returns every chunk, largest heaps first."""
    tid_range = server_version_num(src) >= 140000  # TID range scans; older servers would seq-scan per chunk
    block = int(src.execute("SELECT current_setting('block_size')").fetchone()[0])
    want_pages = max(1, int(chunk_mb * 1024 * 1024 // block))
    planned = {p: (c, pg, fn) for p, c, pg, fn in
               dst.execute(f"SELECT part, chunks, pages, filenode FROM {SCHEMA}.copy_plan")}
    out: list[tuple[int, Chunk]] = []
    for t in tables:
        for s, n, pages, oid, filenode in _heaps(src, t):
            part = f"{s}.{n}"
            if part not in planned:
                count = max(1, -(-pages // want_pages)) if tid_range else 1
                planned[part] = (count, want_pages if count > 1 else 0, filenode)
                dst.execute(f"INSERT INTO {SCHEMA}.copy_plan (part, tbl, chunks, pages, filenode) "
                            "VALUES (%s, %s, %s, %s, %s)", (part, t.fqn, *planned[part]))
            count, per, fn = planned[part]
            if fn is None:  # planned by an older version: start checking from now
                fn = filenode
                dst.execute(f"UPDATE {SCHEMA}.copy_plan SET filenode = %s WHERE part = %s", (fn, part))
            for i in range(count):
                out.append((pages, Chunk(t, part, sql.Identifier(s, n), i, count, per, oid, fn)))
    out.sort(key=lambda pc: (-pc[0], pc[1].part, pc[1].index))
    return [c for _, c in out]


def copy_chunk(src_url: str, dst_url: str, c: Chunk, snapshot: str | None, replica_role: bool) -> tuple[int, int, bool]:
    t = c.table
    cols = qcols(t.cols)
    read = sql.SQL("COPY (SELECT {} FROM ONLY {}{}) TO STDOUT").format(cols, c.part_ident, c.where())
    with psycopg.connect(src_url, autocommit=True, application_name="chmig-copy") as src, \
         psycopg.connect(dst_url, autocommit=True, application_name="chmig-copy") as dst:
        for conn in (src, dst):
            set_session(conn)  # rows travel as text: see db.SESSION
        dedup = c.table.fqn in _DEDUP_TABLES and not snapshot  # one snapshot: rows cannot move
        attempt = 0
        while True:
            try:
                return _copy_once(src, dst, c, cols, read, snapshot, replica_role, dedup, src_url)
            except (errors.UniqueViolation, errors.ExclusionViolation) as e:
                # An exclusion constraint (a booking range, say) collides the
                # same way when its value moves between rows mid-copy.
                if dedup:
                    raise
                if snapshot:
                    # One snapshot for the whole copy: a row cannot have moved.
                    if dst.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                        dst.execute("ROLLBACK")
                    first = str(e).splitlines()[0]
                    if isinstance(e, errors.ExclusionViolation) or not _is_key_conflict(dst, c.table, e):
                        # Not a key problem, so check-keys would not find it.
                        raise ConstraintConflict(
                            f"{c.part}: source rows conflict under {getattr(e.diag, 'constraint_name', None) or 'a constraint'} "
                            f"on the target, which is not the key ({first}). Usual causes: the databases use "
                            "different collations (see preflight 'collation'), the constraint differs between "
                            "the two sides, or a unique index on the source is corrupt (run `chmig check-keys`)") from e
                    # Two source rows really share a key. Fail rather than drop one.
                    raise KeyCorruption(f"{c.part}: two source rows share a primary key "
                                        f"({first}); run `chmig check-keys`") from e
                # A row moved between chunks while the copy ran; redo this chunk
                # with dedup. Rows of a table that is being updated keep moving,
                # so its remaining chunks go straight to dedup too.
                dedup = True
                _DEDUP_TABLES.add(c.table.fqn)
                log.info("%s chunk %d/%d: duplicate key (row moved during copy), redoing with dedup",
                         c.part, c.index + 1, c.count)
            except (errors.DeadlockDetected, errors.SerializationFailure) as e:
                # Switching to dedup above is not an attempt; only these count.
                attempt += 1
                if attempt >= RETRIES:
                    raise
                log.info("%s chunk %d/%d: %s, retrying", c.part, c.index + 1, c.count, type(e).__name__)
                time.sleep(0.2 * attempt)
            finally:
                for conn in (src, dst):
                    if conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE:
                        conn.execute("ROLLBACK")


def _eq_values(t: Table, alias: str) -> sql.Composable:
    return sql.SQL(" AND ").join(sql.SQL("{a}.{k} = v.{k}::{ty}").format(a=sql.Identifier(alias), k=sql.Identifier(k),
                                                                       ty=sql.SQL(ty)) for k, ty in t.key)


def _check_dedup(src_url: str, dst, c: Chunk, inserted: int) -> None:
    """The dedup insert skips every conflict, on any unique index or exclusion
    constraint. That is right for a row whose value moved while the copy ran:
    the move changed the source row, so its key is in the change queue and
    sync rewrites it. A skipped row whose key is neither on the target nor in
    the queue is lost (another collation on the target, a corrupt source
    index): fail instead. The queue and the source rows are read as they are
    now, on a connection of their own, not in the chunk's snapshot: the value
    may have moved after that snapshot (its old image then collides with the
    new one another chunk copied), and that move's queue entry is only visible
    now. A key whose source row is gone by now is fine too: a sync running
    alongside may have applied that delete and dequeued it, and the target
    must not have the row anyway."""
    t = c.table
    if not t.key_cols:
        return
    staged = dst.execute("SELECT count(*) FROM chmig_chunk").fetchone()[0]
    if inserted >= staged:
        return
    keys = qcols(t.key_cols)
    # Every skipped key (a chunk is bounded, so this is too), checked against
    # the queue in batches: a sample would let one unqueued row slip through.
    absent = dst.execute(sql.SQL(
        "SELECT DISTINCT {ktext} FROM chmig_chunk s WHERE NOT EXISTS (SELECT 1 FROM {tbl} d WHERE {eq})"
    ).format(ktext=sql.SQL(", ").join(sql.SQL("{}::text").format(sql.Identifier("s", k)) for k in t.key_cols),
             tbl=t.ident,
             eq=sql.SQL(" AND ").join(sql.SQL("d.{k} = s.{k}").format(k=sql.Identifier(k)) for k in t.key_cols)
             )).fetchall()
    lost: list[tuple] = []
    if not absent:
        return
    with psycopg.connect(src_url, autocommit=True, application_name="chmig-copy") as queue:
        for i in range(0, len(absent), QUEUE_BATCH):
            batch = absent[i:i + QUEUE_BATCH]
            vals = sql.SQL(", ").join(sql.SQL("({})").format(sql.SQL(", ").join(sql.Literal(v) for v in row))
                                      for row in batch)
            lost += queue.execute(sql.SQL(
                "SELECT {vcols} FROM (VALUES {vals}) v({vnames}) WHERE NOT EXISTS (SELECT 1 FROM {delta} q WHERE {qeq}) "
                "AND EXISTS (SELECT 1 FROM {frm} r WHERE {req})"
            ).format(vcols=sql.SQL(", ").join(sql.Identifier("v", k) for k in t.key_cols), vals=vals,
                     vnames=keys, delta=t.delta_ident, frm=t.from_clause,
                     qeq=_eq_values(t, "q"), req=_eq_values(t, "r"))).fetchall()
    if lost:
        # A sync running alongside may have applied (and dequeued) a key since the
        # look at the target above; such a key is on the target now.
        # Only the first few are re-checked when there are many: all of them failing is the usual case.
        lost = [r for r in lost[:20] if not dst.execute(sql.SQL("SELECT EXISTS (SELECT 1 FROM {} d WHERE {})").format(
            t.ident, sql.SQL(" AND ").join(sql.SQL("d.{} = {}::{}").format(sql.Identifier(k), sql.Literal(v), sql.SQL(ty))
                                           for (k, ty), v in zip(t.key, r)))).fetchone()[0]] + lost[20:]
    if lost:
        shown = ", ".join(str(r if len(r) > 1 else r[0]) for r in lost[:5])
        raise ConstraintConflict(
            f"{c.part} chunk {c.index + 1}/{c.count}: {len(lost)} source row(s) conflict with other rows on a "
            f"unique index or exclusion constraint of the target that is not the key, and no change of theirs "
            f"is queued, so they would be lost (key {shown}). Usual causes: the databases use different "
            "collations (see preflight 'collation') or a unique index on the source is corrupt (run "
            "`chmig check-keys`)")


def _copy_once(src, dst, c: Chunk, cols, read, snapshot, replica_role, dedup,
               src_url: str) -> tuple[int, int, bool]:
    t = c.table
    src.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    if snapshot:
        src.execute(sql.SQL("SET TRANSACTION SNAPSHOT {}").format(sql.Literal(snapshot)))
    # Hold off rewrites (VACUUM FULL, CLUSTER, rewriting ALTERs) while this chunk
    # reads, and detect one that happened since planning: it moves rows into
    # chunks already copied without queueing them. (From pg_triggerfish.)
    src.execute(sql.SQL("LOCK TABLE ONLY {} IN ACCESS SHARE MODE").format(c.part_ident))
    now = src.execute("SELECT pg_relation_filenode(%s::oid)::bigint", (c.part_oid,)).fetchone()[0]
    if c.filenode is not None and now != c.filenode:
        raise Rewritten(c.part)
    dst.execute("BEGIN")
    if replica_role:
        dst.execute("SET LOCAL session_replication_role = replica")
    if not dedup:
        cur = dst.cursor()
        moved = stream_copy(src.cursor(), read, cur, sql.SQL("COPY {} ({}) FROM STDIN").format(t.ident, cols))
        rows = cur.rowcount
    else:
        dst.execute(sql.SQL("CREATE TEMP TABLE chmig_chunk ON COMMIT DROP AS SELECT {} FROM {} WITH NO DATA")
                    .format(cols, t.ident))
        moved = stream_copy(src.cursor(), read, dst.cursor(), sql.SQL("COPY chmig_chunk ({}) FROM STDIN").format(cols))
        order = qcols(t.key_cols) if t.key_cols else sql.SQL("1")
        rows = dst.execute(sql.SQL(
            "INSERT INTO {} ({}) OVERRIDING SYSTEM VALUE SELECT {} FROM chmig_chunk ORDER BY {} ON CONFLICT DO NOTHING")
            .format(t.ident, cols, cols, order)).rowcount
        _check_dedup(src_url, dst, c, rows)
    dst.execute(f"INSERT INTO {SCHEMA}.copy_chunks (unit, tbl, rows, bytes, dedup) VALUES (%s, %s, %s, %s, %s)",
                (c.unit, t.fqn, rows, moved, dedup))
    dst.execute("COMMIT")
    src.execute("COMMIT")
    return rows, moved, dedup


MAX_PASSES = 4


def initial_copy(src_url: str, dst_url: str, tables: list[Table], workers: int, replica_role: bool,
                 chunk_mb: float = DEFAULT_CHUNK_MB, snapshot: bool = False) -> list[str]:
    """Copy every chunk. A heap rewritten mid-copy is cleared and copied again
    in a further pass."""
    for n in range(1, MAX_PASSES + 1):
        failures, rewritten = _copy_pass(src_url, dst_url, tables, workers, replica_role, chunk_mb, snapshot)
        if not rewritten:
            return failures
        log.warning("rewritten during the copy (VACUUM FULL, CLUSTER, ALTER or TRUNCATE): %s; copying again",
                    ", ".join(sorted(rewritten)))
        with psycopg.connect(dst_url, autocommit=True) as dst:
            for part, t in rewritten.items():
                with dst.transaction():
                    if replica_role:
                        dst.execute("SET LOCAL session_replication_role = replica")
                    s_, n_ = part.split(".", 1)
                    dst.execute(sql.SQL("DELETE FROM ONLY {}").format(sql.Identifier(s_, n_)))
                    dst.execute(f"DELETE FROM {SCHEMA}.copy_chunks WHERE left(unit, length(%s) + 1) = %s || '#'",
                                (part, part))
                    dst.execute(f"DELETE FROM {SCHEMA}.copy_plan WHERE part = %s", (part,))
                    dst.execute(f"UPDATE {SCHEMA}.copy_progress SET status = 'copying' WHERE tbl = %s", (t,))
    raise RuntimeError(f"tables kept being rewritten during the copy ({MAX_PASSES} passes); "
                       "stop VACUUM FULL / CLUSTER / schema changes and re-run")


def _copy_pass(src_url, dst_url, tables, workers, replica_role, chunk_mb, snapshot):
    with psycopg.connect(dst_url, autocommit=True) as dst, psycopg.connect(src_url, autocommit=True) as src:
        ensure_tables(dst)
        chunks = plan(src, dst, tables, chunk_mb)
        done = {u for (u,) in dst.execute(f"SELECT unit FROM {SCHEMA}.copy_chunks")}
        started = {tb for (tb,) in dst.execute(f"SELECT DISTINCT tbl FROM {SCHEMA}.copy_chunks")}
        # A table with no finished chunk should be empty on the target. Anything
        # there is from an interrupted older attempt: clear it so it can't linger.
        for t in tables:
            if t.fqn not in started and dst.execute(
                    sql.SQL("SELECT EXISTS (SELECT 1 FROM {})").format(t.ident)).fetchone()[0]:
                log.info("%s: clearing data from an earlier attempt", t.fqn)
                with dst.transaction():
                    if replica_role:
                        dst.execute("SET LOCAL session_replication_role = replica")
                    dst.execute(sql.SQL("DELETE FROM {}").format(t.ident))
        for t in tables:
            dst.execute(f"INSERT INTO {SCHEMA}.copy_progress(tbl, status, started_at) VALUES (%s, 'copying', now()) "
                        "ON CONFLICT (tbl) DO UPDATE SET status = CASE WHEN copy_progress.status = 'done' "
                        "THEN 'done' ELSE 'copying' END, error = NULL", (t.fqn,))
    todo = [c for c in chunks if c.unit not in done]
    if done:
        log.info("resuming copy: %d chunks already done, %d to go", len(done), len(todo))
    failures: set[str] = set()
    rewritten: dict[str, str] = {}
    t0 = time.time()
    total = {"rows": 0, "bytes": 0, "n": 0, "dedup": 0}
    lock = threading.Lock()
    coord = None
    snap = None
    if snapshot and todo:
        coord = psycopg.connect(src_url, autocommit=True, application_name="chmig-snapshot")
        coord.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        snap = coord.execute("SELECT pg_export_snapshot()").fetchone()[0]
        log.info("exported snapshot %s (consistent-snapshot mode)", snap)
    log.info("copying %d chunks of %d tables with %d workers", len(todo), len(tables), workers)
    corrupt = None
    try:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futs = {pool.submit(copy_chunk, src_url, dst_url, c, snap, replica_role): c for c in todo}
            for f in as_completed(futs):
                c = futs[f]
                try:
                    rows, moved, dedup = f.result()
                    with lock:
                        total["rows"] += rows
                        total["bytes"] += moved
                        total["n"] += 1
                        total["dedup"] += dedup
                    log.info("[%d/%d] %s chunk %d/%d: %s rows, %.1f MB", total["n"], len(todo), c.part,
                             c.index + 1, c.count, f"{rows:,}", moved / 1e6)
                except Rewritten:
                    rewritten[c.part] = c.table.fqn
                except (KeyCorruption, ConstraintConflict) as e:
                    corrupt = corrupt or e
                    failures.add(c.table.fqn)
                    log.error("copy of %s chunk %d: %s", c.part, c.index, e)
                except Exception as e:  # keep going; report at the end
                    failures.add(c.table.fqn)
                    log.error("copy of %s chunk %d failed: %s", c.part, c.index, e)
    finally:
        if coord:
            coord.execute("ROLLBACK")
            coord.close()
    with psycopg.connect(dst_url, autocommit=True) as dst:
        for fqn in failures:
            dst.execute(f"UPDATE {SCHEMA}.copy_progress SET status='failed' WHERE tbl=%s", (fqn,))
        # A table is done once every planned chunk of every heap is in.
        dst.execute(f"""
            UPDATE {SCHEMA}.copy_progress p SET status = 'done', finished_at = now(),
                   rows = coalesce(h.rows, 0), bytes = coalesce(h.bytes, 0)
            FROM {SCHEMA}.copy_progress p2
            LEFT JOIN (SELECT tbl, sum(chunks) n FROM {SCHEMA}.copy_plan GROUP BY tbl) need ON need.tbl = p2.tbl
            LEFT JOIN (SELECT tbl, count(*) n, sum(rows)::bigint rows, sum(bytes)::bigint bytes
                       FROM {SCHEMA}.copy_chunks GROUP BY tbl) h ON h.tbl = p2.tbl
            WHERE p.tbl = p2.tbl AND p.status = 'copying' AND coalesce(h.n, 0) >= coalesce(need.n, 0)""")
    secs = time.time() - t0
    log.info("initial copy finished in %.0fs: %s rows, %.1f MB (%.1f MB/s), %d chunks deduplicated",
             secs, f"{total['rows']:,}", total["bytes"] / 1e6, total["bytes"] / 1e6 / max(secs, 1e-9),
             total["dedup"])
    if corrupt:
        raise corrupt  # the failed tables are marked; retrying cannot help
    return sorted(failures), rewritten
