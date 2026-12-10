"""chmig: migrate a Postgres database without WAL access (e.g. Heroku Postgres) with minimal downtime."""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading

import psycopg

from . import capture, cutover as cut, logical, schema, target
from .apply import Applier
from .catalog import discover
from .copy import ConstraintConflict, initial_copy
from .db import SCHEMA, server_version_num, writable
from .preflight import preflight
from .keycheck import EXIT_KEY_CORRUPTION, KeyCorruption, check_keys
from .verify import verify

log = logging.getLogger("chmig")

# Set by SIGTERM (Heroku sends it before every dyno restart) or by tests.
STOP = threading.Event()


def _tables(args, src):
    """After setup, the scope is pinned to what capture was installed on."""
    have = src.execute("SELECT to_regclass(%s) IS NOT NULL", (f"{SCHEMA}.tables",)).fetchone()[0]
    found = discover(src, args.schema, args.exclude_table)
    if not have:
        return found
    pinned = {r[0] for r in src.execute(f"SELECT relid::bigint FROM {SCHEMA}.tables").fetchall()}
    extra = [t.fqn for t in found if t.oid not in pinned]
    if extra:
        log.warning("tables created after setup are NOT being replicated: %s", ", ".join(extra))
    return [t for t in found if t.oid in pinned]


def cmd_preflight(args):
    return 2 if preflight(args.source, args.target, args.schema, args.exclude_table, _accept(args)).failed else 0


def _accept(args) -> set[str]:
    return {c.strip() for v in (args.accept or []) for c in v.split(",") if c.strip()}


def _unbuilt_indexes(dst) -> list[tuple[str, str, str | None]]:
    try:
        return dst.execute(f"SELECT nsp || '.' || name, status, error FROM {SCHEMA}.deferred_indexes "
                           "WHERE status <> 'built' ORDER BY 1").fetchall()
    except (psycopg.errors.UndefinedTable, psycopg.errors.InvalidSchemaName):
        return []  # setup never ran here, or cleanup already dropped the schema


def cmd_setup(args):
    """Idempotent: safe to re-run after an interruption (e.g. a dyno restart)."""
    if not args.force and preflight(args.source, args.target, args.schema, args.exclude_table,
                                    _accept(args)).failed:
        log.error("preflight failed; fix the FAIL items (or --accept the ones it allows), or pass --force")
        return 2
    with psycopg.connect(args.source, autocommit=True) as src, psycopg.connect(args.target, autocommit=True) as dst:
        phase = target.get_state(dst, "phase")
        started = phase not in (None, "ready_to_copy")
        # Once the copy has started, a re-run must not widen the scope (a new
        # table would get capture but never be copied) or rewind the phase.
        tables = _tables(args, src) if started else discover(src, args.schema, args.exclude_table)
        skip_schema = args.skip_schema or bool(target.get_state(dst, "schema_copied"))
        if skip_schema:
            log.info("schema already on target; skipping schema copy")
        else:
            # --single-transaction: either the whole schema lands or none of it.
            schema.copy_schema(args.source, args.target, server_version_num(dst), args.schema,
                               save_to=args.save_schema)
        target.ensure(dst)
        target.set_state(dst, "schema_copied", True)
        if not args.no_defer_indexes and not args.skip_schema and not target.get_state(dst, "indexes_deferred"):
            target.defer_indexes(dst, tables)
            target.set_state(dst, "indexes_deferred", True)
        if phase != "switched":  # after cutover the app's triggers are live on the target; leave them
            target.disable_triggers(dst, tables)
        target.set_state(dst, "replica_role", target.can_disable_fk_triggers(dst))
    if not started and not args.skip_key_check:
        if check_keys(args.source, tables, use_amcheck=not args.no_amcheck):
            log.error("setup stopped: primary keys on the source are corrupt (see above). Nothing was "
                      "installed on the source. Fix them, or pass --skip-key-check to migrate anyway "
                      "(verify will then report the affected tables as mismatched)")
            return EXIT_KEY_CORRUPTION
    capture.install(args.source, tables, lock_timeout=args.lock_timeout)
    if started:
        log.info("setup re-run: capture re-checked on %d tables; phase stays %s", len(tables), phase)
        return 0
    with psycopg.connect(args.target, autocommit=True) as dst:
        target.set_state(dst, "phase", "ready_to_copy")
    log.info("setup complete: capture is live on %d tables. Next: chmig copy", len(tables))
    return 0


def cmd_copy(args):
    with psycopg.connect(args.source, autocommit=True) as src, psycopg.connect(args.target, autocommit=True) as dst:
        tables = _tables(args, src)
        replica_role = bool(target.get_state(dst, "replica_role", True))
        target.set_state(dst, "phase", "copying")
    failed = initial_copy(args.source, args.target, tables, args.workers, replica_role,
                          chunk_mb=getattr(args, "chunk_mb", 128),
                          snapshot=getattr(args, "consistent_snapshot", False))
    if failed:
        log.error("%d tables failed to copy: %s. Re-run `chmig copy` to retry just those.", len(failed),
                  ", ".join(failed))
        return 2
    with psycopg.connect(args.target, autocommit=True) as dst:
        target.set_state(dst, "phase", "rebuilding_indexes")
    bad = target.rebuild_indexes(args.target, args.index_workers, args.maintenance_work_mem)
    if bad:
        log.error("%d indexes failed to rebuild; fix and re-run `chmig rebuild-indexes`", len(bad))
    with psycopg.connect(args.target, autocommit=True) as dst:
        target.set_state(dst, "phase", "replicating")
    log.info("initial copy done. Start applying changes with: chmig sync")
    return 1 if bad else 0


def cmd_rebuild_indexes(args):
    return 1 if target.rebuild_indexes(args.target, args.index_workers, args.maintenance_work_mem) else 0


def cmd_sync(args):
    with psycopg.connect(args.source, autocommit=True) as src, psycopg.connect(args.target, autocommit=True) as dst:
        tables = _tables(args, src)
        replica_role = bool(target.get_state(dst, "replica_role", True))
        phase = target.get_state(dst, "phase")
    if phase in ("ready_to_copy", "copying"):
        log.error("initial copy has not finished (phase=%s); run `chmig copy` first", phase)
        return 2
    ap = Applier(args.source, args.target, tables, batch=args.batch, replica_role=replica_role)
    try:
        if args.once:
            n = ap.drain()
            log.info("applied %s keys; caught up", f"{n:,}")
        else:
            log.info("applying changes continuously (Ctrl-C to stop; the queue keeps filling safely)")
            try:
                ap.run_forever(interval=args.interval, stop=STOP.is_set)
            except KeyboardInterrupt:
                STOP.set()  # also stops `chmig run`, which would otherwise restart sync
    finally:
        ap.close()
    return 0


def _phase(args):
    with psycopg.connect(args.target, autocommit=True) as dst:
        return target.get_state(dst, "phase")


def _park(why: str, fix: str = "fix the keys on the source (see above)", rc: int = EXIT_KEY_CORRUPTION) -> int:
    """Stop working but keep the process alive: a restart loop would rescan the source every minute."""
    log.error("%s. The worker is parked and will not retry; %s, then restart it.", why, fix)
    STOP.wait()
    return rc


def cmd_run(args):
    """Long-running worker (Heroku `worker` dyno, systemd, docker run -d).

    Picks up from whatever phase the target's bookkeeping says, so a restart
    at any point continues the migration: unfinished copy chunks are redone,
    finished ones are kept, and syncing resumes from the queue on the source.
    """
    auto_setup = args.auto_setup or os.environ.get("CHMIG_AUTO_SETUP", "").lower() in ("1", "true", "yes")
    waited = False
    while not STOP.is_set():
        phase = _phase(args)
        if phase is None:
            if not auto_setup:
                if not waited:
                    log.info("not set up yet: run `chmig preflight` then `chmig setup` "
                             "(on Heroku: `heroku run --type worker chmig setup`), or set CHMIG_AUTO_SETUP=true")
                    waited = True
                STOP.wait(15)
                continue
            rc = cmd_setup(args)
            if rc == EXIT_KEY_CORRUPTION:
                return _park("setup found corrupt primary keys on the source")
            if rc != 0:
                log.error("setup failed; retrying in 60s (fix the reported problem meanwhile)")
                STOP.wait(60)
        elif phase in ("ready_to_copy", "copying"):
            try:
                rc = cmd_copy(args)
            except KeyCorruption as e:
                log.error("%s", e)
                return _park("the copy found two source rows with one primary key")
            except ConstraintConflict as e:
                log.error("%s", e)
                return _park("the copy found source rows that conflict under a target constraint other than the key",
                             "fix the cause named above (collation, constraint or source index)", 1)
            if rc == 2:
                log.error("copy incomplete; retrying failed tables in 60s")
                STOP.wait(60)
        elif phase == "rebuilding_indexes":
            if cmd_rebuild_indexes(args) != 0:
                log.error("some indexes failed to rebuild; continuing to sync. "
                          "Fix them and run `chmig rebuild-indexes`.")
            with psycopg.connect(args.target, autocommit=True) as dst:
                target.set_state(dst, "phase", "replicating")
        elif phase in ("replicating", "switched"):
            # Keep syncing after cutover too: it is a no-op once the source is
            # frozen, and it keeps the target current if the cutover is reverted.
            args.once = False
            try:
                cmd_sync(args)
            except KeyCorruption as e:
                log.error("%s", e)
                return _park("applying changes found two source rows with one primary key")
        else:
            log.info("phase %s: nothing for the worker to do", phase)
            STOP.wait(60)
    log.info("worker stopping")
    return 0


def cmd_status(args):
    with psycopg.connect(args.source, autocommit=True) as src, psycopg.connect(args.target, autocommit=True) as dst:
        tables = _tables(args, src)
        out = {"phase": target.get_state(dst, "phase", "not set up")}
        try:
            out["copy"] = {s: n for s, n in dst.execute(
                f"SELECT status, count(*) FROM {SCHEMA}.copy_progress GROUP BY 1").fetchall()}
            out["copy"]["tables_in_scope"] = len(tables)
            out["deferred_indexes"] = {s: n for s, n in dst.execute(
                f"SELECT status, count(*) FROM {SCHEMA}.deferred_indexes GROUP BY 1").fetchall()}
        except psycopg.errors.UndefinedTable:
            pass
        try:
            q = capture.pending(src, tables)
            # Rows = changes queued; keys = distinct rows to apply (the real work). Each
            # table reads at most 1M queued rows; past that both counts are lower bounds.
            out["queued_rows_total"] = sum(n for n, _, _ in q.values())
            out["queued_keys_total"] = sum(k for _, k, _ in q.values())
            out["queued_counts_are_lower_bounds"] = any(c for _, _, c in q.values())
            out["queued_top"] = {t: {"rows": n, "keys": k, **({"at_least": True} if c else {})}
                                 for t, (n, k, c) in sorted(q.items(), key=lambda kv: -kv[1][0])[:10]}
            out["queue_size_mb"] = round(src.execute(
                "SELECT coalesce(sum(pg_total_relation_size(c.oid)),0)::bigint FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = %s", (SCHEMA,)).fetchone()[0] / 1e6, 1)
        except psycopg.errors.UndefinedTable:
            pass
    print(json.dumps(out, indent=2, default=str))
    return 0


def cmd_cutover(args):
    with psycopg.connect(args.source, autocommit=True) as src, psycopg.connect(args.target, autocommit=True) as dst:
        tables = _tables(args, src)
        replica_role = bool(target.get_state(dst, "replica_role", True))
        unbuilt = _unbuilt_indexes(dst)
        if unbuilt and not args.allow_missing_indexes:
            for name, status, err in unbuilt:
                log.error("index %s is not built on the target (%s%s)", name, status, f": {err}" if err else "")
            log.error("cutover refused: %d deferred index(es) are missing on the target, so the app would run "
                      "without them. Run `chmig rebuild-indexes` (or pass --allow-missing-indexes)", len(unbuilt))
            return 2
    if args.role:
        log.warning("--role is no longer needed and is ignored: cutover freezes every role that can write")
    def finish(dst):
        # Inside the frozen window: if a trigger won't come back, the freeze is
        # lifted and the ones already enabled are turned off again (sync resumes).
        try:
            target.enable_triggers(dst)
            target.set_state(dst, "phase", "switched")
        except BaseException:
            target.disable_triggers(dst, tables)
            raise

    cut.cutover(args.source, args.target, tables, replica_role, args.wait_timeout, fence=args.fence,
                schemas=args.schema, finish=finish)
    if not args.no_verify:
        # Static: the queue is empty and the source frozen, so comparing the tables
        # as they are is exact. A live verify would run an apply round, and with the
        # app's triggers back on, ALWAYS/REPLICA ones (statement triggers too) would fire.
        # Always hash content (as the exact live verify did): a doubled value keeps the row count.
        return verify(args.source, args.target, tables, checksum=True, replica_role=replica_role,
                      schemas=args.schema, live=False)
    return 0


def cmd_revert(args):
    with psycopg.connect(args.source, autocommit=True) as src, psycopg.connect(args.target, autocommit=True) as dst:
        # Before writes come back: sync may still be running, and the first
        # change it applies must not fire the app's triggers on the target again.
        target.disable_triggers(dst, _tables(args, src))
        if src.execute("SELECT to_regclass(%s)", (f"{SCHEMA}.revoked",)).fetchone()[0]:
            cut.unfreeze_writes(src)
        cut.unfence_read_only(src)
        target.set_state(dst, "phase", "replicating")
    log.info("writes restored on the source. Restart `chmig sync` to keep the target current.")
    return 0


def cmd_check_keys(args):
    with psycopg.connect(args.source, autocommit=True) as src:
        tables = discover(src, args.schema, args.exclude_table)
    return EXIT_KEY_CORRUPTION if check_keys(args.source, tables, use_amcheck=not args.no_amcheck) else 0


def cmd_verify(args):
    with psycopg.connect(args.source, autocommit=True) as src, psycopg.connect(args.target, autocommit=True) as dst:
        tables = _tables(args, src)
        replica_role = bool(target.get_state(dst, "replica_role", True))
    return verify(args.source, args.target, tables, checksum=args.checksum, timeout_s=args.timeout, schemas=args.schema,
                  live=False if args.static else None, replica_role=replica_role)


def cmd_cleanup(args):
    with psycopg.connect(args.source, autocommit=True) as src:
        left = src.execute(f"SELECT count(*) FROM {SCHEMA}.revoked").fetchone()[0] \
            if src.execute("SELECT to_regclass(%s)", (f"{SCHEMA}.revoked",)).fetchone()[0] else 0
        if left and not args.keep_frozen:
            log.info("source writes are still frozen; cleanup keeps them frozen (use `chmig revert` first to undo)")
        capture.remove(src)
    if args.target_too:
        with psycopg.connect(args.target, autocommit=True) as dst:
            for name, status, err in _unbuilt_indexes(dst):
                log.warning("index %s was never built on the target (%s); its definition is lost with %s: "
                            "%s", name, status, SCHEMA, dst.execute(
                                f"SELECT def FROM {SCHEMA}.deferred_indexes WHERE nsp || '.' || name = %s",
                                (name,)).fetchone()[0])
            target.enable_triggers(dst)  # a migration abandoned before cutover leaves them as they were
            dst.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
            log.info("dropped %s bookkeeping schema from target", SCHEMA)
    return 0


def cmd_logical(args):
    with psycopg.connect(args.target, autocommit=True) as dst:
        if args.action == "setup":
            schema.copy_schema(args.source, args.target, server_version_num(dst), args.schema)
            logical.subscribe(args.source, args.target, args.publication)
        elif args.action == "status":
            print(json.dumps(logical.status(dst), indent=2))
        elif args.action == "cutover":
            with psycopg.connect(args.app_source or args.source, autocommit=True) as app_src:
                tables = discover(app_src, args.schema, args.exclude_table)
                cut.freeze_writes(app_src, tables)
                with psycopg.connect(args.source, autocommit=True) as pub:
                    logical.wait_caught_up(pub, dst)
                cut.sync_sequences(app_src, dst, args.schema, tables)
        elif args.action == "drop":
            logical.drop(dst)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="chmig", description=__doc__)
    p.add_argument("--source", default=os.environ.get("SOURCE_URL") or os.environ.get("HEROKU_URL"),
                   help="source Postgres URL, the primary (env SOURCE_URL; HEROKU_URL also works)")
    p.add_argument("--target", default=os.environ.get("TARGET_URL"),
                   help="target Postgres URL, direct port not a pooler (env TARGET_URL)")
    p.add_argument("--schema", action="append", help="limit to this schema (repeatable; default: all app schemas)")
    p.add_argument("--exclude-table", action="append", help="schema.table to leave out (repeatable)")
    p.add_argument("--accept", action="append", default=[x for x in [os.environ.get("CHMIG_ACCEPT")] if x],
                   metavar="CODE", help="go ahead despite a preflight CONFIRM item (repeatable or comma-separated; "
                                        "env CHMIG_ACCEPT): many-tables, deferrable-constraints, collation")
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("preflight", help="read-only readiness checks").set_defaults(fn=cmd_preflight)

    s = sub.add_parser("setup", help="copy schema, defer indexes, install change capture")
    s.add_argument("--skip-schema", action="store_true")
    s.add_argument("--no-defer-indexes", action="store_true")
    s.add_argument("--save-schema", metavar="FILE")
    s.add_argument("--lock-timeout", default="3s")
    s.add_argument("--force", action="store_true", help="continue despite preflight failures")
    s.add_argument("--skip-key-check", action="store_true",
                   help="skip the primary key integrity check (amcheck + heap duplicate scan) before capture")
    s.add_argument("--no-amcheck", action="store_true", help="key check: heap duplicate scan only")
    s.set_defaults(fn=cmd_setup)

    for name, fn, hlp in (("copy", cmd_copy, "initial parallel copy, then index rebuild"),
                          ("rebuild-indexes", cmd_rebuild_indexes, "retry deferred index builds")):
        c = sub.add_parser(name, help=hlp)
        c.add_argument("--workers", type=int, default=4)
        c.add_argument("--index-workers", type=int, default=4)
        c.add_argument("--maintenance-work-mem", default="1GB")
        if name == "copy":
            _copy_args(c, {})
        c.set_defaults(fn=fn)

    y = sub.add_parser("sync", help="apply queued changes continuously")
    y.add_argument("--batch", type=int, default=20000, help="max keys per table per round")
    y.add_argument("--interval", type=float, default=1.0, help="seconds to sleep when idle")
    y.add_argument("--once", action="store_true", help="drain the queue and exit")
    y.set_defaults(fn=cmd_sync)

    r = sub.add_parser("run", help="long-running worker: resumes setup/copy/sync from the current phase")
    r.add_argument("--auto-setup", action="store_true",
                   help="run setup automatically if not set up (env CHMIG_AUTO_SETUP=true)")
    r.add_argument("--lock-timeout", default="3s")
    r.add_argument("--force", action="store_true")
    r.add_argument("--workers", type=int, default=int(os.environ.get("CHMIG_COPY_WORKERS", "4")))
    r.add_argument("--index-workers", type=int, default=int(os.environ.get("CHMIG_INDEX_WORKERS", "4")))
    r.add_argument("--maintenance-work-mem", default=os.environ.get("CHMIG_MAINTENANCE_WORK_MEM", "1GB"))
    _copy_args(r, os.environ)
    r.add_argument("--batch", type=int, default=20000)
    r.add_argument("--interval", type=float, default=1.0)
    r.add_argument("--skip-key-check", action="store_true",
                   default=os.environ.get("CHMIG_SKIP_KEY_CHECK", "").lower() in ("1", "true", "yes"))
    r.add_argument("--no-amcheck", action="store_true",
                   default=os.environ.get("CHMIG_NO_AMCHECK", "").lower() in ("1", "true", "yes"))
    r.set_defaults(fn=cmd_run, skip_schema=False, no_defer_indexes=False, save_schema=None, once=False)

    sub.add_parser("status", help="phase, copy progress, queue depth").set_defaults(fn=cmd_status)

    c = sub.add_parser("cutover", help="freeze source writes, final drain, sync sequences, verify")
    c.add_argument("--role", action="append", help=argparse.SUPPRESS)  # ignored: every writer role is frozen
    c.add_argument("--wait-timeout", type=float, default=120)
    c.add_argument("--allow-missing-indexes", action="store_true",
                   help="cut over although some deferred indexes failed to build")
    c.add_argument("--checksum", action="store_true", help=argparse.SUPPRESS)  # always on now
    c.add_argument("--no-verify", action="store_true")
    c.add_argument("--fence", choices=["revoke", "read-only"], default="revoke",
                   help="revoke: per-table REVOKE from the app roles, restored exactly by revert (default). "
                        "read-only: make the database read-only for new sessions and end the app roles' "
                        "sessions; for sources where the app's grants come from roles you can't revoke "
                        "(needs the database owner)")
    c.set_defaults(fn=cmd_cutover)

    sub.add_parser("revert", help="restore source writes after a cutover").set_defaults(fn=cmd_revert)

    k = sub.add_parser("check-keys", help="check source primary keys for corruption (amcheck + heap duplicate "
                                          "scan); read-only apart from creating and dropping amcheck if allowed")
    k.add_argument("--no-amcheck", action="store_true")
    k.set_defaults(fn=cmd_check_keys)

    v = sub.add_parser("verify", help="compare source and target; exact while writes continue if capture is installed")
    v.add_argument("--checksum", action="store_true",
                   help="also compare content hashes when comparing statically (exact verify always hashes)")
    v.add_argument("--static", action="store_true",
                   help="compare the tables as they are instead of through the capture queue "
                        "(only meaningful once writes have stopped)")
    v.add_argument("--timeout", type=int, default=300, help="per-table statement timeout, seconds")
    v.set_defaults(fn=cmd_verify)

    c = sub.add_parser("cleanup", help="remove triggers and bookkeeping from the source")
    c.add_argument("--target-too", action="store_true", help="also drop the _chmig schema on the target")
    c.add_argument("--keep-frozen", action="store_true")
    c.set_defaults(fn=cmd_cleanup)

    lg = sub.add_parser("logical", help="native logical replication (Heroku Postgres Advanced only)")
    lg.add_argument("action", choices=["setup", "status", "cutover", "drop"])
    lg.add_argument("--publication", default="chmig")
    lg.add_argument("--app-source", help="non-publisher URL for freezing writes at cutover")
    lg.add_argument("--role", action="append", help=argparse.SUPPRESS)  # ignored
    lg.set_defaults(fn=cmd_logical)
    return p


def _exit_on_sigterm(signum, frame):
    raise SystemExit(128 + signum)


def _copy_args(p, env) -> None:
    p.add_argument("--chunk-mb", type=float, default=float(env.get("CHMIG_CHUNK_MB", "128")),
                   help="split tables into chunks of about this much heap (default 128)")
    p.add_argument("--consistent-snapshot", action="store_true",
                   default=env.get("CHMIG_CONSISTENT_SNAPSHOT", "").lower() in ("1", "true", "yes"),
                   help="read every chunk from one exported snapshot (small databases only: "
                        "it stops vacuum on the source for the whole copy)")


def graceful_stop(args) -> bool:
    return args.cmd == "run" or (args.cmd == "sync" and not args.once)


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    if threading.current_thread() is threading.main_thread():
        if graceful_stop(args):
            # Long-running loops check STOP between rounds and exit cleanly.
            signal.signal(signal.SIGTERM, lambda *_: STOP.set())
        else:
            # One-shot commands (copy, setup, cutover, sync --once, ...) never
            # check STOP, so SIGTERM must end them at once. SIG_DFL is not
            # enough: in a container chmig is often PID 1, and the kernel
            # drops default-action signals for PID 1. Raise SystemExit
            # instead. Everything they do is safe to interrupt and re-run.
            signal.signal(signal.SIGTERM, _exit_on_sigterm)
    if not args.source or not args.target:
        log.error("--source/SOURCE_URL and --target/TARGET_URL are required")
        return 2
    args.source = writable(args.source)
    try:
        return args.fn(args) or 0
    except KeyCorruption as e:
        log.error("%s", e)
        return EXIT_KEY_CORRUPTION
    except Exception as e:
        log.error("%s", e)
        if args.verbose:
            raise
        return 2


if __name__ == "__main__":
    sys.exit(main())
