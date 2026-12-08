"""Trigger-based change capture on the source.

Design (see DESIGN.md for the reasoning and benchmarks):

* One small *typed* delta table per source table (``_chmig.d_<oid>``) holding
  only the key columns. No shared hot-spot table, no jsonb encoding, no index.
* Plain tables get **statement-level** AFTER triggers with transition tables,
  so a bulk statement touching N rows costs one trigger call and one set-based
  INSERT instead of N plpgsql calls.
* Partitioned parents get a **row-level** trigger on the parent, which Postgres
  clones onto every existing *and future* partition, so writes that target a
  leaf directly are still captured and new partitions need no action.
* TRUNCATE is captured with a statement trigger into ``_chmig.truncates``.
* Plain UPDATEs log only new keys; a separate row-level trigger with a WHEN
  clause (evaluated in C, no plpgsql call) logs the old key when a key changes.
* App roles other than the migrator (e.g. extra Heroku credentials) get INSERT-only
  access to the delta tables, so their writes keep working. A stray insert
  there is harmless: the applier just re-reads that key.
* Only keys are logged. The applier re-reads the *current* row from the source
  when it applies a change, so applying is idempotent and order-insensitive.
"""
from __future__ import annotations

import logging
import time

import psycopg
from psycopg import sql

from .catalog import Table
from .db import SCHEMA

log = logging.getLogger("chmig")

TRIGGER_PREFIX = "chmig_"


def ensure_bookkeeping(src) -> None:
    src.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA)))
    src.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.tables (
            relid oid PRIMARY KEY,
            nsp text NOT NULL,
            rel text NOT NULL,
            kind "char" NOT NULL,
            keycols text[] NOT NULL,
            installed_at timestamptz NOT NULL DEFAULT now())""")
    src.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.truncates (
            relid oid NOT NULL,
            at timestamptz NOT NULL DEFAULT now())""")
    src.execute(f"""
        CREATE TABLE IF NOT EXISTS {SCHEMA}.revoked (
            nsp text, rel text, role text, privs text[],
            PRIMARY KEY (nsp, rel, role))""")
    # App roles need to reach the delta tables from inside the triggers.
    src.execute(f"GRANT USAGE ON SCHEMA {SCHEMA} TO PUBLIC")
    src.execute(f"REVOKE ALL ON ALL TABLES IN SCHEMA {SCHEMA} FROM PUBLIC")
    src.execute(f"GRANT INSERT ON {SCHEMA}.truncates TO PUBLIC")


def _key_list(t: Table, alias: str | None = None) -> sql.Composable:
    if alias:
        return sql.SQL(", ").join(sql.Identifier(alias, c) for c in t.key_cols)
    return sql.SQL(", ").join(sql.Identifier(c) for c in t.key_cols)


def _key_eq(t: Table, a: str, b: str) -> sql.Composable:
    return sql.SQL(" AND ").join(
        sql.SQL("{} = {}").format(sql.Identifier(a, c), sql.Identifier(b, c)) for c in t.key_cols
    )


def _fn(t: Table, suffix: str) -> sql.Composable:
    return sql.Identifier(SCHEMA, f"f_{t.oid}_{suffix}")


def _create_function(src, name: sql.Composable, body: sql.Composable) -> None:
    # Deliberately NOT "SECURITY DEFINER SET search_path": a function-level SET
    # forces a GUC save/restore on every call, which measurably slows every
    # write on the source. Bodies only reference schema-qualified objects, and
    # app roles get INSERT-only access to the delta tables instead (a stray
    # insert there merely makes the applier re-read that key: harmless).
    src.execute(sql.SQL(
        "CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql "
        "AS $chmig$ BEGIN {body} RETURN NULL; END $chmig$"
    ).format(name=name, body=body))


def _ddl_for(src, t: Table) -> None:
    d = t.delta_ident
    keys = _key_list(t)
    coldefs = sql.SQL(", ").join(
        sql.SQL("{} {}").format(sql.Identifier(c), sql.SQL(ty)) for c, ty in t.key
    )
    # Queue-shaped table: rows are inserted then deleted in batches, so vacuum
    # it on an absolute threshold instead of a scale factor.
    src.execute(sql.SQL(
        "CREATE TABLE IF NOT EXISTS {} ({}) WITH (autovacuum_vacuum_scale_factor = 0, "
        "autovacuum_vacuum_threshold = 5000, autovacuum_vacuum_insert_scale_factor = 0, "
        "autovacuum_vacuum_insert_threshold = 50000)"
    ).format(d, coldefs))

    trunc_body = sql.SQL("INSERT INTO {}.truncates(relid) VALUES (TG_RELID);").format(sql.Identifier(SCHEMA))
    _create_function(src, _fn(t, "t"), trunc_body)

    if t.kind == "p":
        new_vals = sql.SQL(", ").join(sql.SQL("NEW.{}").format(sql.Identifier(c)) for c in t.key_cols)
        old_vals = sql.SQL(", ").join(sql.SQL("OLD.{}").format(sql.Identifier(c)) for c in t.key_cols)
        # OLD is NULL on INSERT: without the TG_OP = 'UPDATE' guard every insert
        # also queued an all-NULL key (harmless, but it doubled the queue).
        body = sql.SQL(
            "IF TG_OP <> 'DELETE' THEN INSERT INTO {d} ({k}) VALUES ({nv}); END IF; "
            "IF TG_OP = 'DELETE' OR (TG_OP = 'UPDATE' AND ROW({ov}) IS DISTINCT FROM ROW({nv})) THEN "
            "INSERT INTO {d} ({k}) VALUES ({ov}); END IF;"
        ).format(d=d, k=keys, nv=new_vals, ov=old_vals)
        _create_function(src, _fn(t, "r"), body)
    else:
        _create_function(src, _fn(t, "i"), sql.SQL(
            "INSERT INTO {d} ({k}) SELECT {k} FROM chmig_new;").format(d=d, k=keys))
        _create_function(src, _fn(t, "d"), sql.SQL(
            "INSERT INTO {d} ({k}) SELECT {k} FROM chmig_old;").format(d=d, k=keys))
        # UPDATE logs the new keys only. A key *change* is caught by a separate
        # row-level trigger whose WHEN clause is evaluated in C, so ordinary
        # updates never pay for a plpgsql call or an anti-join.
        _create_function(src, _fn(t, "u"), sql.SQL(
            "INSERT INTO {d} ({k}) SELECT {k} FROM chmig_new;").format(d=d, k=keys))
        old_vals = sql.SQL(", ").join(sql.SQL("OLD.{}").format(sql.Identifier(c)) for c in t.key_cols)
        _create_function(src, _fn(t, "k"), sql.SQL(
            "INSERT INTO {d} ({k}) VALUES ({ov});").format(d=d, k=keys, ov=old_vals))


def _triggers_for(src, t: Table) -> None:
    tbl = t.ident

    def trg(name: str) -> sql.Composable:
        return sql.Identifier(TRIGGER_PREFIX + name)

    for name in ("ins", "upd", "updkey", "del", "row", "trunc"):
        src.execute(sql.SQL("DROP TRIGGER IF EXISTS {} ON {}").format(trg(name), tbl))
    if t.kind == "p":
        src.execute(sql.SQL(
            "CREATE TRIGGER {} AFTER INSERT OR UPDATE OR DELETE ON {} FOR EACH ROW EXECUTE FUNCTION {}()"
        ).format(trg("row"), tbl, _fn(t, "r")))
    else:
        src.execute(sql.SQL(
            "CREATE TRIGGER {} AFTER INSERT ON {} REFERENCING NEW TABLE AS chmig_new "
            "FOR EACH STATEMENT EXECUTE FUNCTION {}()").format(trg("ins"), tbl, _fn(t, "i")))
        src.execute(sql.SQL(
            "CREATE TRIGGER {} AFTER UPDATE ON {} REFERENCING OLD TABLE AS chmig_old NEW TABLE AS chmig_new "
            "FOR EACH STATEMENT EXECUTE FUNCTION {}()").format(trg("upd"), tbl, _fn(t, "u")))
        src.execute(sql.SQL(
            "CREATE TRIGGER {} AFTER DELETE ON {} REFERENCING OLD TABLE AS chmig_old "
            "FOR EACH STATEMENT EXECUTE FUNCTION {}()").format(trg("del"), tbl, _fn(t, "d")))
        src.execute(sql.SQL(
            "CREATE TRIGGER {} AFTER UPDATE OF {k} ON {} FOR EACH ROW "
            "WHEN (ROW({ov}) IS DISTINCT FROM ROW({nv})) EXECUTE FUNCTION {}()").format(
            trg("updkey"), tbl, _fn(t, "k"), k=_key_list(t),
            ov=sql.SQL(", ").join(sql.SQL("OLD.{}").format(sql.Identifier(c)) for c in t.key_cols),
            nv=sql.SQL(", ").join(sql.SQL("NEW.{}").format(sql.Identifier(c)) for c in t.key_cols)))
    src.execute(sql.SQL(
        "CREATE TRIGGER {} AFTER TRUNCATE ON {} FOR EACH STATEMENT EXECUTE FUNCTION {}()"
    ).format(trg("trunc"), tbl, _fn(t, "t")))


def install(src_url: str, tables: list[Table], *, lock_timeout: str = "3s", retries: int = 20) -> None:
    """Install capture on every table, one short transaction per table.

    CREATE TRIGGER needs a SHARE ROW EXCLUSIVE lock. A low lock_timeout plus
    retries means we never queue behind a long-running query and, in turn,
    block the application's writes behind us.
    """
    with psycopg.connect(src_url, autocommit=True, application_name="chmig-capture") as src:
        ensure_bookkeeping(src)
        for i, t in enumerate(tables, 1):
            for attempt in range(1, retries + 1):
                try:
                    with src.transaction():
                        src.execute(sql.SQL("SET LOCAL lock_timeout = {}").format(sql.Literal(lock_timeout)))
                        _ddl_for(src, t)
                        _triggers_for(src, t)
                        src.execute(sql.SQL("GRANT INSERT ON {} TO PUBLIC").format(t.delta_ident))
                        src.execute(
                            f"INSERT INTO {SCHEMA}.tables(relid, nsp, rel, kind, keycols) VALUES (%s,%s,%s,%s,%s) "
                            "ON CONFLICT (relid) DO UPDATE SET keycols = EXCLUDED.keycols",
                            (t.oid, t.schema, t.name, t.kind, t.key_cols),
                        )
                    break
                except psycopg.errors.LockNotAvailable:
                    wait = min(30, 2 ** attempt)
                    log.warning("lock busy on %s (attempt %d/%d), retrying in %ss", t.fqn, attempt, retries, wait)
                    time.sleep(wait)
            else:
                raise RuntimeError(f"could not lock {t.fqn} to install capture triggers")
            log.info("[%d/%d] capture installed on %s (%s)", i, len(tables), t.fqn,
                     "row trigger, partitioned" if t.kind == "p" else "statement triggers")


def remove(src) -> None:
    """Drop every trigger, function and delta table we created on the source."""
    exists = src.execute("SELECT 1 FROM pg_namespace WHERE nspname = %s", (SCHEMA,)).fetchone()
    if not exists:
        log.info("source has no %s schema; nothing to remove", SCHEMA)
        return
    # Dropping the schema cascades to the trigger functions and therefore to
    # the triggers on application tables.
    src.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(SCHEMA)))
    left = src.execute(
        "SELECT count(*) FROM pg_trigger WHERE tgname LIKE %s", (TRIGGER_PREFIX + "%",)
    ).fetchone()[0]
    if left:
        raise RuntimeError(f"{left} {TRIGGER_PREFIX}* triggers remain on the source")
    log.info("removed capture triggers and %s schema from source", SCHEMA)


def pending(src, tables: list[Table], cap: int = 1_000_000) -> dict[str, tuple[int, int, bool]]:
    """Per table: (queued rows, distinct keys among them, capped), reading at most `cap` rows so status stays cheap.

    Rows overstate the work: every change queues a row, and a hot row changed a
    thousand times is still one key to apply. When `capped` is true both counts
    are lower bounds: the keys were counted in an arbitrary sample of `cap` rows,
    which a hot key can fill, so the real number of keys may be far larger.
    """
    out = {}
    for t in tables:
        n, k = src.execute(sql.SQL(
            "SELECT count(*), count(DISTINCT ({k})) FROM (SELECT {k} FROM {d} LIMIT {cap}) s").format(
            k=_key_list(t), d=t.delta_ident, cap=sql.Literal(cap))).fetchone()
        if n:
            out[t.fqn] = (n, k, n >= cap)
    n = src.execute(f"SELECT count(*) FROM {SCHEMA}.truncates").fetchone()[0]
    if n:
        out["(truncates)"] = (n, n, False)
    return out
