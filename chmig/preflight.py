"""Checks to run before touching anything. Read-only on both sides."""
from __future__ import annotations

import logging

import psycopg

from .catalog import discover
from .db import server_version_num
from .schema import pg_dump_major
from .target import can_disable_fk_triggers

log = logging.getLogger("chmig")


# Above this many relations (tables plus partitions) a round, verify or cleanup
# that locks them all in one transaction can exhaust the shared lock table and
# break the application's own queries (a test with about 1,000 broke them).
MANY_TABLES = 500

# Settings that change how values print or parse as text.
TEXT_SETTINGS = ("datestyle", "intervalstyle", "extra_float_digits", "lc_monetary", "lc_numeric", "timezone",
                 "bytea_output")


class Report:
    """FAIL stops setup. CONFIRM stops it too, unless the operator accepts that
    item by its code (--accept CODE, or CHMIG_ACCEPT=code,code)."""

    def __init__(self, accept: set[str] | None = None):
        self.items: list[tuple[str, str]] = []
        self.accept = accept or set()

    def add(self, level: str, msg: str, code: str | None = None):
        if level == "CONFIRM":
            if code in self.accept:
                level, msg = "WARN", f"{msg} (accepted: {code})"
            else:
                level, msg = "FAIL", f"{msg}. To go ahead anyway, pass --accept {code}"
        self.items.append((level, msg))
        getattr(log, {"FAIL": "error", "WARN": "warning"}.get(level, "info"))("%-4s %s", level, msg)

    @property
    def failed(self) -> bool:
        return any(level == "FAIL" for level, _ in self.items)


def preflight(src_url: str, dst_url: str, schemas: list[str] | None = None,
              exclude: list[str] | None = None, accept: set[str] | None = None) -> Report:
    r = Report(accept)
    with psycopg.connect(src_url, autocommit=True) as src, psycopg.connect(dst_url, autocommit=True) as dst:
        sv, tv = server_version_num(src), server_version_num(dst)
        r.add("INFO", f"source PostgreSQL {sv // 10000}, target PostgreSQL {tv // 10000}")
        if tv // 10000 < sv // 10000:
            r.add("WARN", "target major version is older than source; schema copy may fail")
        dump_major = pg_dump_major()
        if dump_major and dump_major < sv // 10000:
            r.add("FAIL", f"pg_dump {dump_major} is older than the source server; install a newer client")

        wal = src.execute("SHOW wal_level").fetchone()[0]
        if wal == "logical":
            r.add("INFO", "source wal_level=logical (Heroku Postgres Advanced?). Native logical replication "
                          "may be available, which avoids triggers entirely; see `chmig logical --help`.")

        tables = discover(src, schemas, exclude)
        r.add("INFO", f"{len(tables)} tables in scope across schemas: "
                      f"{', '.join(sorted({t.schema for t in tables})) or '(none)'}")
        nokey = [t.fqn for t in tables if not t.key]
        if nokey:
            r.add("FAIL", "tables without a primary key or NOT NULL unique index (add one first): "
                  + ", ".join(nokey))
        gen = [t.fqn for t in tables if t.generated]
        if gen:
            r.add("INFO", "generated columns are recomputed on the target: " + ", ".join(gen))
        parts = [t.fqn for t in tables if t.kind == "p"]
        if parts:
            r.add("INFO", "partitioned tables use row-level capture on the parent (covers new partitions): "
                  + ", ".join(parts))

        notrig = [t.fqn for t in tables if not src.execute(
            "SELECT has_table_privilege(current_user, %s::oid, 'TRIGGER')", (t.oid,)).fetchone()[0]]
        if notrig:
            r.add("FAIL", "migrator role lacks TRIGGER privilege on: " + ", ".join(notrig))
        if not src.execute("SELECT has_database_privilege(current_user, current_database(), 'CREATE')").fetchone()[0]:
            r.add("FAIL", "migrator role cannot CREATE SCHEMA on the source database")
        if src.execute("SELECT pg_is_in_recovery()").fetchone()[0]:
            r.add("FAIL", "source is a read-only follower; use the primary's credentials")

        lo = src.execute("SELECT count(*) FROM pg_largeobject_metadata").fetchone()[0]
        if lo:
            r.add("WARN", f"{lo} large objects exist; they are not migrated (copy with pg_dump --large-objects)")
        # Legacy (non-partition) inheritance: an UPDATE or DELETE on the parent
        # also changes child rows, but capture logs those keys under the parent,
        # and the applier reads ONLY the parent, so child rows would be deleted
        # on the target. Block until handled.
        inh = [r_[0] for r_ in src.execute("""
            SELECT p.oid::regclass::text || ' <- ' || c.oid::regclass::text
            FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_class p ON p.oid = i.inhparent
            WHERE NOT c.relispartition AND c.relkind = 'r' AND (p.oid = ANY(%s) OR c.oid = ANY(%s))
            ORDER BY 1""", ([t.oid for t in tables], [t.oid for t in tables])).fetchall()]
        if inh:
            r.add("FAIL", f"{len(inh)} legacy-inheritance child tables ({', '.join(inh[:5])}"
                  f"{', ...' if len(inh) > 5 else ''}): changes made through the parent would be lost. "
                  "Not supported yet; exclude the parent and children (--exclude-table) and migrate them separately")

        src_ext = dict(src.execute("SELECT extname, extversion FROM pg_extension WHERE extname <> 'plpgsql'").fetchall())
        avail = {n: v for n, v in dst.execute("SELECT name, default_version FROM pg_available_extensions").fetchall()}
        missing = sorted(set(src_ext) - set(avail))
        if missing:
            r.add("FAIL", "extensions used on source but not available on target: " + ", ".join(missing))
        elif src_ext:
            r.add("INFO", "extensions to create on target: " + ", ".join(f"{k} {v}" for k, v in sorted(src_ext.items())))

        long_tx = src.execute("""SELECT count(*) FROM pg_stat_activity
            WHERE datname = current_database() AND xact_start < now() - interval '10 minutes'
              AND pid <> pg_backend_pid()""").fetchone()[0]
        if long_tx:
            r.add("WARN", f"{long_tx} transactions open for >10 minutes on source; trigger install may wait")
        wrap = src.execute("""SELECT count(*) FROM pg_stat_activity
            WHERE backend_type = 'autovacuum worker' AND query ILIKE '%to prevent wraparound%'""").fetchone()[0]
        if wrap:
            r.add("WARN", "anti-wraparound autovacuum running on source; wait for it before installing triggers")

        if can_disable_fk_triggers(dst):
            r.add("INFO", "target allows session_replication_role=replica (FK checks off while applying)")
        else:
            r.add("WARN", "target role cannot set session_replication_role; FK ordering errors are possible. "
                          "Use a superuser role on ClickHouse managed Postgres.")
        nonempty = 0
        for t in tables:
            try:
                if dst.execute(f"SELECT EXISTS (SELECT 1 FROM {t.ident.as_string(dst)})").fetchone()[0]:
                    nonempty += 1
            except psycopg.errors.UndefinedTable:
                pass
        if nonempty:
            r.add("WARN", f"{nonempty} tables already hold data on the target; use a fresh target per attempt "
                          "unless you are resuming")

        _schema_checks(src, dst, tables, r)

        size = src.execute("SELECT pg_database_size(current_database())").fetchone()[0]
        r.add("INFO", f"source database size {size / 1e9:.1f} GB; provision target storage >= 2x")
    r.add("FAIL" if r.failed else "INFO", "preflight " + ("FAILED" if r.failed else "passed"))
    return r


def _names(rows, limit: int = 8) -> str:
    names = [r[0] for r in rows]
    return ", ".join(names[:limit]) + (f", ... ({len(names)} in all)" if len(names) > limit else "")


def _schema_checks(src, dst, tables, r: Report) -> None:
    """Schema features that the trigger-based approach handles badly (found in
    pressure testing; RUNBOOK.md says what to do about each)."""
    oids = [t.oid for t in tables]
    # Every relation in scope: the tables and the partitions under them.
    rels = src.execute("""
        SELECT DISTINCT x FROM (SELECT unnest(%s::oid[]) x
                                UNION ALL SELECT p.relid FROM unnest(%s::oid[]) o, pg_partition_tree(o) p) s""",
                       (oids, oids)).fetchall()
    rel_oids = [x for (x,) in rels]
    n = len(rel_oids)
    if n > MANY_TABLES:
        locks = src.execute("SELECT current_setting('max_locks_per_transaction')::int * "
                            "(current_setting('max_connections')::int + "
                            "current_setting('max_prepared_transactions')::int)").fetchone()[0]
        r.add("CONFIRM", f"{n:,} tables and partitions in scope (over {MANY_TABLES}). chmig locks them together "
                         f"in one transaction in places, and the source's shared lock table holds about {locks:,} "
                         "locks for everyone, so this can make the app's own queries fail with \"out of shared "
                         "memory\". Split the migration with --schema / --exclude-table", "many-tables")

    # 6. Deferrable unique keys and exclusion constraints.
    deferrable = src.execute("""
        SELECT conrelid::regclass::text || ' (' || conname || ')' FROM pg_constraint
        WHERE conrelid = ANY(%s) AND contype IN ('p', 'u', 'x') AND condeferrable ORDER BY 1""",
                             (rel_oids,)).fetchall()
    if deferrable:
        r.add("CONFIRM", "DEFERRABLE primary key, unique or exclusion constraints: " + _names(deferrable)
              + ". The copy's dedup (ON CONFLICT) can't use them and stalls if a row moves mid-copy, and the "
              "target skips their recheck under session_replication_role=replica. Make them NOT DEFERRABLE "
              "for the migration if you can", "deferrable-constraints")
    excl = src.execute("""
        SELECT conrelid::regclass::text || ' (' || conname || ')' FROM pg_constraint
        WHERE conrelid = ANY(%s) AND contype = 'x' AND NOT condeferrable ORDER BY 1""", (rel_oids,)).fetchall()
    if excl:
        r.add("WARN", "exclusion constraints: " + _names(excl) + ". A value moving between rows is retried "
              "like a unique conflict; watch the copy and sync logs for ExclusionViolation")

    # 7. CHECK constraints (table or domain) marked NOT VALID: the target
    # enforces them while rows are copied, so old violating rows fail the copy.
    notvalid = src.execute("""
        SELECT conrelid::regclass::text || ' (' || conname || ')' FROM pg_constraint
        WHERE conrelid = ANY(%s) AND contype = 'c' AND NOT convalidated
        UNION ALL
        SELECT DISTINCT a.attrelid::regclass::text || '.' || quote_ident(a.attname) || ' (domain '
               || format_type(c.contypid, NULL) || ': ' || c.conname || ')'
        FROM pg_attribute a JOIN pg_constraint c ON c.contypid = a.atttypid
        WHERE a.attrelid = ANY(%s) AND a.attnum > 0 AND NOT a.attisdropped AND NOT c.convalidated
        ORDER BY 1""", (rel_oids, rel_oids)).fetchall()
    if notvalid:
        r.add("WARN", "CHECK constraints marked NOT VALID: " + _names(notvalid) + ". The target checks every "
              "copied row against them, so any old row that breaks one fails the copy. Run ALTER TABLE ... "
              "VALIDATE CONSTRAINT on the source first (fix what it reports), or drop them for the migration")

    # 9. BEFORE UPDATE row triggers: if one changes a key column, the old key
    # is never queued (UPDATE OF ignores changes made by BEFORE triggers).
    before = src.execute("""
        SELECT tgrelid::regclass::text || ' (' || tgname || ')' FROM pg_trigger
        WHERE tgrelid = ANY(%s) AND NOT tgisinternal AND tgname NOT LIKE 'chmig%%' AND tgenabled <> 'D'
          AND tgtype & 1 = 1 AND tgtype & 2 = 2 AND tgtype & 16 = 16 ORDER BY 1""", (rel_oids,)).fetchall()
    if before:
        r.add("WARN", "BEFORE UPDATE row triggers: " + _names(before) + ". If one changes a primary key "
              "column, the change isn't replicated (verify reports it as a mismatch). Fine if they don't "
              "touch keys")

    # 11. Collation. Same names can still sort differently across libc/ICU
    # versions, but a different default is certain trouble for text keys.
    q = """SELECT datcollate, datctype, {prov} FROM pg_database WHERE datname = current_database()"""
    def coll(c):
        prov = "datlocprovider::text" if server_version_num(c) >= 150000 else "'c'"
        return c.execute(q.format(prov=prov)).fetchone()
    sc, tc = coll(src), coll(dst)
    if sc != tc:
        r.add("CONFIRM", f"source and target databases use different collation settings (collate, ctype, "
                         f"provider: source {sc}, target {tc}). Text keys and unique indexes can order or "
                         "compare differently. Create the target database with the source's locale", "collation")

    # 12. Per-database and per-role settings that change text output.
    try:
        rows = src.execute("""
            SELECT coalesce(r.rolname, '(this database)'), cfg
            FROM pg_db_role_setting s LEFT JOIN pg_roles r ON r.oid = s.setrole, unnest(s.setconfig) cfg
            WHERE s.setdatabase IN (0, (SELECT oid FROM pg_database WHERE datname = current_database()))
              AND lower(split_part(cfg, '=', 1)) = ANY(%s) ORDER BY 1, 2""", (list(TEXT_SETTINGS),)).fetchall()
    except psycopg.errors.InsufficientPrivilege:
        rows = []
    if rows:
        r.add("WARN", "per-role/per-database settings on the source: "
              + "; ".join(f"{who}: {cfg}" for who, cfg in rows[:10])
              + ". chmig moves and hashes data with fixed settings, so they don't change data in transit, "
              "but they are not copied: set them on the target too (ALTER ROLE/DATABASE ... SET) before "
              "the app switches, or the app will see different output")

    # 13. pg_lsn columns: their text form changed in PG19 (zero-padded), so
    # verify's text hash reports a mismatch although the values are equal.
    lsn = src.execute("""
        SELECT attrelid::regclass::text || '.' || quote_ident(attname) FROM pg_attribute
        WHERE attrelid = ANY(%s) AND attnum > 0 AND NOT attisdropped AND atttypid = 'pg_lsn'::regtype
        ORDER BY 1""", (oids,)).fetchall()
    if lsn and server_version_num(src) // 10000 != server_version_num(dst) // 10000:
        r.add("WARN", "pg_lsn columns: " + _names(lsn) + ". Their text form differs between PostgreSQL "
              "versions, so verify's checksum can report MISMATCH for those tables although the data is "
              "equal; compare them with row counts or by hand")

    # 14. Heroku installs extensions into heroku_ext.
    ext = src.execute("""
        SELECT e.extname || ' (in ' || n.nspname || ')' FROM pg_extension e
        JOIN pg_namespace n ON n.oid = e.extnamespace WHERE n.nspname = 'heroku_ext' ORDER BY 1""").fetchall()
    if ext:
        r.add("WARN", "extensions in schema heroku_ext: " + _names(ext) + ". Tables refer to their types as "
              "heroku_ext.<type>, so on the target create the heroku_ext schema and the extensions in it "
              "(CREATE EXTENSION ... SCHEMA heroku_ext) before setup, and put heroku_ext on the app role's "
              "search_path")
