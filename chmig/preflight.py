"""Checks to run before touching anything. Read-only on both sides."""
from __future__ import annotations

import logging

import psycopg

from .catalog import discover
from .db import server_version_num
from .schema import pg_dump_major
from .target import can_disable_fk_triggers

log = logging.getLogger("chmig")


class Report:
    def __init__(self):
        self.items: list[tuple[str, str]] = []

    def add(self, level: str, msg: str):
        self.items.append((level, msg))
        getattr(log, {"FAIL": "error", "WARN": "warning"}.get(level, "info"))("%-4s %s", level, msg)

    @property
    def failed(self) -> bool:
        return any(level == "FAIL" for level, _ in self.items)


def preflight(src_url: str, dst_url: str, schemas: list[str] | None = None,
              exclude: list[str] | None = None) -> Report:
    r = Report()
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

        size = src.execute("SELECT pg_database_size(current_database())").fetchone()[0]
        r.add("INFO", f"source database size {size / 1e9:.1f} GB; provision target storage >= 2x")
    r.add("FAIL" if r.failed else "INFO", "preflight " + ("FAILED" if r.failed else "passed"))
    return r
