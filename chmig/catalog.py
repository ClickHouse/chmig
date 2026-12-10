"""Discover which relations are in scope and how to identify their rows."""
from __future__ import annotations

from dataclasses import dataclass, field

from psycopg import sql

from .db import SCHEMA

# Relations the migrator never touches: system schemas, our own bookkeeping,
# schemas an extension was installed into (other than public), and tables
# owned by an extension (e.g. PostGIS spatial_ref_sys). Replicating any of
# those either fails (no key, no TRIGGER privilege) or clobbers the target's
# own extension state.
SCOPE_SQL = f"""
SELECT c.oid::bigint, n.nspname, c.relname, c.relkind
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.relkind IN ('r', 'p')
  AND NOT c.relispartition
  AND n.nspname NOT IN ('pg_catalog', 'information_schema', '{SCHEMA}')
  AND left(n.nspname, 3) <> 'pg_'
  AND n.nspname NOT IN (
      SELECT en.nspname FROM pg_extension e
      JOIN pg_namespace en ON en.oid = e.extnamespace
      WHERE en.nspname NOT IN ('public', 'pg_catalog'))
  AND NOT EXISTS (
      SELECT 1 FROM pg_depend d
      WHERE d.classid = 'pg_class'::regclass AND d.objid = c.oid AND d.deptype = 'e')
  AND (%(schemas)s::text[] IS NULL OR n.nspname = ANY(%(schemas)s::text[]))
ORDER BY n.nspname, c.relname
"""

# Primary key, else the first unique, non-partial, non-expression index whose
# columns are all NOT NULL. Returned as (attname, type) in key order.
KEY_SQL = """
WITH idx AS (
  SELECT i.indexrelid, i.indkey, i.indisprimary
  FROM pg_index i
  WHERE i.indrelid = %(oid)s::oid
    AND (i.indisprimary OR i.indisunique)
    AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indisvalid
    AND NOT EXISTS (
      SELECT 1 FROM unnest(i.indkey::int2[]) k
      JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k
      WHERE NOT a.attnotnull)
  ORDER BY i.indisprimary DESC, array_length(i.indkey::int2[], 1), i.indexrelid
  LIMIT 1
)
SELECT a.attname, format_type(a.atttypid, a.atttypmod)
FROM idx, unnest(idx.indkey::int2[]) WITH ORDINALITY AS k(attnum, ord)
JOIN pg_attribute a ON a.attrelid = %(oid)s::oid AND a.attnum = k.attnum
ORDER BY k.ord
"""

COLS_SQL = """
SELECT a.attname, a.attgenerated <> '' AS generated
FROM pg_attribute a
WHERE a.attrelid = %(oid)s::oid AND a.attnum > 0 AND NOT a.attisdropped
ORDER BY a.attnum
"""


@dataclass
class Table:
    oid: int
    schema: str
    name: str
    kind: str  # 'r' plain table, 'p' partitioned parent
    key: list[tuple[str, str]] = field(default_factory=list)  # (column, type)
    cols: list[str] = field(default_factory=list)  # copyable (non-generated) columns
    generated: list[str] = field(default_factory=list)

    @property
    def fqn(self) -> str:
        return f"{self.schema}.{self.name}"

    @property
    def ident(self) -> sql.Composable:
        return sql.Identifier(self.schema, self.name)

    @property
    def key_cols(self) -> list[str]:
        return [k for k, _ in self.key]

    @property
    def delta(self) -> str:
        return f"d_{self.oid}"

    @property
    def delta_ident(self) -> sql.Composable:
        return sql.Identifier(SCHEMA, self.delta)

    @property
    def from_clause(self) -> sql.Composable:
        # Partitioned parents are read through the parent so every partition
        # (including ones created later) is covered; plain tables use ONLY so
        # legacy inheritance children are not double counted.
        if self.kind == "p":
            return self.ident
        return sql.SQL("ONLY {}").format(self.ident)


def discover(conn, schemas: list[str] | None = None, exclude: list[str] | None = None) -> list[Table]:
    exclude = set(exclude or [])
    out: list[Table] = []
    with conn.transaction():
        # format_type() leaves a type unqualified when the session's search_path
        # finds it. On Heroku that path includes heroku_ext, where extension
        # types (citext, ltree, ...) live, so the key types came out bare and the
        # target's batch tables then failed with "type ... does not exist".
        # With only pg_catalog on the path, every other type is schema-qualified.
        conn.execute("SET LOCAL search_path = pg_catalog")
        for oid, nsp, rel, kind in conn.execute(SCOPE_SQL, {"schemas": schemas}).fetchall():
            if f"{nsp}.{rel}" in exclude:
                continue
            t = Table(oid=oid, schema=nsp, name=rel, kind=kind)
            t.key = [(a, ty) for a, ty in conn.execute(KEY_SQL, {"oid": oid}).fetchall()]
            for name, gen in conn.execute(COLS_SQL, {"oid": oid}).fetchall():
                (t.generated if gen else t.cols).append(name)
            out.append(t)
    return out


def schemas_of(tables: list[Table]) -> list[str]:
    return sorted({t.schema for t in tables})


# Sequences the given tables (and their partitions) draw from: a column
# default that calls nextval() (serial, or a sequence in any schema), and
# identity or serial sequences owned by a column.
TABLE_SEQUENCES = """
WITH t AS (SELECT r::regclass AS oid FROM unnest(%(t)s::text[]) r
           UNION SELECT relid FROM unnest(%(t)s::text[]) r, pg_partition_tree(r::regclass))
SELECT d.refobjid FROM pg_attrdef ad JOIN t ON ad.adrelid = t.oid
JOIN pg_depend d ON d.classid = 'pg_attrdef'::regclass AND d.objid = ad.oid
                AND d.refclassid = 'pg_class'::regclass
UNION
SELECT d.objid FROM pg_depend d JOIN t ON d.refobjid = t.oid
WHERE d.classid = 'pg_class'::regclass AND d.refclassid = 'pg_class'::regclass AND d.deptype IN ('a', 'i')
"""


def table_sequences(conn, tables: list[Table]) -> list[int]:
    """OIDs of the relations the tables' defaults and identity columns depend on
    (sequences() keeps only the sequences among them)."""
    if not tables:
        return []
    names = [t.ident.as_string(conn) for t in tables]
    return [oid for (oid,) in conn.execute(TABLE_SEQUENCES, {"t": names}).fetchall()]


def sequences(conn, schemas: list[str] | None = None, readable: bool = True,
              tables: list[Table] | None = None) -> list[tuple[str, str]]:
    """Every sequence in the database (or in `schemas`), except extension-owned
    ones and our own. Not only those owned by or used in the migrated tables:
    whether an app uses a sequence can't be read reliably from the catalog
    (nextval() in app code, a default on another table), so sync them all.
    With `schemas`, the sequences that `tables` draw from are included too,
    wherever they live: a default can call nextval() on a sequence in a schema
    with no migrated table, and the target's first insert would then collide.
    readable=False lists the ones this role can't read instead (no USAGE on
    the schema or no SELECT on the sequence), which can't be synced."""
    used = table_sequences(conn, tables) if schemas is not None and tables else []
    rows = conn.execute(
        f"""
        SELECT n.nspname, c.relname FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind = 'S' AND (%s::text[] IS NULL OR n.nspname = ANY(%s) OR c.oid = ANY(%s::oid[]))
          AND n.nspname <> '{SCHEMA}' AND n.nspname <> 'information_schema'
          AND n.nspname NOT LIKE 'pg\\_%%'
          AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.classid = 'pg_class'::regclass
                          AND d.objid = c.oid AND d.deptype = 'e')
          -- CASE: the planner may test this before relkind, and the function errors on non-sequences.
          AND (CASE WHEN c.relkind = 'S' THEN has_schema_privilege(n.oid, 'USAGE')
                    AND has_sequence_privilege(c.oid, 'SELECT') END) = %s
        ORDER BY 1, 2""",
        (schemas, schemas, used, readable),
    ).fetchall()
    return [(a, b) for a, b in rows]
