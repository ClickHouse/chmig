"""End-to-end: setup -> copy under concurrent writes -> sync -> cutover -> verify -> cleanup.

Needs two throwaway Postgres servers. Defaults match `tests/run-local-pg.sh`:
  CHMIG_SRC_ADMIN  superuser URL on the source server (used to create the fixture)
  CHMIG_DST_ADMIN  superuser URL on the target server
The source database is owned by a NON-superuser role, like a Heroku credential.
"""
from __future__ import annotations

import os
import random
import threading
import time

import psycopg
import pytest

from chmig.cli import main

SRC_ADMIN = os.environ.get("CHMIG_SRC_ADMIN", "postgresql://postgres@localhost:5433/postgres")
DST_ADMIN = os.environ.get("CHMIG_DST_ADMIN", "postgresql://postgres@localhost:5434/postgres")


def _with_db(url, db, user=None, password=None):
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
    d = conninfo_to_dict(url)
    d["dbname"] = db
    if user:
        d["user"] = user
    if password:
        d["password"] = password
    return make_conninfo(**d)


SCHEMA_SQL = """
CREATE SCHEMA billing;
CREATE TABLE customers (id serial PRIMARY KEY, email text NOT NULL UNIQUE, name text, created_at timestamptz DEFAULT now());
CREATE TABLE orders (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  customer_id int NOT NULL REFERENCES customers(id) ON DELETE CASCADE,
  qty int NOT NULL, price numeric(10,2) NOT NULL,
  total numeric(12,2) GENERATED ALWAYS AS (qty * price) STORED,
  note text, tags text[], meta jsonb);
CREATE INDEX orders_customer_idx ON orders(customer_id);
CREATE INDEX orders_meta_idx ON orders USING gin (meta);
CREATE TABLE order_items (order_id bigint NOT NULL, line int NOT NULL, sku text, PRIMARY KEY (order_id, line));
CREATE TABLE kv (k text PRIMARY KEY, v bytea);
CREATE TABLE uniq_only (code text NOT NULL, val int, CONSTRAINT uniq_only_code UNIQUE (code));
CREATE TABLE events (id bigint NOT NULL, at date NOT NULL, payload text, PRIMARY KEY (id, at)) PARTITION BY RANGE (at);
CREATE TABLE events_2025 PARTITION OF events FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
CREATE TABLE events_2026 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
CREATE TABLE events_default PARTITION OF events DEFAULT;
CREATE INDEX events_payload_idx ON events(payload);
CREATE TABLE billing.invoices (id uuid PRIMARY KEY DEFAULT gen_random_uuid(), amount int, status text);
CREATE TABLE scratch (id int PRIMARY KEY, x int);
CREATE SEQUENCE billing.invoice_no START 1000;
"""

SEED_SQL = """
INSERT INTO customers(email, name) SELECT 'c'||g||'@x.io', 'cust '||g FROM generate_series(1,2000) g;
INSERT INTO orders(customer_id, qty, price, note, tags, meta)
  SELECT 1 + g % 2000, 1 + g % 7, (g % 100) + 0.99, repeat('n', g % 50), ARRAY['a','b'], jsonb_build_object('g', g)
  FROM generate_series(1,50000) g;
INSERT INTO order_items SELECT o, l, 'sku-'||o||'-'||l FROM generate_series(1,5000) o, generate_series(1,3) l;
INSERT INTO kv SELECT 'k'||g, decode(md5(g::text),'hex') FROM generate_series(1,3000) g;
INSERT INTO uniq_only SELECT 'code'||g, g FROM generate_series(1,500) g;
INSERT INTO events SELECT g, DATE '2025-06-01' + (g % 500), 'p'||g FROM generate_series(1,20000) g;
INSERT INTO billing.invoices(amount, status) SELECT g, 'open' FROM generate_series(1,1000) g;
INSERT INTO scratch SELECT g, g FROM generate_series(1,1000) g;
SELECT nextval('billing.invoice_no') FROM generate_series(1,25);
"""


@pytest.fixture()
def dbs():
    name = f"chmig_t{random.randint(0, 1_000_000)}"
    with psycopg.connect(SRC_ADMIN, autocommit=True) as a:
        a.execute("DO $$BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='heroku_app') THEN "
                  "CREATE ROLE heroku_app LOGIN PASSWORD 'app'; END IF; "
                  "IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='heroku_other') THEN "
                  "CREATE ROLE heroku_other LOGIN PASSWORD 'other'; END IF; END$$")
        a.execute(f"CREATE DATABASE {name} OWNER heroku_app")
    with psycopg.connect(DST_ADMIN, autocommit=True) as a:
        a.execute(f"CREATE DATABASE {name}")
    src = _with_db(SRC_ADMIN, name, "heroku_app", "app")
    other = _with_db(SRC_ADMIN, name, "heroku_other", "other")
    dst = _with_db(DST_ADMIN, name)
    with psycopg.connect(src, autocommit=True) as c:
        c.execute(SCHEMA_SQL)
        c.execute(SEED_SQL)
        # A second app credential, like a Heroku additional credential.
        c.execute("GRANT USAGE ON SCHEMA public, billing TO heroku_other")
        c.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public, billing TO heroku_other")
    yield src, dst, other
    for admin in (SRC_ADMIN, DST_ADMIN):
        with psycopg.connect(admin, autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")


class Writer(threading.Thread):
    """Random OLTP + bulk traffic while the migration runs."""

    def __init__(self, url, other_url):
        super().__init__(daemon=True)
        self.url, self.other_url = url, other_url
        self.stop = threading.Event()
        self.ops = 0
        self.error = None

    def run(self):
        try:
            with psycopg.connect(self.url, autocommit=True) as c, psycopg.connect(self.other_url, autocommit=True) as o:
                rnd = random.Random(7)
                while not self.stop.is_set():
                    k = rnd.randint(1, 50000)
                    op = rnd.randint(0, 11)
                    if op == 0:
                        c.execute("INSERT INTO orders(customer_id, qty, price, note) "
                                  "SELECT id, 2, 3.5, 'live' FROM customers WHERE id >= %s ORDER BY id LIMIT 1",
                                  (rnd.randint(1, 2000),))
                    elif op == 1:
                        c.execute("UPDATE orders SET qty = qty + 1, meta = jsonb_build_object('u', now()) WHERE id = %s", (k,))
                    elif op == 2:
                        c.execute("DELETE FROM orders WHERE id = %s", (k,))
                    elif op == 3:  # bulk update through a statement trigger
                        c.execute("UPDATE orders SET note = 'bulk' WHERE id BETWEEN %s AND %s", (k, k + 200))
                    elif op == 4:  # primary key change
                        c.execute("UPDATE order_items SET line = line + 100 WHERE order_id = %s AND line < 100", (k % 5000,))
                    elif op == 5:  # partitioned: insert into parent and directly into a leaf
                        c.execute("INSERT INTO events VALUES (%s, DATE '2026-03-01', 'live') ON CONFLICT DO NOTHING", (100000 + k,))
                        c.execute("INSERT INTO events_2025 VALUES (%s, DATE '2025-02-01', 'leaf') ON CONFLICT DO NOTHING", (200000 + k,))
                    elif op == 6:  # move a row across partitions
                        c.execute("UPDATE events SET at = DATE '2026-07-01' WHERE id = %s AND at < '2026-01-01'", (k % 20000,))
                    elif op == 7:
                        o.execute("UPDATE billing.invoices SET status = 'paid', amount = amount + 1 "
                                  "WHERE id = (SELECT id FROM billing.invoices ORDER BY random() LIMIT 1)")
                    elif op == 8:
                        o.execute("INSERT INTO kv VALUES (%s, '\\x00') ON CONFLICT (k) DO UPDATE SET v = '\\xff'",
                                  (f"k{k % 4000}",))
                    elif op == 9:  # unique value swap within one transaction
                        with c.transaction():
                            c.execute("UPDATE uniq_only SET code = 'tmp' WHERE code = 'code1'")
                            c.execute("UPDATE uniq_only SET code = 'code1' WHERE code = 'code2'")
                            c.execute("UPDATE uniq_only SET code = 'code2' WHERE code = 'tmp'")
                    elif op == 10:
                        c.execute("DELETE FROM customers WHERE id = %s", (rnd.randint(1, 2000),))  # cascades
                    else:
                        c.execute("SELECT nextval('billing.invoice_no')")
                    self.ops += 1
        except Exception as e:  # surfaced by the test
            self.error = e


def run(*args) -> int:
    return main(list(args))


@pytest.mark.parametrize("copy_mode", [["--chunk-mb", "0.02"], ["--consistent-snapshot"]],
                         ids=["tiny-chunks", "consistent-snapshot"])
def test_full_migration(dbs, copy_mode):
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]

    assert run(*common, "preflight") == 0
    assert run(*common, "setup") == 0

    w = Writer(src, other)
    w.start()
    time.sleep(1)
    # Truncate while capture is live but before the copy.
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("TRUNCATE scratch")
        c.execute("INSERT INTO scratch SELECT g, -g FROM generate_series(1,50) g")
    assert run(*common, "copy", "--workers", "3", *copy_mode) == 0
    if copy_mode[0] == "--chunk-mb":
        with psycopg.connect(dst, autocommit=True) as d:
            assert d.execute("SELECT max(chunks) FROM _chmig.copy_plan").fetchone()[0] > 1
    for _ in range(3):
        time.sleep(1)
        assert run(*common, "sync", "--once") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("TRUNCATE scratch")
        c.execute("INSERT INTO scratch SELECT g, g * 10 FROM generate_series(1,10) g")
    time.sleep(1)
    w.stop.set()
    w.join()
    assert w.error is None, w.error
    assert w.ops > 100
    print(f"writer ops during migration: {w.ops}")

    # Deferred index came back and is valid (including the partitioned one).
    with psycopg.connect(dst, autocommit=True) as d:
        idx = {r[0]: r[1] for r in d.execute(
            "SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
            "WHERE c.relname IN ('orders_customer_idx','orders_meta_idx','events_payload_idx')")}
        assert idx == {"orders_customer_idx": True, "orders_meta_idx": True, "events_payload_idx": True}

    assert run(*common, "cutover", "--checksum") == 0  # finds both app credentials by itself

    # Heroku is frozen for both app credentials; target sequence moved.
    for url in (src, other):
        with psycopg.connect(url, autocommit=True) as c, pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute("UPDATE kv SET v = NULL WHERE k = 'k1'")
    with psycopg.connect(src, autocommit=True) as s, psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT last_value FROM billing.invoice_no").fetchone()[0] == \
            s.execute("SELECT last_value FROM billing.invoice_no").fetchone()[0]
        # identity sequence synced: a new insert on target must not collide
        d.execute("INSERT INTO orders(customer_id, qty, price) SELECT min(id), 1, 1 FROM customers")
        assert d.execute("SELECT count(*) FROM scratch").fetchone()[0] == 10

    assert run(*common, "revert") == 0
    with psycopg.connect(other, autocommit=True) as c:
        c.execute("UPDATE kv SET v = NULL WHERE k = 'k1'")

    assert run(*common, "cleanup", "--target-too") == 0
    with psycopg.connect(src, autocommit=True) as c:
        assert c.execute("SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'chmig_%'").fetchone()[0] == 0
        assert c.execute("SELECT count(*) FROM pg_namespace WHERE nspname = '_chmig'").fetchone()[0] == 0


def test_preflight_blocks_table_without_key(dbs):
    src, dst, _ = dbs
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE nokey (a int, b text)")
    assert run("--source", src, "--target", dst, "preflight") == 2
    assert run("--source", src, "--target", dst, "--exclude-table", "public.nokey", "preflight") == 0


def test_resume_copy_after_partial_failure(dbs):
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0
    # Simulate an interrupted copy: one table half-loaded, marked in progress.
    with psycopg.connect(dst, autocommit=True) as d:
        d.execute("INSERT INTO kv VALUES ('k1', '\\x01'), ('zzz', NULL)")
        d.execute("INSERT INTO _chmig.copy_progress(tbl, status) VALUES ('public.kv', 'copying')")
    assert run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("UPDATE kv SET v = '\\xaa' WHERE k = 'k2'")
    assert run(*common, "sync", "--once") == 0
    # 1 = only warnings (sequences are synced at cutover, not before)
    assert run(*common, "verify", "--checksum") == 1


def test_copy_chunk_redone_with_dedup_on_duplicate_key(dbs):
    """A row read twice (it moved to another chunk mid-copy) must not fail the copy."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0
    with psycopg.connect(src, autocommit=True) as c:
        row = c.execute("SELECT k, v FROM kv ORDER BY k LIMIT 1").fetchone()
    with psycopg.connect(dst, autocommit=True) as d:
        # Pretend an earlier chunk of kv already landed this row.
        d.execute("SET session_replication_role = replica")
        d.execute("INSERT INTO kv VALUES (%s, %s)", row)
        d.execute("CREATE TABLE IF NOT EXISTS _chmig.copy_chunks (unit text PRIMARY KEY, tbl text NOT NULL, "
                  "rows bigint, bytes bigint, dedup bool NOT NULL DEFAULT false, finished_at timestamptz NOT NULL DEFAULT now())")
        d.execute("INSERT INTO _chmig.copy_chunks (unit, tbl, rows, bytes) VALUES ('public.kv#elsewhere', 'public.kv', 1, 1)")
    assert run(*common, "copy") == 0
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT dedup FROM _chmig.copy_chunks WHERE unit = 'public.kv#0'").fetchone()[0] is True
    assert run(*common, "verify", "--checksum") == 1  # warnings only: sequences sync at cutover


def _after_first_chunk(monkeypatch, part, fn):
    """Run fn on the source right after the first chunk of `part` commits."""
    import chmig.copy as cp
    real, fired = cp._copy_once, []

    def wrapped(*a, **kw):
        out = real(*a, **kw)
        if a[2].part == part and not fired:
            fired.append(1)
            fn()
        return out
    monkeypatch.setattr(cp, "_copy_once", wrapped)


def _counts(url, q):
    with psycopg.connect(url, autocommit=True) as c:
        return c.execute(q).fetchall()


def test_rewrite_during_copy_redoes_the_table(dbs, monkeypatch):
    """VACUUM FULL between chunks moves rows into chunks already copied without
    queueing them; the copy must notice and copy that table again."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE rw (id int PRIMARY KEY, pad text)")
        c.execute("INSERT INTO rw SELECT g, repeat('x', 200) FROM generate_series(1, 2000) g")
    assert run(*common, "setup") == 0

    def rewrite():
        with psycopg.connect(src, autocommit=True) as c:
            c.execute("DELETE FROM rw WHERE id <= 1000")
            c.execute("VACUUM FULL rw")
    _after_first_chunk(monkeypatch, "public.rw", rewrite)
    assert run(*common, "copy", "--workers", "1", "--chunk-mb", "0.02") == 0
    assert run(*common, "sync", "--once") == 0
    q = "SELECT count(*), sum(id) FROM rw"
    assert _counts(dst, q) == _counts(src, q)


def test_unique_value_moving_between_chunks(dbs, monkeypatch):
    """A unique (non-constraint) value handed from a copied row to an uncopied
    one must not fail the copy or the index."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE u (id int PRIMARY KEY, email text, pad text)")
        c.execute("CREATE UNIQUE INDEX u_email ON u (email)")
        c.execute("INSERT INTO u SELECT g, 'e' || g, repeat('x', 200) FROM generate_series(1, 2000) g")
    assert run(*common, "setup") == 0

    def hand_over():
        with psycopg.connect(src, autocommit=True) as c, c.transaction():
            c.execute("UPDATE u SET email = 'gone' WHERE id = 1")
            c.execute("UPDATE u SET email = 'e1' WHERE id = 2000")
    _after_first_chunk(monkeypatch, "public.u", hand_over)
    assert run(*common, "copy", "--workers", "1", "--chunk-mb", "0.02") == 0
    assert run(*common, "sync", "--once") == 0
    q = "SELECT id, email FROM u WHERE id IN (1, 2000) ORDER BY 1"
    assert _counts(dst, q) == _counts(src, q) == [(1, "gone"), (2000, "e1")]


def test_preflight_blocks_legacy_inheritance(dbs):
    src, dst, _ = dbs
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE inh_parent (id int PRIMARY KEY, v int)")
        c.execute("CREATE TABLE inh_child (PRIMARY KEY (id)) INHERITS (inh_parent)")
    common = ["--source", src, "--target", dst]
    assert run(*common, "preflight") == 2
    assert run(*common, "--exclude-table", "public.inh_parent", "--exclude-table", "public.inh_child",
               "preflight") == 0


def test_freeze_covers_group_roles_and_public_and_revert_restores_them(dbs):
    """No role list: grants to a group role and to PUBLIC are frozen too, and revert restores them exactly."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    with psycopg.connect(SRC_ADMIN, autocommit=True) as a:
        a.execute("DO $$BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='app_writers') THEN "
                  "CREATE ROLE app_writers NOLOGIN; END IF; END$$")
        a.execute("DO $$BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='heroku_third') THEN "
                  "CREATE ROLE heroku_third LOGIN PASSWORD 'third'; END IF; END$$")
        a.execute("GRANT app_writers TO heroku_third")
    from psycopg.conninfo import conninfo_to_dict
    third = _with_db(src, conninfo_to_dict(src)["dbname"], "heroku_third", "third")
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    # Same entries in any order (a re-GRANT appends at the end of the ACL).
    acl = ("SELECT relname, (SELECT array_agg(a::text ORDER BY a::text) FROM unnest(relacl) a), "
           "(SELECT attacl::text FROM pg_attribute WHERE attrelid = c.oid AND attname = 'x') "
           "FROM pg_class c WHERE relname IN ('kv', 'scratch') ORDER BY 1")
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("GRANT USAGE ON SCHEMA public TO app_writers")
        c.execute("GRANT INSERT ON kv TO app_writers")
        c.execute("GRANT UPDATE ON scratch TO PUBLIC")
        c.execute("GRANT SELECT, UPDATE (x) ON scratch TO heroku_third")  # a column-level grant only
        before = c.execute(acl).fetchall()
    assert run(*common, "cutover") in (0, 1)
    with psycopg.connect(third, autocommit=True) as c:
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute("INSERT INTO kv VALUES ('third', NULL)")
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            c.execute("UPDATE scratch SET x = 0 WHERE id = 1")
    with psycopg.connect(other, autocommit=True) as c, pytest.raises(psycopg.errors.InsufficientPrivilege):
        c.execute("UPDATE scratch SET x = x WHERE id = 1")
    assert run(*common, "revert") == 0
    with psycopg.connect(src, autocommit=True) as c:
        assert c.execute(acl).fetchall() == before
    with psycopg.connect(third, autocommit=True) as c:
        c.execute("INSERT INTO kv VALUES ('third', NULL)")


def test_read_only_fence_cutover_and_revert(dbs):
    """The generic fence: database read-only for new sessions, app sessions ended."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    # A session of another role can't be ended without superuser: refuse, and lift the fence.
    other_app = psycopg.connect(other, autocommit=True)
    assert run(*common, "cutover", "--fence", "read-only") == 2
    other_app.execute("INSERT INTO scratch VALUES (3999, 4)")  # still writable
    other_app.close()

    app = psycopg.connect(src, autocommit=True)  # an app session (same role) open across the cutover
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO scratch VALUES (4000, 4)")  # queued before the fence
    assert run(*common, "cutover", "--fence", "read-only") in (0, 1)  # 1 = warnings only
    with pytest.raises(psycopg.OperationalError):
        app.execute("SELECT 1")  # ended by the fence
    for url in (src, other):
        with psycopg.connect(url, autocommit=True) as c, pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
            c.execute("INSERT INTO scratch VALUES (4001, 4)")
    assert (4000, 4) in _scratch(dst)
    assert run(*common, "revert") == 0
    with psycopg.connect(other, autocommit=True) as c:
        c.execute("INSERT INTO scratch VALUES (4002, 4)")


def test_cutover_waits_for_other_roles_writers(dbs):
    """A transaction of another role that wrote before the freeze and commits
    after it must still reach the target. Its xact_start is hidden from us."""
    import threading
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    w = psycopg.connect(other)
    w.execute("UPDATE kv SET v = '\\xbb' WHERE k = 'k1'")  # wrote, not committed
    threading.Timer(2.0, w.commit).start()
    assert run(*common, "cutover") in (0, 1)
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT v FROM kv WHERE k = 'k1'").fetchone()[0] == b"\xbb"
    w.close()
    assert run(*common, "revert") == 0


def _applier(src, dst):
    from chmig.apply import Applier
    from chmig.catalog import discover
    with psycopg.connect(src, autocommit=True) as c:
        tables = discover(c)
    return Applier(src, dst, tables, replica_role=True), {t.fqn: t for t in tables}


def _scratch(url):
    with psycopg.connect(url, autocommit=True) as c:
        return sorted(c.execute("SELECT id, x FROM scratch").fetchall())


def test_truncate_committed_after_probe_is_applied_first(dbs):
    """A TRUNCATE landing between the round's probe and its snapshot must be
    applied in that round, before the keys written after it."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("TRUNCATE scratch")
        c.execute("INSERT INTO scratch VALUES (1000, 1)")
    ap, by_name = _applier(src, dst)
    real = ap._pending
    ap._pending = lambda: real() - {0}  # the probe ran just before the TRUNCATE committed
    ap.round()
    ap._pending = real
    ap.drain(until_empty=True)
    assert _scratch(dst) == _scratch(src) == [(1000, 1)]
    ap.close()


def test_lock_timeout_does_not_end_drain(dbs):
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO scratch VALUES (2000, 2)")
    ap, _ = _applier(src, dst)
    holder = psycopg.connect(src)
    holder.execute("LOCK TABLE scratch IN ACCESS EXCLUSIVE MODE")  # like a long TRUNCATE or DDL
    import threading
    threading.Timer(3.0, holder.rollback).start()
    assert ap.drain() >= 1  # waits out the lock instead of reporting an empty queue
    assert (2000, 2) in _scratch(dst)
    holder.close()
    ap.close()


def test_blocked_round_resets_empty_streak(dbs):
    """until_empty needs two consecutive empty rounds; a lock timeout between
    them must not count as one."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    ap, _ = _applier(src, dst)
    real = ap._round
    script = iter(["empty", "blocked", "empty_then_write"])

    def fake(check=None, all_keys=False):
        step = next(script, "empty")
        if step == "blocked":
            ap.blocked = True
            return 0
        n = real()
        if step == "empty_then_write":  # commits just after this round's probe
            with psycopg.connect(src, autocommit=True) as c:
                c.execute("INSERT INTO scratch VALUES (3000, 3)")
        return n
    ap._round = fake
    ap.drain(until_empty=True)
    assert (3000, 3) in _scratch(dst)
    ap.close()


def _wait(pred, timeout=60, step=0.3):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return True
        time.sleep(step)
    return False


def test_worker_survives_restart_and_concurrent_cutover(dbs):
    """`chmig run` as a Heroku worker: auto-setup, copy, sync, a restart in the
    middle, and a one-off `cutover` racing the live worker for the queue."""
    import chmig.cli as cli

    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]

    def phase():
        try:
            with psycopg.connect(dst, autocommit=True) as d:
                r = d.execute("SELECT v #>> '{}' FROM _chmig.state WHERE k = 'phase'").fetchone()
                return r[0] if r else None
        except psycopg.errors.UndefinedTable:
            return None

    def start_worker():
        cli.STOP.clear()
        t = threading.Thread(target=run, args=(*common, "run", "--auto-setup", "--workers", "2"), daemon=True)
        t.start()
        return t

    w = start_worker()
    assert _wait(lambda: phase() == "replicating", 90), phase()
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("UPDATE orders SET qty = qty + 1 WHERE id <= 500")
        c.execute("DELETE FROM kv WHERE k LIKE 'k1%'")

    def queue_empty():
        with psycopg.connect(src, autocommit=True) as c:
            return all(c.execute(f"SELECT NOT EXISTS (SELECT 1 FROM _chmig.{d})").fetchone()[0]
                       for (d,) in c.execute("SELECT 'd_' || relid FROM _chmig.tables").fetchall())

    assert _wait(queue_empty, 60)

    # Dyno restart: stop the worker, write while it is down, start it again.
    cli.STOP.set()
    w.join(30)
    assert not w.is_alive()
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO scratch SELECT g, g FROM generate_series(5001, 5100) g")
    w = start_worker()
    assert _wait(queue_empty, 60)

    # A setup re-run after the fact must be a no-op: no schema-copy failure,
    # no phase rewind, and no new table silently added to capture.
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE added_late (id int PRIMARY KEY)")
    assert run(*common, "setup") == 0
    assert phase() == "replicating"
    with psycopg.connect(src, autocommit=True) as c:
        assert c.execute("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'added_late'::regclass").fetchone()[0] == 0
        c.execute("DROP TABLE added_late")

    # Keep writing while a one-off cutover runs next to the live worker.
    writer = Writer(src, src)
    writer.start()
    time.sleep(2)
    writer.stop.set()
    writer.join()
    assert writer.error is None, writer.error
    assert run(*common, "cutover", "--checksum") == 0
    cli.STOP.set()
    w.join(30)
    assert run(*common, "cleanup", "--target-too") == 0


def test_exact_verify_while_writes_continue(dbs):
    """verify is exact under live writes, and still catches a real difference."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0
    w = Writer(src, other)
    w.start()
    try:
        assert run(*common, "copy") == 0
        for _ in range(3):
            assert run(*common, "verify") == 1  # rows exact; only sequences lag until cutover
    finally:
        w.stop.set()
        w.join()
    assert w.error is None, w.error
    assert w.ops > 0
    with psycopg.connect(dst, autocommit=True) as d:
        d.execute("SET session_replication_role = replica")
        d.execute("UPDATE orders SET qty = qty + 1 WHERE id = (SELECT min(id) FROM orders)")
    assert run(*common, "verify") == 2
    assert run(*common, "verify", "--static", "--checksum") == 2


def _corrupt_pk(src):
    """Reproduce a corrupt primary key: a second heap row with an existing key that the index never saw."""
    from psycopg.conninfo import conninfo_to_dict
    admin = _with_db(SRC_ADMIN, conninfo_to_dict(src)["dbname"])
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE pk_t (id int PRIMARY KEY, v text)")
        c.execute("INSERT INTO pk_t SELECT g, 'v' || g FROM generate_series(1, 100) g")
    with psycopg.connect(admin, autocommit=True) as a:
        a.execute("UPDATE pg_index SET indisready = false, indisvalid = false WHERE indexrelid = 'pk_t_pkey'::regclass")
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO pk_t VALUES (5, 'duplicate')")
    with psycopg.connect(admin, autocommit=True) as a:
        a.execute("UPDATE pg_index SET indisready = true, indisvalid = true WHERE indexrelid = 'pk_t_pkey'::regclass")
    return admin


def test_corrupt_primary_key_is_detected(dbs):
    src, dst, _ = dbs
    admin = _corrupt_pk(src)
    common = ["--source", src, "--target", dst]
    # The app role cannot create amcheck, so this is the heap duplicate scan.
    assert run(*common, "check-keys") == 3
    # As superuser amcheck runs too (and is dropped again afterwards).
    from chmig.catalog import discover
    from chmig.keycheck import check_keys
    with psycopg.connect(admin, autocommit=True) as a:
        tables = [t for t in discover(a) if t.name == "pk_t"]
    problems = check_keys(admin, tables)
    assert any("pk_t_pkey is corrupt" in p for p in problems), problems
    with psycopg.connect(admin, autocommit=True) as a:
        assert a.execute("SELECT count(*) FROM pg_extension WHERE extname = 'amcheck'").fetchone()[0] == 0
    # setup refuses and installs nothing on the source.
    assert run(*common, "setup") == 3
    with psycopg.connect(src, autocommit=True) as c:
        assert c.execute("SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'chmig%'").fetchone()[0] == 0
    # Forced through, the copy keeps one of the two rows, and verify reports the table.
    assert run(*common, "setup", "--skip-key-check") == 0
    assert run(*common, "copy") == 0
    assert run(*common, "verify") == 2
    assert run(*common, "verify", "--static") == 2


def test_consistent_snapshot_copy_fails_on_duplicate_key(dbs):
    src, dst, _ = dbs
    _corrupt_pk(src)
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup", "--skip-key-check") == 0
    assert run(*common, "copy", "--consistent-snapshot") == 3


def test_missing_index_entry_found_without_amcheck(dbs):
    """A heap row the key index never saw, with no duplicate key: amcheck-free path must still catch it."""
    src, dst, _ = dbs
    from psycopg.conninfo import conninfo_to_dict
    admin = _with_db(SRC_ADMIN, conninfo_to_dict(src)["dbname"])
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE pk_m (id int PRIMARY KEY, v text)")
        c.execute("INSERT INTO pk_m SELECT g, 'v' FROM generate_series(1, 100) g")
    with psycopg.connect(admin, autocommit=True) as a:
        a.execute("UPDATE pg_index SET indisready = false, indisvalid = false WHERE indexrelid = 'pk_m_pkey'::regclass")
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO pk_m VALUES (1000, 'unindexed')")
    with psycopg.connect(admin, autocommit=True) as a:
        a.execute("UPDATE pg_index SET indisready = true, indisvalid = true WHERE indexrelid = 'pk_m_pkey'::regclass")
    assert run("--source", src, "--target", dst, "check-keys", "--no-amcheck") == 3


def test_duplicate_key_after_setup_is_caught_by_verify(dbs):
    """Corruption that appears after setup: apply keeps one of the rows, and verify reports the table."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    from psycopg.conninfo import conninfo_to_dict
    admin = _with_db(SRC_ADMIN, conninfo_to_dict(src)["dbname"])
    with psycopg.connect(src, autocommit=True) as c:
        k = c.execute("SELECT min(id) FROM customers").fetchone()[0]
    with psycopg.connect(admin, autocommit=True) as a:
        a.execute("UPDATE pg_index SET indisready = false, indisvalid = false WHERE indexrelid = 'customers_pkey'::regclass")
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO customers (id, email, name) VALUES (%s, 'dup@example.com', 'dup')", (k,))
    with psycopg.connect(admin, autocommit=True) as a:
        a.execute("UPDATE pg_index SET indisready = true, indisvalid = true WHERE indexrelid = 'customers_pkey'::regclass")
    assert run(*common, "sync", "--once") == 0
    assert run(*common, "verify") == 2
    assert run(*common, "check-keys") == 3


def test_exact_verify_timeout_keeps_other_results_and_fails(dbs, monkeypatch, caplog):
    """A table that times out must not hide another table's mismatch, and is a failure, not a warning."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(dst, autocommit=True) as d:
        d.execute("SET session_replication_role = replica")
        d.execute("UPDATE orders SET qty = qty + 1 WHERE id = (SELECT min(id) FROM orders)")
    from chmig import verify as v
    real = v._hash_sql

    def slow(t):
        q = real(t)
        if t.name == "customers":  # hashed before orders? order does not matter: both must be reported
            return psycopg.sql.SQL("SELECT * FROM ({}) x CROSS JOIN LATERAL (SELECT pg_sleep(3)) y").format(q)
        return q
    monkeypatch.setattr(v, "_hash_sql", slow)
    assert run(*common, "verify", "--timeout", "1") == 2
    text = caplog.text
    assert "TIMEOUT  public.customers" in text
    assert "MISMATCH public.orders" in text


def test_index_vs_heap_uses_the_key_index(dbs):
    """With a second btree on the same column, the count must still come through the primary key."""
    src, dst, _ = dbs
    from chmig.catalog import discover
    from chmig.keycheck import index_vs_heap
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE pk_two (id int PRIMARY KEY, v text)")
        c.execute("CREATE INDEX pk_two_id_v ON pk_two (id, v)")
        c.execute("INSERT INTO pk_two SELECT g, 'v' FROM generate_series(1, 1000) g")
        c.execute("ANALYZE pk_two")
        t = [x for x in discover(c) if x.name == "pk_two"][0]
        res = index_vs_heap(c, t)
    assert len(res) == 1 and res[0][1] == 1000 and res[0][2] in (1000, None), res


def test_exact_round_applies_backlog_larger_than_batch_in_slices(dbs):
    """The verify round takes every queued key, in batch-sized slices within one snapshot."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("UPDATE customers SET name = name || '!' WHERE id <= 500")
    ap, by = _applier(src, dst)
    ap.batch = 37  # many slices
    seen = {}
    try:
        ap.round(check=lambda s, d: seen.update(
            q=s.execute(f"SELECT count(*) FROM {by['public.customers'].delta_ident.as_string(s)}").fetchone()[0]))
    finally:
        ap.close()
    assert seen["q"] == 0  # the whole backlog was taken inside the round
    assert run(*common, "verify", "--static", "--checksum") in (0, 1)


def test_exact_round_slices_handle_a_unique_value_moving_between_rows(dbs):
    """Two customers swap emails; in 1-key slices the round must still apply both together."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src) as c:
        a, b = [r[0] for r in c.execute("SELECT id FROM customers ORDER BY id LIMIT 2")]
        ea, eb = [c.execute("SELECT email FROM customers WHERE id = %s", (i,)).fetchone()[0] for i in (a, b)]
        c.execute("UPDATE customers SET email = 'tmp-swap' WHERE id = %s", (a,))
        c.execute("UPDATE customers SET email = %s WHERE id = %s", (ea, b))
        c.execute("UPDATE customers SET email = %s WHERE id = %s", (eb, a))
    ap, _ = _applier(src, dst)
    ap.batch = 1
    try:
        assert ap.round(check=lambda s, d: None) >= 2
    finally:
        ap.close()
    assert run(*common, "verify", "--static", "--checksum") in (0, 1)


def test_partitioned_insert_queues_no_null_key(dbs):
    src, dst, _ = dbs
    assert run("--source", src, "--target", dst, "setup") == 0
    from chmig.catalog import discover
    with psycopg.connect(src, autocommit=True) as c:
        t = [x for x in discover(c) if x.name == "events"][0]
        c.execute("INSERT INTO events VALUES (999001, DATE '2026-03-01', 'x')")
        assert c.execute(f"SELECT count(*) FROM {t.delta_ident.as_string(c)} WHERE id IS NULL").fetchone()[0] == 0


def test_drain_once_empties_a_queue_of_hot_keys(dbs):
    """Many changes to few rows: each batch dedupes below the batch size, and drain must not stop early."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        for _ in range(30):
            c.execute("UPDATE customers SET name = name WHERE id <= 5")  # 150 queued rows, 5 keys
        c.execute("UPDATE customers SET name = name WHERE id > 5")
    ap, by = _applier(src, dst)
    ap.batch = 20  # each batch: 20 rows, at most 20 but often fewer distinct keys
    try:
        ap.drain()
        with psycopg.connect(src, autocommit=True) as c:
            left = c.execute(f"SELECT count(*) FROM {by['public.customers'].delta_ident.as_string(c)}").fetchone()[0]
    finally:
        ap.close()
    assert left == 0


def test_pending_marks_capped_counts_as_lower_bounds(dbs):
    """A hot key can fill the capped sample, so a capped count must say it is a lower bound."""
    src, dst, _ = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    from chmig import capture
    ap, by = _applier(src, dst)
    ap.close()
    t = by["public.customers"]
    with psycopg.connect(src, autocommit=True) as c:
        for _ in range(10):
            c.execute("UPDATE customers SET name = name WHERE id = 1")
        assert capture.pending(c, [t], cap=1000)[t.fqn] == (10, 1, False)
        assert capture.pending(c, [t], cap=5)[t.fqn][2] is True


def test_failed_cutover_after_the_freeze_restores_writes(dbs):
    """A transaction left open across the freeze times the cutover out: the source must not stay frozen."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    hung = psycopg.connect(src)  # same role, so its xact_start is visible
    hung.execute("SELECT 1")  # open transaction, idle
    try:
        assert run(*common, "cutover", "--wait-timeout", "2") == 2
    finally:
        hung.close()
    with psycopg.connect(other, autocommit=True) as c:
        c.execute("UPDATE kv SET v = NULL WHERE k = 'k1'")  # writable again
    with psycopg.connect(src, autocommit=True) as c:
        assert c.execute("SELECT count(*) FROM _chmig.revoked").fetchone()[0] == 0
    assert run(*common, "cutover") in (0, 1)


def test_drain_resolves_a_unique_value_moved_across_batches(dbs):
    """Row A gives up a unique value and row B takes it, with B's key queued before A's
    and a batch of 1: B's batch alone collides on the target. Cutover's drain must land it."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("UPDATE customers SET name = name WHERE id = 2")  # queue B first
        with c.transaction():
            c.execute("UPDATE customers SET email = 'moved@x.io' WHERE id = 1")
            c.execute("UPDATE customers SET email = 'c1@x.io' WHERE id = 2")
    ap, _ = _applier(src, dst)
    ap.batch = 1
    try:
        ap.drain(until_empty=True)
    finally:
        ap.close()
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT id, email FROM customers WHERE id IN (1, 2) ORDER BY 1").fetchall() == \
            [(1, "moved@x.io"), (2, "c1@x.io")]


def test_cutover_syncs_sequences_no_table_uses(dbs):
    """A sequence in a schema with no migrated table, used only by app code, is synced too."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE SCHEMA counters; CREATE SEQUENCE counters.ticket_no")
    from psycopg.conninfo import conninfo_to_dict
    with psycopg.connect(_with_db(SRC_ADMIN, conninfo_to_dict(src)["dbname"]), autocommit=True) as a:
        a.execute("CREATE SCHEMA ops; CREATE SEQUENCE ops.hidden_no")  # this role can't read it: skipped
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("SELECT nextval('counters.ticket_no') FROM generate_series(1, 42)")
    assert run(*common, "cutover") in (0, 1)
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT last_value FROM counters.ticket_no").fetchone()[0] == 42


@pytest.mark.parametrize("copy_mode", [["--chunk-mb", "0.02"], ["--consistent-snapshot"]],
                         ids=["tiny-chunks", "consistent-snapshot"])
def test_copy_fails_instead_of_dropping_a_row_a_target_unique_index_rejects(dbs, caplog, copy_mode):
    """A unique index that rejects a source row on the target only (another
    collation, a corrupt source index; here an index only the target has) must
    fail the copy, not let dedup drop the row."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO scratch VALUES (2001, 1)")  # x = 1 twice: fine on the source
    assert run(*common, "setup") == 0
    with psycopg.connect(dst, autocommit=True) as d:
        d.execute("CREATE UNIQUE INDEX scratch_x ON scratch (x)")
    caplog.clear()
    assert run(*common, "copy", *copy_mode) != 0
    assert "not the key" in caplog.text or "would be lost" in caplog.text
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT status FROM _chmig.copy_progress WHERE tbl = 'public.scratch'").fetchone()[0] \
            != "done"


def test_copy_dedup_keeps_going_when_the_skipped_row_is_queued(dbs):
    """A row skipped on a unique index other than the key is fine when its key
    is queued (its value moved while the copy ran): sync writes it later."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0
    with psycopg.connect(dst, autocommit=True) as d:
        d.execute("CREATE UNIQUE INDEX scratch_x ON scratch (x)")
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("UPDATE scratch SET x = 8 WHERE id IN (7, 8)")  # both queued; x = 8 twice for now
    assert run(*common, "copy", "--chunk-mb", "0.02") == 0
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT count(*) FROM scratch WHERE id IN (7, 8)").fetchone()[0] == 1
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("UPDATE scratch SET x = 7 WHERE id = 7")  # the value moves back
    assert run(*common, "sync", "--once") == 0
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT id, x FROM scratch WHERE id IN (7, 8) ORDER BY 1").fetchall() == [(7, 7), (8, 8)]


def test_check_keys_finds_duplicates_in_other_unique_indexes(dbs):
    """Without amcheck's checkunique, the heap scan covers every unique index, not only the key."""
    from psycopg.conninfo import conninfo_to_dict
    from chmig.catalog import discover
    from chmig.keycheck import check_keys
    src, dst, other = dbs
    with psycopg.connect(src, autocommit=True) as c:
        tables = [t for t in discover(c, None, None) if t.fqn == "public.customers"]
    # Corrupt the unique index on email: stop maintaining it, insert a duplicate, turn it back on
    # (a catalog edit, so as superuser). The index now misses the second row.
    with psycopg.connect(_with_db(SRC_ADMIN, conninfo_to_dict(src)["dbname"]), autocommit=True) as a:
        ready = "UPDATE pg_index SET indisready = %s WHERE indexrelid = 'customers_email_key'::regclass"
        a.execute(ready, (False,))
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO customers (email, name) VALUES ('c1@x.io', 'twin')")
    with psycopg.connect(_with_db(SRC_ADMIN, conninfo_to_dict(src)["dbname"]), autocommit=True) as a:
        a.execute(ready, (True,))
    problems = check_keys(src, tables, use_amcheck=False)
    assert any("customers_email_key" in p and "c1@x.io" in p for p in problems), problems


def test_schema_scoped_cutover_syncs_sequences_tables_use_in_other_schemas(dbs, caplog):
    """With --schema public, a default that draws from ids.gid still gets its
    sequence synced and verified; verify also tells 1|t from 1|f."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst, "--schema", "public"]
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE SCHEMA ids; CREATE SEQUENCE ids.gid START 5000;"
                  "CREATE TABLE t2 (id bigint PRIMARY KEY DEFAULT nextval('ids.gid'), v int)")
    with psycopg.connect(dst, autocommit=True) as d:  # the dump of public needs it there
        d.execute("CREATE SCHEMA ids; CREATE SEQUENCE ids.gid START 5000")
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO t2 (v) VALUES (1)")  # ids.gid: 5000|t, target still 5000|f
    assert run(*common, "sync", "--once") == 0
    caplog.clear()
    assert run(*common, "verify", "--static") == 1
    assert "SEQUENCE ids.gid target=5000 (not called) behind source=5000" in caplog.text
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO t2 (v) SELECT g FROM generate_series(1, 99) g")
    assert run(*common, "cutover") in (0, 1)
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT last_value, is_called FROM ids.gid").fetchone() == (5099, True)
        d.execute("INSERT INTO t2 (v) VALUES (0)")  # no duplicate key on the target's first insert
    caplog.clear()
    run(*common, "verify", "--static")
    assert "SEQUENCE ids.gid" not in caplog.text


def test_app_triggers_do_not_fire_twice_on_the_target(dbs):
    """An ALWAYS trigger (fires even under session_replication_role=replica) and an
    ordinary one: neither may fire on the target during copy or sync, and both come
    back in their original mode at cutover. One already disabled stays disabled."""
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("""
            CREATE TABLE audit (id bigserial PRIMARY KEY, what text);
            CREATE FUNCTION bump() RETURNS trigger LANGUAGE plpgsql AS $$
              BEGIN NEW.x := NEW.x + 1000; RETURN NEW; END $$;
            CREATE FUNCTION log_it() RETURNS trigger LANGUAGE plpgsql AS $$
              BEGIN INSERT INTO audit(what) VALUES (TG_OP); RETURN NULL; END $$;
            CREATE TRIGGER scratch_bump BEFORE INSERT OR UPDATE ON scratch FOR EACH ROW EXECUTE FUNCTION bump();
            ALTER TABLE scratch ENABLE ALWAYS TRIGGER scratch_bump;
            CREATE TRIGGER scratch_log AFTER INSERT ON scratch FOR EACH ROW EXECUTE FUNCTION log_it();
            CREATE TRIGGER scratch_off AFTER DELETE ON scratch FOR EACH ROW EXECUTE FUNCTION log_it();
            ALTER TABLE scratch DISABLE TRIGGER scratch_off;
        """)
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("INSERT INTO scratch VALUES (5000, 1)")  # source trigger makes x = 1001
        c.execute("UPDATE scratch SET x = 7 WHERE id = 1")  # x = 1007
    assert run(*common, "sync", "--once") == 0
    with psycopg.connect(src, autocommit=True) as s, psycopg.connect(dst, autocommit=True) as d:
        q = "SELECT id, x FROM scratch WHERE id IN (1, 2, 5000) ORDER BY 1"
        assert d.execute(q).fetchall() == s.execute(q).fetchall() == [(1, 1007), (2, 2), (5000, 1001)]
        assert d.execute("SELECT count(*) FROM audit").fetchone()[0] == \
            s.execute("SELECT count(*) FROM audit").fetchone()[0]
    assert run(*common, "cutover") in (0, 1)
    modes = "SELECT tgname, tgenabled FROM pg_trigger WHERE tgrelid = 'scratch'::regclass AND NOT tgisinternal AND tgname NOT LIKE 'chmig%' ORDER BY 1"
    with psycopg.connect(src, autocommit=True) as s, psycopg.connect(dst, autocommit=True) as d:
        assert d.execute(modes).fetchall() == s.execute(modes).fetchall() == \
            [("scratch_bump", "A"), ("scratch_log", "O"), ("scratch_off", "D")]
    assert run(*common, "setup") == 0  # a re-run after cutover leaves the live triggers alone
    with psycopg.connect(dst, autocommit=True) as d:
        assert {r[1] for r in d.execute(modes).fetchall()} == {"A", "O", "D"}
    assert run(*common, "revert") == 0  # sync resumes, so they are off again
    with psycopg.connect(dst, autocommit=True) as d:
        assert {r[1] for r in d.execute(modes).fetchall()} == {"D"}
    assert run(*common, "cleanup", "--target-too") == 0  # abandoned: back as they were
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute(modes).fetchall() == [("scratch_bump", "A"), ("scratch_log", "O"), ("scratch_off", "D")]


def test_preflight_flags_risky_schema_features(dbs, monkeypatch, caplog):
    """Pressure-test checks: many tables, deferrable keys, NOT VALID checks, BEFORE UPDATE triggers,
    role settings. CONFIRM items stop setup unless accepted by code."""
    import logging
    from chmig import preflight as pf
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("""
            CREATE TABLE seats (id int PRIMARY KEY, code text UNIQUE DEFERRABLE INITIALLY DEFERRED);
            ALTER TABLE scratch ADD CONSTRAINT x_small CHECK (x < 10) NOT VALID;
            CREATE FUNCTION touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$;
            CREATE TRIGGER kv_touch BEFORE UPDATE ON kv FOR EACH ROW EXECUTE FUNCTION touch();
        """)
    with psycopg.connect(SRC_ADMIN, autocommit=True) as a:
        a.execute("ALTER ROLE heroku_other SET DateStyle = 'SQL, DMY'")
    try:
        caplog.set_level(logging.INFO, logger="chmig")
        assert run(*common, "preflight") == 2
        log_text = caplog.text
        assert "--accept deferrable-constraints" in log_text and "seats" in log_text
        assert "NOT VALID" in log_text and "x_small" in log_text
        assert "kv_touch" in log_text
        assert "heroku_other: DateStyle=SQL, DMY" in log_text
        assert run(*common, "--accept", "deferrable-constraints", "preflight") == 0
        monkeypatch.setattr(pf, "MANY_TABLES", 5)
        caplog.clear()
        assert run(*common, "--accept", "deferrable-constraints", "preflight") == 2
        assert "--accept many-tables" in caplog.text
        assert run(*common, "--accept", "deferrable-constraints,many-tables", "preflight") == 0
    finally:
        with psycopg.connect(SRC_ADMIN, autocommit=True) as a:
            a.execute("ALTER ROLE heroku_other RESET DateStyle")


def test_per_database_text_settings_do_not_change_data_in_transit(dbs):
    """A DMY DateStyle and a short extra_float_digits on the source database, and
    another DateStyle on the target, must not change dates or floats on the way."""
    from psycopg.conninfo import conninfo_to_dict
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    name = conninfo_to_dict(src)["dbname"]
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE readings (id int PRIMARY KEY, day date, v float8)")
        c.execute("INSERT INTO readings SELECT g, DATE '2026-01-13' + g, 1.0 / (g + 3) FROM generate_series(1, 200) g")
    with psycopg.connect(SRC_ADMIN, autocommit=True) as a:
        a.execute(f"ALTER DATABASE {name} SET DateStyle = 'SQL, DMY'")
        a.execute(f"ALTER DATABASE {name} SET extra_float_digits = -3")
    with psycopg.connect(DST_ADMIN, autocommit=True) as a:
        a.execute(f"ALTER DATABASE {name} SET DateStyle = 'SQL, MDY'")
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("UPDATE readings SET day = DATE '2026-03-04', v = 2.0 / 3 WHERE id = 1")
    assert run(*common, "sync", "--once") == 0
    q = "SELECT id, day, v FROM readings ORDER BY 1"
    with psycopg.connect(src, autocommit=True) as s, psycopg.connect(dst, autocommit=True) as d:
        s.execute("SET extra_float_digits = 3")  # this test session reads exact values too
        assert d.execute(q).fetchall() == s.execute(q).fetchall()
    assert run(*common, "verify", "--checksum") in (0, 1)  # 1: sequences not synced before cutover


def test_cutover_refuses_while_a_deferred_index_is_missing(dbs):
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(dst, autocommit=True) as d:
        d.execute("DROP INDEX orders_customer_idx")
        d.execute("UPDATE _chmig.deferred_indexes SET status = 'failed', error = 'boom' "
                  "WHERE name = 'orders_customer_idx'")
    assert run(*common, "cutover") == 2
    with psycopg.connect(other, autocommit=True) as c:
        c.execute("UPDATE kv SET v = NULL WHERE k = 'k1'")  # never frozen
    assert run(*common, "rebuild-indexes") == 0
    assert run(*common, "cutover") in (0, 1)


def test_extension_key_types_are_schema_qualified(dbs):
    """Heroku puts extensions in heroku_ext and puts that schema on the search_path. A key of an
    extension type must still resolve on the target's batch tables."""
    from psycopg.conninfo import conninfo_to_dict
    src, dst, other = dbs
    common = ["--source", src, "--target", dst]
    name = conninfo_to_dict(src)["dbname"]
    with psycopg.connect(_with_db(SRC_ADMIN, name), autocommit=True) as a:
        a.execute("CREATE SCHEMA heroku_ext; CREATE EXTENSION citext SCHEMA heroku_ext; "
                  "GRANT USAGE ON SCHEMA heroku_ext TO PUBLIC")
        a.execute(f"ALTER DATABASE {name} SET search_path = '$user', public, heroku_ext")
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("CREATE TABLE handles (h citext PRIMARY KEY, n int)")
        c.execute("INSERT INTO handles SELECT 'User' || g, g FROM generate_series(1, 50) g")
    assert run(*common, "setup") == 0 and run(*common, "copy") == 0
    with psycopg.connect(src, autocommit=True) as c:
        c.execute("UPDATE handles SET n = -1 WHERE h = 'user7'")
    assert run(*common, "sync", "--once") == 0
    with psycopg.connect(dst, autocommit=True) as d:
        assert d.execute("SELECT n FROM handles WHERE h::text = 'User7'").fetchone()[0] == -1
