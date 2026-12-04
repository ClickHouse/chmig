"""Measure write overhead of chmig capture triggers vs no triggers vs a
Bucardo-style row-level trigger, on the same Postgres server.

usage: python bench/trigger_overhead.py ADMIN_URL [--pgbench PATH] [--scale 20] [--seconds 30] [--clients 8]
ADMIN_URL must be able to CREATE DATABASE. Creates and drops chmig_bench_*.
"""
import argparse
import subprocess
import time

import psycopg
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from chmig.capture import install
from chmig.catalog import discover

ROW_TRIGGER = """
CREATE SCHEMA rowtrg;
CREATE TABLE rowtrg.delta_{t} (k {ty});
CREATE FUNCTION rowtrg.f_{t}() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN INSERT INTO rowtrg.delta_{t} VALUES (OLD.{k});
  ELSE INSERT INTO rowtrg.delta_{t} VALUES (NEW.{k}); END IF;
  RETURN NULL;
END $$;
CREATE TRIGGER r AFTER INSERT OR UPDATE OR DELETE ON {t} FOR EACH ROW EXECUTE FUNCTION rowtrg.f_{t}();
"""


def db_url(admin, name):
    d = conninfo_to_dict(admin)
    d["dbname"] = name
    return make_conninfo(**d)


def pgbench(args, url, *extra):
    out = subprocess.run([args.pgbench, *extra, url], capture_output=True, text=True, check=True).stdout
    tps = [l for l in out.splitlines() if l.startswith("tps")]
    lat = [l for l in out.splitlines() if "latency average" in l]
    return float(tps[0].split()[2]), float(lat[0].split()[3])


def bulk(url):
    with psycopg.connect(url, autocommit=True) as c:
        t = time.time(); c.execute("UPDATE pgbench_accounts SET abalance = abalance + 1 WHERE aid <= 500000"); u = time.time() - t
        t = time.time(); c.execute("INSERT INTO pgbench_history SELECT 1, 1, g, 1, now(), NULL FROM generate_series(1, 500000) g"); i = time.time() - t
        t = time.time(); c.execute("DELETE FROM pgbench_history"); d = time.time() - t
    return u, i, d


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("admin")
    ap.add_argument("--pgbench", default="pgbench")
    ap.add_argument("--scale", type=int, default=20)
    ap.add_argument("--seconds", type=int, default=30)
    ap.add_argument("--clients", type=int, default=8)
    args = ap.parse_args()
    results = {}
    for mode in ("none", "row", "chmig"):
        name = f"chmig_bench_{mode}"
        with psycopg.connect(args.admin, autocommit=True) as a:
            a.execute(f"DROP DATABASE IF EXISTS {name}")
            a.execute(f"CREATE DATABASE {name}")
        url = db_url(args.admin, name)
        subprocess.run([args.pgbench, "-i", "-q", "-s", str(args.scale), "--foreign-keys", url],
                       check=True, capture_output=True)
        with psycopg.connect(url, autocommit=True) as c:
            # pgbench_history has no key; give it one so it can be captured.
            c.execute("ALTER TABLE pgbench_history ADD COLUMN hid bigserial PRIMARY KEY")
            if mode == "row":
                for t, k, ty in (("pgbench_accounts", "aid", "int"), ("pgbench_branches", "bid", "int"),
                                 ("pgbench_tellers", "tid", "int"), ("pgbench_history", "hid", "bigint")):
                    c.execute(ROW_TRIGGER.replace("CREATE SCHEMA rowtrg;", "CREATE SCHEMA IF NOT EXISTS rowtrg;")
                              .format(t=t, k=k, ty=ty))
            elif mode == "chmig":
                install(url, discover(c))
            c.execute("VACUUM ANALYZE")
        tps, lat = pgbench(args, url, "-n", "-c", str(args.clients), "-j", str(args.clients), "-T", str(args.seconds))
        u, i, d = bulk(url)
        results[mode] = (tps, lat, u, i, d)
        with psycopg.connect(args.admin, autocommit=True) as a:
            a.execute(f"DROP DATABASE {name} WITH (FORCE)")
    base = results["none"]
    print(f"{'mode':8} {'tpcb tps':>9} {'lat ms':>7} {'bulk upd 500k s':>16} {'bulk ins 500k s':>16} {'bulk del 500k s':>16}")
    for mode, (tps, lat, u, i, d) in results.items():
        print(f"{mode:8} {tps:9.0f} {lat:7.2f} {u:9.2f} ({u / base[2]:4.1f}x) {i:9.2f} ({i / base[3]:4.1f}x) {d:9.2f} ({d / base[4]:4.1f}x)"
              f"   tps {100 * (tps / base[0] - 1):+.0f}%")


if __name__ == "__main__":
    main()
