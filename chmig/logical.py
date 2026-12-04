"""Native logical replication path for sources that allow it (Heroku Postgres
Advanced exposes publications to a `publisher` role). No triggers on the source.

Heroku side, done with the Heroku CLI (the migrator cannot do it):
    heroku data:pg:logical-replication:publishing:enable DATABASE -a APP
    heroku data:pg:logical-replication:publications:create DATABASE --name chmig --all-schemas -a APP
    heroku data:pg:credentials:url DATABASE -n publisher -a APP
"""
from __future__ import annotations

import logging
import time

import psycopg
from psycopg import sql

log = logging.getLogger("chmig")

SUB = "chmig_sub"


def subscribe(publisher_url: str, dst_url: str, publication: str) -> None:
    conninfo = psycopg.conninfo.make_conninfo(publisher_url)
    if "sslmode" not in conninfo:
        conninfo += " sslmode=require"
    with psycopg.connect(dst_url, autocommit=True) as dst:
        dst.execute(sql.SQL("CREATE SUBSCRIPTION {} CONNECTION {} PUBLICATION {} WITH (copy_data = true)").format(
            sql.Identifier(SUB), sql.Literal(conninfo), sql.Identifier(publication)))
    log.info("subscription %s created; initial table sync has started on the target", SUB)


def status(dst) -> dict:
    states = dict(dst.execute(
        "SELECT srsubstate, count(*) FROM pg_subscription_rel r JOIN pg_subscription s ON s.oid = r.srsubid "
        "WHERE s.subname = %s GROUP BY 1", (SUB,)).fetchall())
    row = dst.execute("SELECT received_lsn::text, latest_end_lsn::text, last_msg_receipt_time "
                      "FROM pg_stat_subscription WHERE subname = %s AND relid IS NULL", (SUB,)).fetchone()
    names = {"i": "init", "d": "copying", "f": "finished copy", "s": "synced", "r": "ready"}
    return {"tables": {names.get(k, k): v for k, v in states.items()},
            "received_lsn": row[0] if row else None, "latest_end_lsn": row[1] if row else None,
            "last_msg": str(row[2]) if row else None}


def wait_caught_up(src, dst, timeout: float = 300) -> None:
    target_lsn = src.execute("SELECT pg_current_wal_lsn()").fetchone()[0]
    deadline = time.time() + timeout
    while time.time() < deadline:
        ok = dst.execute("SELECT latest_end_lsn >= %s::pg_lsn FROM pg_stat_subscription "
                         "WHERE subname = %s AND relid IS NULL", (str(target_lsn), SUB)).fetchone()
        if ok and ok[0]:
            log.info("subscription caught up to %s", target_lsn)
            return
        time.sleep(1)
    raise TimeoutError(f"subscription did not reach {target_lsn} within {timeout}s")


def drop(dst) -> None:
    dst.execute(sql.SQL("DROP SUBSCRIPTION IF EXISTS {}").format(sql.Identifier(SUB)))
