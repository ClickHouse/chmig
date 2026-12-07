"""Schema copy (pg_dump --schema-only | psql) from the source to the target."""
from __future__ import annotations

import logging
import os
import re
import subprocess

from .capture import TRIGGER_PREFIX
from .db import SCHEMA

log = logging.getLogger("chmig")

PG_DUMP = os.environ.get("PG_DUMP", "pg_dump")
PSQL = os.environ.get("PSQL", "psql")


def pg_dump_major() -> int:
    out = subprocess.run([PG_DUMP, "--version"], capture_output=True, text=True, check=True).stdout
    m = re.search(r"PostgreSQL\)?\s+(\d+)", out)
    return int(m.group(1)) if m else 0


def _filter(dump: str, target_version_num: int) -> str:
    drop = [
        re.compile(r"^COMMENT ON EXTENSION "),            # needs extension ownership on target
        re.compile(rf"^CREATE TRIGGER {TRIGGER_PREFIX}"),  # our capture triggers, if re-run
    ]
    if target_version_num < 170000:
        drop.append(re.compile(r"^SET transaction_timeout = 0;$"))
    out = []
    for line in dump.splitlines():
        if any(p.search(line) for p in drop):
            continue
        m = re.match(r"^CREATE SCHEMA (.+);$", line)
        if m and "IF NOT EXISTS" not in line:
            line = f"CREATE SCHEMA IF NOT EXISTS {m.group(1)};"
        out.append(line)
    return "\n".join(out) + "\n"


def dump_schema(src_url: str, schemas: list[str] | None = None) -> str:
    cmd = [PG_DUMP, "--schema-only", "--no-owner", "--no-privileges",
           "--no-publications", "--no-subscriptions", f"--exclude-schema={SCHEMA}"]
    for s in schemas or []:
        cmd.append(f"--schema={s}")
    cmd.append(src_url)
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"pg_dump failed: {res.stderr.strip()}")
    return res.stdout


def copy_schema(src_url: str, dst_url: str, target_version_num: int,
                schemas: list[str] | None = None, save_to: str | None = None) -> None:
    ddl = _filter(dump_schema(src_url, schemas), target_version_num)
    if save_to:
        with open(save_to, "w") as f:
            f.write(ddl)
        log.info("schema DDL saved to %s", save_to)
    res = subprocess.run([PSQL, dst_url, "-X", "-q", "-v", "ON_ERROR_STOP=1", "--single-transaction"],
                         input=ddl, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"applying schema on target failed:\n{res.stderr.strip()}")
    log.info("schema copied to target (%d statements-ish)", ddl.count(";\n"))
