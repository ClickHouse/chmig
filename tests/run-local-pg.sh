#!/bin/sh
# Start two throwaway Postgres servers for the tests: source :5433, target :5434.
set -e
BIN=${PG_BIN:-$(pg_config --bindir 2>/dev/null || echo /usr/lib/postgresql/16/bin)}
DIR=${PG_TEST_DIR:-/var/tmp/chmig-pg}
mkdir -p "$DIR"
for p in 5433 5434; do
  [ -d "$DIR/d$p" ] || "$BIN/initdb" -D "$DIR/d$p" -A trust -U postgres >/dev/null
  "$BIN/pg_ctl" -D "$DIR/d$p" -o "-p $p -k $DIR" -l "$DIR/l$p" status >/dev/null 2>&1 \
    || "$BIN/pg_ctl" -D "$DIR/d$p" -o "-p $p -k $DIR" -l "$DIR/l$p" start >/dev/null
done
echo "source: postgresql://postgres@localhost:5433/postgres"
echo "target: postgresql://postgres@localhost:5434/postgres"
