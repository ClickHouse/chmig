#!/usr/bin/env bash
# Finish a paused bench/stress.sh run from the sync step on: catch up, cutover, prove writes
# are blocked, verify with the source frozen, revert, clean up. Needs SOURCE_URL and TARGET_URL.
set -uo pipefail
: "${SOURCE_URL:?}" "${TARGET_URL:?}"
S="$SOURCE_URL"
now() { date +%s.%N; }
el() { python3 -c "print(f'{$(now)-$1:.1f}')"; }
res() { echo "RESULT $*"; }
step() { local name=$1; shift; local s=$(now) rc; echo "== $name: $*"; "$@" 2>&1 | tail -40
  rc=${PIPESTATUS[0]}; res "$name seconds=$(el $s) rc=$rc"; }
res "queue_before $(chmig status 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); print("rows=%s keys=%s" % (d.get("queued_rows_total"), d.get("queued_keys_total")))')"
# The app keeps writing right up to the freeze; after it, its writes fail (that's the point).
pgbench -n -c 4 -j 4 -T 36000 "$S" >/tmp/pgb_finish 2>&1 & PGB=$!
step catchup chmig sync --once
res "queue_at_cutover $(chmig status 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); print("rows=%s keys=%s" % (d.get("queued_rows_total"), d.get("queued_keys_total")))')"
step cutover chmig cutover --no-verify
kill $PGB 2>/dev/null; wait $PGB 2>/dev/null
res "pgbench_during_cutover $(grep -cE 'permission denied' /tmp/pgb_finish) permission-denied errors"
out=$(psql "$S" -Atqc "update pgbench_branches set bbalance = bbalance where bid = 1" 2>&1); res "write_after_cutover $out"
step verify_after_cutover chmig verify --timeout 7200
step revert chmig revert
step cleanup chmig cleanup --target-too
res "done"
