#!/usr/bin/env bash
# At-scale stress test, meant to run in one dyno next to the source:
#   heroku run:detached --type worker --size standard-2x -a APP -- bash bench/stress.sh
# Needs SOURCE_URL and TARGET_URL (an empty target database) and pgbench data
# already in the source (pgbench -i -s N -I dtGvp). Prints one RESULT line per phase.
# Leaves the source as it found it: it reverts the cutover and removes capture.
set -uo pipefail
: "${SOURCE_URL:?}" "${TARGET_URL:?}"
CLIENTS=${CLIENTS:-8}; SECS=${SECS:-120}; BULK=${BULK:-5000000}; WORKERS=${WORKERS:-4}
LOG=/tmp/stress; mkdir -p $LOG
S="$SOURCE_URL"
now() { date +%s.%N; }
el() { python3 -c "print(f'{$(now)-$1:.1f}')"; }
res() { echo "RESULT $*"; }
sq() { psql "$S" -Atqc "$1"; }
step() { local name=$1; shift; local s=$(now) rc; echo "== $name: $*"; "$@" 2>&1 | tail -40
  rc=${PIPESTATUS[0]}; res "$name seconds=$(el $s) rc=$rc"; }
tps() { pgbench -n -c $CLIENTS -j 4 -T "$1" -P 30 "$S" 2>&1 | tee -a $LOG/pgb | grep -oE 'tps = [0-9.]+' | head -1; }
sampler() { # vacuum like autovacuum every 30s; record what it could not remove and the oldest xmin age
  while sleep 30; do sq "vacuum pgbench_accounts" >/dev/null 2>&1
    echo "$(sq "select n_dead_tup from pg_stat_user_tables where relname='pgbench_accounts'") \
$(sq "select coalesce(max(age(backend_xmin)),0) from pg_stat_activity where backend_xmin is not null")"; done; }

# Only the pgbench tables with keys are in scope (pgbench_history has none; other tables are left out).
EX=$(sq "select string_agg('--exclude-table ' || quote_ident(schemaname) || '.' || quote_ident(relname), ' ')
  from pg_stat_user_tables where schemaname not like '\_chmig%' and relname not in ('pgbench_accounts','pgbench_branches','pgbench_tellers')")
chmig() { command chmig $EX "$@"; }
res "excluded: ${EX:-none}"
res "source size=$(sq "select pg_size_pretty(pg_database_size(current_database()))") rows=$(sq "select count(*) from pgbench_accounts")"
res "baseline_no_capture $(tps $SECS)"

step check_keys chmig check-keys
step setup chmig setup --skip-key-check  # just checked above
pgbench -n -c 4 -j 4 -T 36000 -P 60 "$S" >$LOG/pgb_copy 2>&1 & PGB=$!
sampler >$LOG/dead 2>&1 & SMP=$!
step copy_under_writes chmig copy --workers $WORKERS --index-workers $WORKERS
kill $PGB $SMP 2>/dev/null; wait $PGB $SMP 2>/dev/null
res "during_copy max_dead_tuples=$(awk '{print $1}' $LOG/dead | sort -n | tail -1) max_xmin_age=$(awk '{print $2}' $LOG/dead | sort -n | tail -1) avg_tps=$(grep -oE '[0-9.]+ tps' $LOG/pgb_copy | awk '{s+=$1;n++} END {if(n) printf "%.0f", s/n}')"
res "copy_detail $(chmig status 2>/dev/null | tr -d '\n ' | head -c 600)"
step catchup chmig sync --once

res "with_capture $(tps $SECS)"
step drain_after_oltp chmig sync --once

QCOUNT=$(sq "select coalesce(string_agg(format('(select count(*) from _chmig.%I)', relname), ' + '), '0')
  from pg_stat_user_tables where schemaname='_chmig' and relname like 'd\_%'")
QCOUNT="select $QCOUNT"
# Continuous sync under OLTP: how far does the queue fall behind?
# exec, not the chmig() wrapper: backgrounding a function makes $! a subshell, and SIGTERM to it would orphan the sync
( exec chmig $EX sync >$LOG/sync 2>&1 ) & SYNC=$!
pgbench -n -c $CLIENTS -j 4 -T $SECS -P 30 "$S" >$LOG/pgb_sync 2>&1 & PGB=$!
maxq=0; while kill -0 $PGB 2>/dev/null; do sleep 10
  # Real row counts, not n_live_tup (an estimate that can lag behind the applier).
  q=$(sq "$QCOUNT")
  (( q > maxq )) && maxq=$q; done
res "continuous_sync max_queue_rows=$maxq $(grep -oE 'tps = [0-9.]+' $LOG/pgb_sync | head -1)"
kill -TERM $SYNC; wait $SYNC 2>/dev/null

s=$(now); sq "update pgbench_accounts set abalance = abalance + 1 where aid <= $BULK"; res "bulk_update rows=$BULK seconds=$(el $s)"
step drain_bulk chmig sync --once

# Exact verify while writes continue.
pgbench -n -c 4 -j 4 -T 36000 "$S" >$LOG/pgb_verify 2>&1 & PGB=$!
step verify_live chmig verify --timeout 7200
kill $PGB; wait $PGB 2>/dev/null

step cutover chmig cutover --no-verify
s=$(now); out=$(psql "$S" -Atqc "update pgbench_branches set bbalance = bbalance where bid = 1" 2>&1); res "write_after_cutover $out"
step verify_after_cutover chmig verify --timeout 7200
step revert chmig revert
step cleanup chmig cleanup --target-too
res "done"
