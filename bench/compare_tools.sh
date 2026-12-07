#!/usr/bin/env bash
# Head-to-head: chmig vs pg_triggerfish on the same local source/target.
# Usage: compare_tools.sh chmig|tf|none   (needs a `seed` db on the source cluster)
set -euo pipefail
TOOL=$1
H=/var/tmp/pgt; SP=5433; DP=5434
SRC="postgresql://postgres@/src?host=$H&port=$SP"
DST="postgresql://postgres@/dst?host=$H&port=$DP"
CHMIG="python3 -m chmig.cli --source $SRC --target $DST"
TF="${TF_BIN:-/home/user/tf/bin/triggerfish}"
PGB_CLIENTS=${PGB_CLIENTS:-8}; PGB_SECS=${PGB_SECS:-60}; BULK=${BULK:-2000000}
LOAD_UNDER_WRITES=${LOAD_UNDER_WRITES:-0}
cd "$(dirname "$0")/.."

t() { local s=$(date +%s.%N) rc=0; "$@" >>/tmp/claude-0/bench_$TOOL.log 2>&1 || rc=$?
  python3 -c "print(f'{$(date +%s.%N)-$s:.1f}' + {0: '', 1: '(warnings)'}.get($rc, '(FAILED rc=$rc)'))"; }
# pg_triggerfish's load exits on the first chunk error and resumes on re-run; an operator would re-run it.
tf_load() { for i in 1 2 3 4 5; do $TF load --source "$SRC" --dest "$DST" --parallel 4 && { echo "tf load attempts: $i"; return 0; }; done; return 1; }
sq() { psql -h $H -p $SP -U postgres -d src -Atqc "$1"; }
dq() { psql -h $H -p $DP -U postgres -d dst -Atqc "$1"; }

: >/tmp/claude-0/bench_$TOOL.log
psql -h $H -p $SP -U postgres -qc "drop database if exists src" -c "create database src template seed"
psql -h $H -p $DP -U postgres -qc "drop database if exists dst" -c "create database dst"
sq "checkpoint"

pgb_bg() {
  pgbench -h $H -p $SP -U postgres -n -c 4 -j 4 -P 5 -T "$1" src >/tmp/claude-0/pgb_during_$TOOL.log 2>&1 &
  # Like autovacuum: vacuum every 15s and record how many dead tuples it could not remove.
  ( while sleep 15; do sq "vacuum pgbench_accounts"; sq "select n_dead_tup from pg_stat_user_tables where relname='pgbench_accounts'"; done ) >/tmp/claude-0/dead_$TOOL.log 2>&1 &
  echo "$! $(jobs -p | head -1)"; }

case $TOOL in
chmig)
  setup=$(t $CHMIG setup)
  [[ $LOAD_UNDER_WRITES == 1 ]] && pid=$(pgb_bg 600)
  load=$(t $CHMIG copy --workers 4 --index-workers 4)
  ;;
tf)
  setup=$( t bash -c "pg_dump --schema-only --no-owner '$SRC' | psql -q -v ON_ERROR_STOP=1 '$DST' && $TF install --source '$SRC' --dest '$DST'" )
  [[ $LOAD_UNDER_WRITES == 1 ]] && pid=$(pgb_bg 600)
  load=$(t tf_load)
  ;;
none) setup=0; load=0 ;;
esac
if [[ ${pid:-} ]]; then
  kill $pid 2>/dev/null || true; pkill -f "pgbench .* -P 5" || true; sleep 1
  echo "during_load: max_unremovable_dead_tuples=$(sort -n /tmp/claude-0/dead_$TOOL.log | tail -1) accounts_size=$(sq "select pg_size_pretty(pg_table_size('pgbench_accounts'))") avg_tps=$(grep -oE '[0-9.]+ tps' /tmp/claude-0/pgb_during_$TOOL.log | awk '{s+=$1;n++} END {printf "%.0f", s/n}')"; fi

drain() {
  case $TOOL in
  chmig) t $CHMIG sync --once ;;
  tf) t $TF sync --source "$SRC" --dest "$DST" --until-caught-up ;;
  none) echo 0 ;;
  esac
}
catchup=$(drain)

tps=$(pgbench -h $H -p $SP -U postgres -n -c $PGB_CLIENTS -j 4 -T $PGB_SECS src 2>&1 | grep -o 'tps = [0-9.]*' | head -1)
drain_oltp=$(drain)
s=$(date +%s.%N); sq "update pgbench_accounts set abalance = abalance + 1 where aid <= $BULK"
bulk=$(python3 -c "print(f'{$(date +%s.%N)-$s:.1f}')")
drain_bulk=$(drain)

case $TOOL in
chmig) ver=$(t $CHMIG verify --checksum) ;;
tf) ver=$(t $TF verify --source "$SRC" --dest "$DST") ;;
none) ver=- ;;
esac
srcrows=$(sq "select count(*) from pgbench_accounts"); dstrows=$( [[ $TOOL == none ]] && echo - || dq "select count(*) from pgbench_accounts")
echo "tool=$TOOL setup_s=$setup load_s=$load catchup_s=$catchup oltp_$tps drain_oltp_s=$drain_oltp bulk_update_${BULK}_s=$bulk drain_bulk_s=$drain_bulk verify=$ver rows=$srcrows/$dstrows"
