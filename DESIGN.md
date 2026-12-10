# Design: migrating Postgres without WAL access

## The problem

Heroku Postgres (Essential / Standard / Premium / Private / Shield, the "classic"
tiers) gives you no replication role, no WAL access and no logical replication
to external subscribers. The usual minimal-downtime tools (native logical
replication, PeerDB / Debezium, pgcopydb `--follow`) all need one of those, so
they're out. What a normal Heroku credential *can* do is own tables, create
schemas, and create triggers. Other managed hosts and locked-down
self-hosted servers can end up in the same position, and chmig only needs
those same rights.

## The conventional approach: Bucardo

The common way to do this today is [Bucardo](https://bucardo.org/Bucardo/),
an open-source trigger-based replication tool. It's usually packaged as a
container that runs a local Postgres for Bucardo's own state:

1. `pg_dump --schema-only | psql` to the target. Secondary indexes on the target
   are often dropped and rebuilt in parallel after the copy.
2. Bucardo installs **row-level** AFTER triggers on every source table. They
   write each changed key into `bucardo.delta_*` tables on Heroku.
3. Bucardo's `onetimecopy` does the initial copy. Its daemon then repeatedly
   reads the delta tables, re-reads the current rows and pushes them to the
   target.
4. Cutover is a `REVOKE INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA …`
   on the Heroku role. Then you wait for the queue to drain, verify, and repoint
   the app. "Revert" is the matching `GRANT`.
5. Cleanup drops the triggers and the `bucardo` schema.

Known edge cases with this approach on Heroku include extension-owned tables,
pg_partman, generated columns, `ON ONLY` partitioned indexes, Heroku's 24-hour
dyno restart, and the copy-to-replication transition stalling when nothing
drives it.

## What chmig keeps

* The same overall shape: schema copy → capture triggers → initial copy →
  apply loop → REVOKE cutover → verify → cleanup.
* Changes are logged as keys only, and the applier re-reads current rows from
  the source, so applying is idempotent.
* Index deferral during the copy (including the `ON ONLY` fix), the scope rules
  that leave extension-owned objects alone, generated-column handling, and the
  primary-key preflight.

## Initial copy without a long snapshot

This design comes from Colton Shepard's pg_triggerfish prototype.

Capture is committed on every table before the copy starts, and the applier
only runs once the copy is done. So a chunk can be read at any moment after
that, in its own short transaction. A row unchanged since capture started is
copied correctly. A row changed since then is in the queue, and the applier
re-reads it, whatever version the chunk saw.

* Tables (or each leaf partition) are split into ctid ranges of
  `--chunk-mb` (128 MB). The last chunk is open-ended, which covers growth.
* Each chunk is COPYed straight into the target table and committed with its
  row in `_chmig.copy_chunks`, so a restart redoes only unfinished chunks.
* A non-HOT update can move a row into a chunk that hasn't been read yet, so
  the row is read twice. That chunk then fails on the primary key, and is redone
  through a temp table with `INSERT … ON CONFLICT DO NOTHING` in key order,
  which avoids deadlocks between workers. Its table's remaining chunks go
  straight to that path.
* `--consistent-snapshot` keeps the older mode, where every chunk reads one
  exported snapshot. It never deduplicates, but it stops vacuum on the source
  for the whole copy.

Local run with pgbench scale 300 (4.9 GB, 30M rows), 4 workers, and pgbench
writing with 4 clients during the copy:

| copy mode | load time | dead tuples vacuum couldn't remove |
|---|---|---|
| one exported snapshot | 91 s | grew without limit: 25k → 93k in 60 s |
| chunked (default) | 133 s (15 of 31 chunks deduplicated) | flat: 4k–22k |
| pg_triggerfish | 247 s (2 deadlocks, 3 runs) | flat: ≤ 11k |

With an idle source, the chunked copy took 70 s, against 79 s for the
snapshot mode. Reproduce with `bench/compare_tools.sh`.

## Primary key corruption on the source

Old Postgres releases, and collation changes under text keys, have left some
Heroku databases with corrupt primary key indexes: two heap rows with one key,
or heap rows the index does not point to. Left alone, the chunked copy's dedup
path would keep one of two duplicates without saying so, and apply, which looks
rows up through the index, would delete a row the index misses. So:

- `setup` first runs `chmig check-keys` and stops, with nothing installed, if
  it finds a problem. It runs amcheck's `bt_index_check(heapallindexed => true)`
  on every primary key and unique index in scope, with `checkunique` on amcheck
  1.4+ (PG 17+), creating and dropping the extension if the role may. It also
  scans the heap for duplicate keys with index scans off, unless amcheck already
  checked uniqueness. When amcheck can't run, it also compares the heap row
  count with the count reached through the key index, in one snapshot, which
  catches rows the index misses. On Heroku the role can create amcheck but may
  not execute its functions, so this amcheck-free path is the one that runs
  there. `--skip-key-check` overrides.
- A key problem exits with code 3. `chmig run` then parks: it logs the reason
  and waits for a restart instead of rescanning the source every minute.
- Apply can't see a duplicate key. The planner treats the key as unique and
  joins to the first matching row, so one of the duplicates reaches the target.
- A consistent-snapshot copy treats a duplicate key as corruption and fails,
  since rows cannot move under one snapshot.
- Every verify reads the source heap with index scans off, so duplicates or rows
  the index misses show up as a mismatch on that table.

The fix belongs on the source: decide which duplicate is right, delete the
others, then REINDEX.

## Exact verify while writes continue

`chmig verify` takes the apply lock, applies one last round with no batch limit
while holding ACCESS SHARE locks on every table, commits the target, and then,
before it commits the source, hashes each table twice: on the source inside that
round's snapshot, and on the target. Both sides then describe the same moment, so
the comparison is exact under live traffic. The hash is a sum of per-row md5s
(from pg_triggerfish), so it needs no sort and does not depend on collation. Both
sessions use the same TimeZone, DateStyle, float and bytea settings so values
print the same way. While it hashes, `chmig sync` waits and TRUNCATE or DDL on the
source waits; ordinary writes do not. The final round applies the queue in batch-sized
slices inside its one snapshot. A single unbounded batch of a few million keys
made the planner pick a merge join that walked the whole key index, which took
35 minutes on a 250M-row table. Apply rounds also turn merge joins off. On that
37 GB test the verify held its snapshot and the apply lock for over an hour, and
the queue grew by about 1M distinct keys (3M queued rows) meanwhile, because
apply waits for verify. Run it when that is
acceptable, or use `--static` once writes have stopped. `--static` compares the tables as they are,
which is only right once writes have stopped.

## What chmig changes, and why

| | Bucardo-based | chmig |
|---|---|---|
| Runtime | Local Postgres + Bucardo's Perl daemon, usually in a dyno or container | One Python process with no local database. State lives in `_chmig` on the source and target |
| Capture on plain tables | Row-level plpgsql trigger: one call per row | **Statement-level** triggers with transition tables: one call per statement, one set-based INSERT. A key change is caught by a row trigger whose `WHEN` runs in C |
| Capture on partitioned tables | Leaf partitions enrolled at setup. **Partitions created later are silently not replicated** (a known pg_partman caveat) | Row trigger on the **parent**. Postgres clones it onto existing and future partitions, so writes straight into a leaf are captured too |
| TRUNCATE | Not captured | Captured and replayed |
| Initial copy | Bucardo `onetimecopy`. A restart re-copies from scratch | Parallel COPY of ctid-range chunks, each in its own short transaction, so **no snapshot pins the source's vacuum horizon** and one large table is split across workers. **Resumable per chunk** |
| Apply | Bucardo KID | One REPEATABLE READ snapshot per round on the source, taken after `ACCESS SHARE` locks on the tables it reads (so a concurrent TRUNCATE can't make a table look empty), one transaction on the target with `session_replication_role = replica`. Consumes the queue with `DELETE … RETURNING`, so in-flight transactions can't be skipped |
| Other app credentials | Need privileges on the `bucardo` schema | App roles get INSERT-only access to delta tables. A stray row there just makes the applier re-read that key |
| Cutover freeze | `REVOKE … ON ALL TABLES IN SCHEMA`; revert re-`GRANT`s everything | Per-table REVOKE in one transaction behind SHARE locks on every table. The locks wait for every writer already in flight, of any role. It revokes every direct write grant in the tables' ACLs (every role, group roles and PUBLIC), records exactly what was granted so revert restores the original ACLs, and refuses if a login role can still write. A failure after the freeze lifts it again. `--fence read-only` (from pg_triggerfish) makes the database read-only for new sessions and ends the writer roles' sessions; a pooler overrides it. Either way it then drains (a unique or exclusion conflict is retried as one all-keys round), syncs every sequence and verifies |
| Trigger install | Can queue behind long queries and block app writes | Short `lock_timeout` with backoff, one table per transaction |

The target matters here: ClickHouse managed Postgres gives the customer a
**superuser**. So we can set `session_replication_role = replica` while
applying, which turns off FK checks and ordinary target-side triggers. Batches
can then land in any order without FK errors, and we don't need to drop and
re-add foreign keys, as a target without superuser would force.

The replica role doesn't stop `ENABLE ALWAYS` or `ENABLE REPLICA` triggers, and
the rows chmig writes already carry the effect of the source's triggers. So
`setup` also disables the app's own triggers on the target tables (recording
each one's mode in `_chmig.disabled_triggers`), cutover re-enables them in
their original mode, `revert` disables them again because sync resumes, and
`cleanup --target-too` restores them if the migration is abandoned. A trigger
that was already disabled stays disabled.

## Measured trigger overhead (the FDE's concern)

Local PG16 on 4 vCPU, pgbench scale 20, 8 clients, 30 s, `--foreign-keys`.
Same server, three databases. Reproduce with `bench/trigger_overhead.py`.

| capture | TPC-B tps | Δ tps | bulk UPDATE 500k | bulk INSERT 500k | bulk DELETE 500k |
|---|---|---|---|---|---|
| none | 3440 | baseline | 2.13 s | 7.88 s | 0.27 s |
| Bucardo-style row trigger | 3106 | **−10 %** | 3.22 s (1.5×) | 11.80 s (1.5×) | 1.59 s (5.9×) |
| chmig statement triggers | 3203 | **−7 %** | 2.31 s (1.1×) | 10.45 s (1.3×) | 0.65 s (2.5×) |

Our first statement-trigger version was *worse* on single-row OLTP (−19 %).
There were two causes. `SECURITY DEFINER SET search_path` forces a GUC
save/restore on every call. The UPDATE trigger also ran an anti-join against
the old transition table on every statement. The table above is after both
fixes.

The applier drained 2M queued keys (two 1M-row UPDATEs) in 35 s locally,
roughly 55k keys/s, and the checksum verify matched afterwards. Cross-network throughput to a real target will be
lower. That's one of the things to measure first with real endpoints.

## Where triggers really hurt, and mitigations

The FDE is right that triggers don't scale without limit. Specifically:

1. **Every write gets heavier.** Expect roughly 5–10 % on single-row OLTP and
   10–150 % on bulk statements. Each write also produces extra WAL and heap
   churn on Heroku. *Mitigate:* upgrade the Heroku plan for the migration
   window, migrate off-peak, and keep the capture window short (copy first,
   cut over soon after).
2. **The queue tables bloat.** They're insert-then-delete. We set aggressive
   per-table autovacuum thresholds, but a sustained backlog still costs disk
   and I/O on Heroku. *Mitigate:* run `chmig sync` continuously once the copy
   is done, and watch `chmig status` (`queued_keys_total`, `queue_size_mb`). Status reads at most 1M queued rows per table; past that, `queued_counts_are_lower_bounds` is true and the real key count may be much larger.
3. **Applier throughput is the ceiling.** If the source's sustained change rate
   is higher than what one applier can push across the network, lag grows
   without bound. *Next steps if needed:* parallel per-table appliers, and
   binary COPY.
4. **Hot rows aren't free, but they're bounded.** A row updated 1,000 times
   between rounds costs 1,000 tiny inserts on the source. It's applied once,
   because keys are de-duplicated per round.
5. **DDL during the migration breaks capture.** The same is true of Bucardo.
   New tables are reported and not replicated. Freeze schema migrations for
   the whole window.
6. **Unique values moving between rows across rounds** can raise a transient
   unique violation on the target. The applier retries with a larger batch.
   A single round is one source snapshot, so it converges once both rows land
   in the same round.

## Alternatives, and when to use them instead

* **Heroku Postgres Advanced has managed logical replication** to external
  subscribers ([Heroku Dev Center](https://devcenter.heroku.com/articles/logical-replication-on-heroku-postgres-advanced)).
  For those customers, use native logical replication or PeerDB, with no
  triggers. `chmig preflight` flags `wal_level=logical`. `chmig logical setup|status|cutover`
  is a thin path that creates the subscription on the target, then freezes,
  waits for the LSN and syncs sequences at cutover.
* **Heroku-provided WAL archive.** Per the #clickhouse-postgres discussion,
  Heroku support has handed over the S3 bucket holding a database's base
  backups and WAL for outbound migrations. A WAL-based restore or
  physical-to-logical path avoids source overhead completely. It does depend
  on Heroku support and on what the target can ingest.
* **pg_dump / pg_restore with downtime.** This is the simplest and safest
  option for databases that copy within the downtime the customer can accept
  (often under about 50 GB).
* **Heroku Streaming Data Connectors (Debezium → Kafka).** Only in Private
  Spaces, and it's a lot of machinery for a one-time move.

## Known limitations (v0.1)

* There's no web dashboard yet. The interface is a CLI plus `status` JSON.
* Large objects aren't migrated (preflight warns).
* Legacy (non-partition) table inheritance isn't supported, and preflight
  blocks it. Changes made through the parent would lose the child rows.
* Tables rewritten during the copy (VACUUM FULL, CLUSTER, rewriting ALTERs)
  are detected by their relfilenode and copied again.
* A TRUNCATE aimed directly at a partition of a partitioned table isn't
  captured. Statement triggers don't clone to partitions.
* Tested against local PG16 only. It hasn't been run against real Heroku or
  ClickHouse managed Postgres endpoints yet.
