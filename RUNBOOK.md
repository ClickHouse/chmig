# chmig migration runbook

This is the operator's checklist for moving a Heroku Postgres database to ClickHouse managed
Postgres with chmig. Follow it from top to bottom. README.md explains what each command does, and
DESIGN.md explains why it works the way it does. This page covers what to check, in which order,
and what to do when a check or step fails.

Commands are shown as `chmig ...`. On Heroku, run them as one-off dynos next to the source:
`heroku run --type worker -a <app> -- chmig ...`. Long steps (`setup`, `copy`, `verify`) are best
run with `heroku run:detached`, or by the `chmig run` worker.

## 0. Ground rules for the whole migration

Agree on these with the app owner before you start. Each one comes from a failure seen in testing.

1. **No DDL from `setup` until cutover.** That means no migrations, no new tables or columns, no
   type changes, and no partition changes (attach, detach, create, drop). If the app uses
   pg_partman or similar, pre-create enough future partitions before `setup`, or pause its
   maintenance job and create each new partition on the target first (see §6).
2. **Stay well under 1,000 tables (including partitions) per run.** Some steps lock every table in
   one transaction. Near 1,000 tables, the source's shared lock table can fill up, and the *app's*
   queries then fail with "out of shared memory". preflight asks for confirmation above 500. Split
   larger databases with `--schema` or `--exclude-table`.
3. **Stop writes in the app before cutover.** Cutover's fence is a safety net, not the plan (§5).
4. **Watch source performance during the initial copy and sync.** Capture triggers add work to
   every write. Testing measured about 0 to 30% fewer transactions per second, depending on load,
   and degenerate cases (huge multi-row updates) can cost more. Start in a quiet period and keep
   an eye on latency.
5. **Don't trust primary keys on old Heroku databases.** Old Postgres releases and collation
   changes have left corrupt key and unique indexes there. `setup` runs `chmig check-keys` before installing
   anything, and verify reads the heap directly, so corruption is caught. Fix any it reports
   before you migrate.
6. **Row-level security:** if any table uses RLS (especially `FORCE ROW LEVEL SECURITY`), talk to
   the ClickHouse team before migrating. Setups vary too much for one general answer, and rows
   hidden by a policy can be missed silently.
7. **Monitor disk on the source.** The change queue (`_chmig` schema) grows with the write rate
   while sync is behind. Budget about 1.2 GB per hour of backlog at 3k TPS of pgbench-style
   transactions. `chmig status` shows `queue_size_mb`.
8. **Pre-create roles, role settings and extensions on the target.** pg_dump doesn't carry roles
   or `ALTER ROLE ... SET` settings (search_path, DateStyle, statement_timeout and so on). Create
   them on the target before `setup`.

## 1. Before setup: checks

Run preflight and read every line. It changes nothing on either side.

```
chmig preflight
```

`FAIL` items must be fixed. `CONFIRM` items stop setup until you accept them by name with
`--accept <code>` (or `CHMIG_ACCEPT=code,code` for `chmig run`). Accept one only after you have read
what it means for this database.

| preflight says | What it means | What to do |
|---|---|---|
| CONFIRM `many-tables` (over 500 tables and partitions) | The lock table risk in §0.2 | Split the run with `--schema` or `--exclude-table`. If you accept it, raise `max_locks_per_transaction` if the plan allows, and run cleanup in batches (§6) |
| CONFIRM `deferrable-constraints` | DEFERRABLE primary key, unique or exclusion constraints. The copy's dedup can't use them as conflict targets, so a row that moves mid-copy stalls the copy. The target also skips their deferred recheck while applying | Make them NOT DEFERRABLE for the migration (`ALTER TABLE ... ALTER CONSTRAINT ... NOT DEFERRABLE` works for unique and PK; recreate an exclusion constraint), or migrate those tables while their writes are paused |
| CONFIRM `collation` | The source and target databases have different collation, ctype or locale provider. Text keys and unique indexes can compare differently, and that is not something chmig works around | Create the target database with the source's locale. Accept only if no text column is part of a key or unique index |
| WARN exclusion constraints | A value moving between two rows is retried like a unique conflict | Nothing to do up front. Watch the logs for ExclusionViolation |
| WARN CHECK constraints NOT VALID (table or domain) | The target checks every copied row, so an old row that breaks the constraint fails the copy on every retry | On the source, run `ALTER TABLE ... VALIDATE CONSTRAINT` and fix what it reports. Or, after `setup`, drop the constraint on the target, copy and sync, and re-add it `NOT VALID` before cutover (§6) |
| WARN BEFORE UPDATE row triggers | If such a trigger changes a primary key column, that change isn't replicated. Verify will report the table as a mismatch | Confirm with the app owner that none of them touch keys |
| WARN per-role/per-database settings | DateStyle, IntervalStyle, extra_float_digits, lc_monetary and similar are set on the source. chmig moves and hashes data with fixed settings, so data is not changed in transit, but the settings themselves aren't copied | Recreate the same `ALTER ROLE/DATABASE ... SET` on the target before the app switches |
| WARN pg_lsn columns | Their text form differs between Postgres versions, so verify's checksum can report a false MISMATCH | Compare those tables by row count or by hand. A checksum mismatch on them alone is not a failure |
| WARN extensions in heroku_ext | Tables refer to extension types as `heroku_ext.<type>` | On the target, before setup: `CREATE SCHEMA heroku_ext`, then `CREATE EXTENSION <name> SCHEMA heroku_ext` for each one, and `ALTER DATABASE ... SET search_path` to match the source |
| WARN anti-wraparound vacuum / long transactions | Installing capture needs a brief lock on every table | Wait for them to finish, or start setup in a quiet period |
| WARN tables already hold data on the target | A previous attempt left rows | Use a fresh target database, unless you are resuming |

Also check by hand:

- [ ] The target database exists, is empty, and has the same encoding and locale as the source.
- [ ] Roles, their `ALTER ROLE ... SET` settings and the extensions are created on the target (§0.8).
- [ ] Target storage is at least 2x the source size (preflight prints the size).
- [ ] RLS: `SELECT relname FROM pg_class WHERE relrowsecurity` returns nothing in scope, or the
      ClickHouse team has signed off (§0.6).
- [ ] You know every way the app writes to the database: web dynos, workers, schedulers,
      PgBouncer, other apps sharing the add-on, and attached credentials. You will stop them all
      at cutover.

## 2. Setup and initial copy

```
chmig setup                  # key check, schema copy, defer indexes, disable your triggers on the target, install capture
chmig copy --workers 4       # or start the `chmig run` worker, which copies and then syncs
```

- `setup` runs the primary key check first. Exit code 3 means corrupt keys: nothing was
  installed. Fix the duplicates on the source (keep the right row and delete the others), then
  `REINDEX`, then run `setup` again.
- `setup` disables the app's own triggers on the target tables, so they don't fire a second time
  on rows that already carry their effect. Cutover turns them back on in their original mode.
- If the target needs manual changes between setup and copy (for example dropping NOT VALID
  constraints), run `chmig setup` by hand, make the changes, then start the copy or the worker.
  The worker picks up at `ready_to_copy`.
- Watch `chmig status`. A copy chunk with `failed` that keeps failing will not fix itself. Read
  the error in the worker log.

## 3. While sync runs

```
chmig sync                   # or the `chmig run` worker
chmig status                 # queue depth, queue_size_mb, copy and index status
```

- [ ] `deferred_indexes` in status are all `built`. Cutover refuses while any is not. Fix with
      `chmig rebuild-indexes`.
- [ ] The queue stays small. `queued_keys_total` near zero means sync keeps up. If
      `queued_counts_are_lower_bounds` is true, the real backlog is larger than shown.
- [ ] Source disk and latency look normal (§0.4, §0.7).
- [ ] No DDL (§0.1). A table created after setup is reported as "NOT being replicated".
- [ ] A rehearsal: `chmig verify` is exact while writes continue, but it pauses sync while it
      hashes. Run it in a quiet period, not right before cutover, or the queue it leaves behind
      makes the cutover's frozen window longer.

## 4. Cutover preparation (shortly before)

- [ ] `chmig sync --once` leaves an empty or near-empty queue.
- [ ] Look for long-running or idle-in-transaction sessions on the source, and end them or wait
      for them to finish. Cutover waits up to `--wait-timeout` (120 s) for transactions that
      started before the freeze, and gives up if they don't:
      ```sql
      SELECT pid, usename, state, now() - xact_start AS age, left(query, 60)
      FROM pg_stat_activity
      WHERE datname = current_database() AND xact_start < now() - interval '1 minute'
      ORDER BY xact_start;
      ```
- [ ] Decide how long a verify you can afford while the app is down. On tables of tens of GB,
      cutover's built-in checksum verify (300 s per table) can time out after the freeze. Run
      `chmig cutover --no-verify`, then `chmig verify --static --checksum --timeout 7200` while
      the source is still frozen. Budget
      about 15 to 25 minutes per 77 GB.

## 5. Cutover

1. **Stop every writer in the app**: maintenance mode on, scale web and worker dynos to 0, and
   pause schedulers. This is the real fence.
2. If the app connects through **PgBouncer**, restart it, or run `PAUSE` then `KILL <db>` in its
   admin console, so no pooled session survives. PgBouncer overrides `--fence read-only` by
   setting `default_transaction_read_only` back to off on each new server connection, so never
   rely on that fence behind a pooler.
3. Run the cutover:
   ```
   chmig cutover                   # verifies with checksums; --no-verify on very large tables (§4)
   ```
   It revokes every write grant on the migrated tables from every role (all credentials, group
   roles and PUBLIC), waits for older transactions, drains the queue, syncs every sequence
   (including ones no table owns; with `--schema`, the ones in scope plus any sequence a migrated
   table's default draws from in another schema), turns the app's target triggers back on and verifies. It warns
   about superuser roles, which a REVOKE can't stop. Make sure the app doesn't use one.
4. Check the output. You want `queue empty`, `synced N sequences` and `ALL CHECKS PASSED` (or
   `VERIFIED WITH WARNINGS` with warnings you understand). Write down the "write freeze + drain
   took" time.
5. Point the app at the target (`DATABASE_URL`), bring the app back and run a smoke test.

**If cutover fails after the freeze**, it restores the source's write grants itself and says so
("source writes were restored"). The source is still the primary, so the app can come back on it.
Fix the cause, run `chmig sync --once`, and try again. If it instead says **SOURCE WRITES ARE STILL
FROZEN**, run `chmig revert` right away.

## 6. Recovery and workarounds

- **Back out after cutover** (before the app has written to the target): `chmig revert` restores
  the exact original grants on the source and disables the app's triggers on the target again.
  Then restart sync. A table whose ACL was the default (NULL) gets an equivalent explicit ACL back.
- **New partition needed during sync**: create it on the target first (CREATE TABLE with the
  columns, then `ALTER TABLE parent ATTACH PARTITION ... FOR VALUES ...`), then on the source.
  Verify can't see a row that landed in the wrong partition, so check partition lists match.
- **NOT VALID constraints with violating rows**: after `setup`, drop them on the target, then copy
  and sync, then re-add them on the target as `NOT VALID` before cutover.
- **Sync stops on a unique or exclusion conflict that a retry didn't resolve**: two source rows
  share a value the target's index forbids. Run `chmig check-keys` and look at the table the error
  names.
- **Copy stops with "conflict ... on a unique index or exclusion constraint of the target that is
  not the key"** (or `chmig run` parks with that message): a source row would have been dropped
  because the target's index rejects it. Usually the databases collate differently (preflight's
  `collation` item) or a unique index on the source is corrupt. `chmig check-keys` scans every
  unique index, not only the key. Fix the cause, then re-run `chmig copy`.
- **`cleanup` fails with "out of shared memory"** (thousands of tables): drop the `_chmig`
  functions and queue tables in batches of about 300 per transaction, then run
  `chmig cleanup --target-too`. Use psql in autocommit mode, not `-1`:
  ```sql
  DO $$
  DECLARE r record; n int := 0;
  BEGIN
    FOR r IN SELECT p.oid::regprocedure AS f FROM pg_proc p WHERE p.pronamespace = '_chmig'::regnamespace LOOP
      EXECUTE format('DROP FUNCTION %s CASCADE', r.f);   -- drops that function's chmig_* triggers
      n := n + 1; IF n % 300 = 0 THEN COMMIT; END IF;
    END LOOP;
    COMMIT;
    FOR r IN SELECT c.oid::regclass AS t FROM pg_class c
             WHERE c.relnamespace = '_chmig'::regnamespace AND c.relkind = 'r' AND c.relname LIKE 'd\_%' LOOP
      EXECUTE format('DROP TABLE %s', r.t);
      n := n + 1; IF n % 300 = 0 THEN COMMIT; END IF;
    END LOOP;
  END $$;
  SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'chmig_%';   -- expect 0
  ```

## 7. After the switch

- [ ] Keep the source frozen and untouched until the app has run on the target for as long as
      you'd want to be able to go back.
- [ ] Before `cleanup`, if going back to the source must stay possible, save the grant record:
      `\copy (SELECT * FROM _chmig.revoked) TO 'revoked.csv' CSV`. Cleanup drops it.
- [ ] `chmig cleanup --target-too` removes the triggers and `_chmig` from the source and the
      bookkeeping from the target. It warns about any deferred index that was never built.
- [ ] Tear down the migration dyno and any temporary plan upgrades.
