# chmig: migrate Postgres without WAL access

chmig is a minimal-downtime migration tool for Postgres databases whose host
gives you no replication role, no WAL and no logical replication. Heroku
Postgres's classic tiers are the main case, and the one chmig is built and
tested for. It should work on any Postgres source where the migrator owns the
tables and can create triggers (14+ for chunked copy of large tables), but
so far it has only been run against Heroku and local PG16. The target is any
Postgres where it has a superuser, such as ClickHouse managed Postgres.

chmig captures changes with **triggers**, copies the data in parallel,
resumable chunks without holding a long snapshot, and keeps the target in
sync until a short, write-frozen cutover. It merges chmig's capture, schema
handling and Heroku deployment with the snapshot-free chunked copy, rewrite
detection and TRUNCATE handling from Colton Shepard's pg_triggerfish
prototype.

[DESIGN.md](DESIGN.md) covers how it differs from Bucardo-based migration,
overhead benchmarks, and alternatives. If the source supports native logical
replication (Heroku Postgres Advanced does), use that instead.

## Where to run it

Run chmig on a long-lived host close to the source database, never on a
laptop. Every change crosses the network twice, so the distance from the
source is what limits sync speed.

* **Heroku sources: run it as a temporary Heroku app (recommended).** It runs in the same region as
  the database and needs no infrastructure. It also survives Heroku's daily
  dyno restart: the worker picks up from the recorded phase, finished copy
  tables are kept, and the change queue waits on Heroku. Delete the app after
  cutover.
* **Other sources, very large databases (around 1 TB and up), or no Heroku
  app wanted:** use a VM in the same region as the source (for example EC2
  in us-east-1 for most Heroku databases) and run `docker run -d ... chmig run` there.

### Deploy as a Heroku app

```bash
git clone https://github.com/ClickHouse/heroku-chpg-migrator && cd heroku-chpg-migrator
heroku create my-chmig --stack container            # same region as the source database
heroku config:set -a my-chmig \
  SOURCE_URL="$(heroku config:get DATABASE_URL -a your-app)" \
  TARGET_URL="postgresql://postgres:...@<host>:5432/postgres?sslmode=require"
git push heroku main                                  # builds the Dockerfile (pg_dump 18 included)
heroku ps:resize worker=standard-2x -a my-chmig

heroku run --type worker -a my-chmig chmig preflight                # read-only; fix FAIL items first
heroku run --type worker -a my-chmig chmig setup                    # schema, triggers (or set CHMIG_AUTO_SETUP=true)
heroku ps:scale worker=1 -a my-chmig                  # copy, index rebuild, then continuous sync
heroku logs --tail -a my-chmig
heroku run --type worker -a my-chmig chmig status
```

When `status` shows the queue near empty, put the app in maintenance mode, then:

```bash
heroku run --type worker -a my-chmig chmig cutover                  # safe to run while the worker is up
# point the app's DATABASE_URL at the target, test, then:
heroku ps:scale worker=0 -a my-chmig
heroku run --type worker -a my-chmig chmig cleanup --target-too
heroku apps:destroy my-chmig
```

There's also an `app.json`, so a "Deploy to Heroku" button works once the repo is
public (`https://www.heroku.com/deploy?template=<repo-url>`).

Notes:
* Pass `--type worker` to `heroku run`. `heroku.yml` builds only a worker image, so a plain
  `heroku run` has no image to start and hangs.
* Heroku dynos have no fixed outbound IP. If the ClickHouse Postgres service uses an IP
  allowlist, open it for the migration window or run on a VM with a fixed IP.
* A standard-2x dyno is enough for most databases. chmig streams data and keeps
  nothing locally, so dyno memory doesn't grow with database size.

### Run anywhere else

```bash
pip install .            # Python 3.10+, needs pg_dump/psql >= the source server version
# or
docker build -t chmig . && docker run -d --restart unless-stopped -e SOURCE_URL -e TARGET_URL chmig chmig run
```

```bash
export SOURCE_URL="postgresql://owner:...@<source-host>:5432/db"     # the primary, not a follower
# on Heroku: export SOURCE_URL="$(heroku config:get DATABASE_URL -a your-app)"
export TARGET_URL="postgresql://postgres:...@<host>:5432/postgres?sslmode=require"  # direct port, not PgBouncer
```

## Commands

For a real migration, follow [RUNBOOK.md](RUNBOOK.md): the checks to run before
setup, the ground rules while sync runs, the cutover checklist and the recovery
steps. The commands in order:

```bash
chmig preflight             # read-only; FAIL items must be fixed first, CONFIRM items need --accept <code>
chmig check-keys            # optional: setup runs it too. amcheck + heap scan for corrupt primary keys
chmig setup                 # check keys, schema copy, defer secondary indexes, install capture triggers
chmig copy --workers 4      # chunked copy (parallel, resumable), then parallel index rebuild
chmig sync                  # leave running; applies queued changes continuously
chmig run                   # or: one long-running worker that does copy + sync and resumes after restarts
chmig status                # phase, copy progress, queue depth / size
chmig verify               # any time; exact even while the source takes writes (pauses sync while it hashes)

# Cutover (put the app in maintenance mode first)
chmig cutover
#   REVOKE every write grant on the migrated tables, from every role, group
#   role and PUBLIC (no role list needed) -> wait for older transactions ->
#   final drain -> sync every sequence -> verify. Then repoint the app.
#   If anything fails after the freeze, cutover restores the source's writes
#   itself before exiting.
#   --fence read-only instead makes the database read-only for new sessions and
#   ends the writer roles' sessions. A pooler such as PgBouncer overrides it, so
#   it does NOT block writes made through one: stop the app's writes first.
chmig revert                # if needed: restores writes on the source (exact original grants)
chmig cleanup --target-too  # drop triggers + _chmig from the source, and bookkeeping from target
```

**During the migration, don't run DDL on the source.** That means no migrations,
no new tables and no new indexes. Tables created after `setup` are reported
and *not* replicated.

| Option | Default | Notes |
|---|---|---|
| `--schema` | all app schemas | repeatable |
| `--exclude-table schema.table` | none | repeatable |
| `copy --workers` | 4 | parallel chunk streams |
| `copy --chunk-mb` | 128 | heap per chunk; large tables are split across workers |
| `copy --consistent-snapshot` | off | read every chunk from one exported snapshot. Only for small databases: it stops vacuum on the source for the whole copy |
| `copy --index-workers / --maintenance-work-mem` | 4 / 1GB | deferred index rebuild |
| `setup --no-defer-indexes` | off | keep indexes during the copy (slower copy) |
| `setup --lock-timeout` | 3s | per-table trigger install, retried with backoff |
| `sync --batch` | 20000 | max keys per table per round |
| `run --auto-setup` / `CHMIG_AUTO_SETUP` | off | worker runs setup itself on first boot |
| `CHMIG_COPY_WORKERS` / `CHMIG_INDEX_WORKERS` / `CHMIG_CHUNK_MB` / `CHMIG_CONSISTENT_SNAPSHOT` | 4 / 4 / 128 / off | worker equivalents of the copy flags |

## What gets created on the source

* The schema `_chmig`, holding one key-only delta table per migrated table,
  the trigger functions, and `truncates`/`revoked`/`tables` bookkeeping.
* The triggers `chmig_ins`, `chmig_upd`, `chmig_updkey`, `chmig_del` and
  `chmig_trunc` (or `chmig_row` on partitioned parents) on each migrated table.

`chmig cleanup` removes all of it. To do it by hand: `DROP SCHEMA _chmig CASCADE;`
and then check that `SELECT count(*) FROM pg_trigger WHERE tgname LIKE 'chmig_%'`
returns 0.

## Tests

```bash
tests/run-local-pg.sh     # starts throwaway source/target servers on :5433/:5434
pip install -e '.[test]' && pytest -q
PYTHONPATH=. python bench/trigger_overhead.py postgresql://postgres@localhost:5433/postgres
```

The end-to-end test runs setup, copy and sync while a writer thread runs
single-row and bulk DML, primary-key changes, cross-partition moves, writes
straight into a leaf partition, a unique-value swap, FK cascades and
TRUNCATEs, and writes through a second app credential. It then cuts over,
checksum-verifies every table, checks that both credentials are frozen,
reverts and cleans up.

## License

Apache License 2.0. See [LICENSE](LICENSE).
