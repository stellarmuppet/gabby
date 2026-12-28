# Schema upgrade runbook (`gabby db upgrade`)

Gabby stores an explicit schema identity **inside** every persona datastore
(`$GABBY_HOME/personas/<persona_id>/persona.db`):

- `schema_meta(id=1, schema_version, updated_at)` — current in-database schema
  version (currently required `SCHEMA_VERSION = 1`).
- `schema_migrations(version, migration_id, checksum, applied_at, description)`
  — ordered applied migrations with checksums of migration id/version/SQL; the
  current build ships `001_initial_schema`.

The daemon never auto-upgrades and never silently continues on a mismatched
datastore.

## Refusal behavior

`gabbyd` (and `gabbyd --check`) runs `verify_home_schemas` over every existing
persona database before binding listeners. It refuses, logs a structured
`daemon.schema_invalid` record to `$GABBY_HOME/logs/gabbyd.jsonl`, prints the
error, and exits with code **2** when any datastore is:

- missing/uninitialized schema metadata (`schema_version` absent or `0`),
- older than the daemon's required version (`SchemaTooOld`, e.g. v0 fixture or
  a future v1→v2 datastore before upgrade),
- unknown/newer than the daemon supports (`SchemaTooNew`, e.g. v99),
- inconsistent or checksum-mismatched (`SchemaChecksumMismatch` /
  `SchemaInconsistent` — applied migration rows do not match built-in
  migrations).

`gabby db status [--persona ID] [--json]` reports the in-database version and
applied migrations read-only without mutating anything.

`gabby db upgrade [--persona ID] [--json]` refuses newer/unknown/inconsistent
schemas; refuses missing persona dirs; for an older version it:

1. verifies applied migration checksums and refuses unknown/tampered history;
2. checkpoints WAL and copies an existing non-empty database to a private 0600
   backup (`persona.db.bak.v<old>[.<timestamp>]`) before changing anything;
3. applies all pending migrations in one `BEGIN IMMEDIATE … COMMIT`
   transaction and records `schema_meta`/`schema_migrations` rows; a failing
   migration rolls back completely leaving the old version effective;
4. is idempotent: re-running on an up-to-date database is a no-op with no
   backup.

After upgrading, start/restart `gabbyd.service`. If the upgrade fails, the old
database remains valid and the backup file is retained for diagnosis/restore
(stop the daemon, restore the backup over `persona.db`, restart).

## Procedure (fixture or real datastore copy)

Always exercise upgrades on a **copy/fixture** first and keep the persistent
`loom-serve-live.service` untouched (Gabby only uses it over HTTP):

```sh
# 1. Inspect current versions (read-only, safe while daemon runs)
gabby --home "$HOME/.gabby" --json db status

# 2. Verify daemon refusal on a stale/uninitialized or newer fixture
export GABBY_HOME=/path/to/fixture-home
gabbyd --check; echo "exit=$?"          # expect exit 2 + daemon.schema_invalid log
gabby --json db upgrade                 # expect refusal for newer/unknown

# 3. Upgrade the fixture copy (ordered migrations, backup, transaction)
gabby --json db upgrade
gabby --json db status                  # version now equals required version

# 4. Daemon now starts cleanly against the upgraded copy
gabbyd --check; echo "exit=$?"          # expect exit 0
```

The automated test `tests/schema_upgrade_test.rs` creates temporary fixtures
and invokes the real built binaries:

- **stale/uninitialized fixture (v0)**: `gabbyd --check` exits 2 with a
  `daemon.schema_invalid` record in `logs/gabbyd.jsonl`; `gabby db upgrade`
  applies `001_initial_schema`, creates a backup only if the DB was non-empty,
  `gabby db status` reports required version; `gabbyd --check` then exits 0.
- **unknown-newer fixture (v99)**: `gabbyd --check` exits 2 with
  `daemon.schema_invalid`; `gabby db upgrade` refuses and leaves the fixture
  at v99 (no data mutation).
- **fixture copy upgrade**: a v0-with-data copy vs fresh copy upgrades
  successfully transactionally; checksum mismatch is rejected (unit tests in
  `tests/store_schema_test.rs` cover transactional failure rollback, checksum
  tampering, corrupt records, and recovery fixtures).

## Restart/upgrade checklist

1. `systemctl --user stop gabbyd.service` (only Gabby; never stop
   `loom-serve-live.service`).
2. Back up `$GABBY_HOME` (or rely on `gabby db upgrade` per-persona backups).
3. `gabby db status` → `gabby db upgrade` → `gabby db status`.
4. `gabbyd --check` (must exit 0; hard-fails on stale/newer/invalid schemas).
5. `systemctl --user start gabbyd.service`; verify
   `curl http://127.0.0.1:8090/v1/health` and
   `gabby --home "$HOME/.gabby" status` (sessions/histories/snapshots and
   profile live in `$GABBY_HOME` and are preserved; incomplete pre-upgrade
   turns/active queue entries are recovered to explicit `interrupted`/
   `requeued` states on daemon open).
6. Logs: `$GABBY_HOME/logs/gabbyd.jsonl` + per-session `log.jsonl`; no log
   rotation in v0 (deferred).
