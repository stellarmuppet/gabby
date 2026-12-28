# Persona/session store (M1)

Implementation: `src/store/` (`mod.rs`, `schema.rs`, `files.rs`, `sessions.rs`,
`utterances.rs`, `queue.rs`) and versioned records in `src/protocol/records.rs`.
Design references: §4, §4.1–§4.3, §6.5–§6.6, §12.

## Layout (per persona under `$GABBY_HOME/personas/<persona_id>/`)

```text
persona.db                       SQLite (WAL, foreign keys ON, 0600)
persona.db.bak.v<old>[.<ts>…]    pre-upgrade backup (0600, only when upgrading existing db)
artifacts/audio/<utterance_id>.<ext>
sessions/<session_id>/
  system.txt, turn_suffix.txt    authoritative editable text files
  history.jsonl                  canonical current context (v:1 records)
  log.jsonl                      append-only session event ledger (v:1 envelopes)
  history-snapshots/<rev>.jsonl  immutable snapshot per committed context rev (0 = empty)
  history-archive/<rev>.jsonl    pre-compaction history audit
```

Directories are created/kept 0700; files 0600. Paths stored in SQLite
(`system_path`, `history_path`, `snapshot_path`, `audio_path`, ...) are
relative to the persona directory.

## In-database schema version and migrations

- `schema_meta(id=1, schema_version, updated_at)` and
  `schema_migrations(version, migration_id, checksum, applied_at, description)`
  identify the datastore schema **inside** the database. Current required
  version: `SCHEMA_VERSION = 1` (`001_initial_schema`, checksum of migration
  id/version/SQL).
- `PersonaStore::open_required` / `open_persona` (daemon and migration
  consumers) **hard-fail** if the datastore is older (`SchemaTooOld`, including
  missing/uninitialized schema) or unknown/newer (`SchemaTooNew`), or if
  applied migration checksums/ids do not match (`SchemaChecksumMismatch` /
  `SchemaInconsistent`). There is no silent best-effort or auto-upgrade.
- `gabby db upgrade` (`upgrade_persona_db` / `PersonaStore::upgrade_at`):
  verifies checksums, refuses newer schemas, copies an existing non-empty
  database to a 0600 backup after a WAL checkpoint, then applies all pending
  migrations in one `BEGIN IMMEDIATE … COMMIT` transaction and records the
  version/checksum rows. A failing migration rolls back completely and leaves
  the old version effective. Re-running upgrade is a no-op with no backup.
- `gabby db status` / `schema_status` reports the in-database version and
  applied migrations read-only.
- `gabbyd --check` runs `verify_home_schemas` over every existing persona
  datastore and refuses older/newer/uninitialized schemas with a structured
  `daemon.schema_invalid` log and exit code 2.

### Tables (v1)

`personas`, `sessions` (kind `chat|controller`, seed kind
`empty|fork|context_blob|summary`, parent/fork/owned-chat links, context rev,
paths, checkpoint, token count, metadata), `surfaces` (persistent surface →
session binding), `utterances` (audio geometry/path/sha/bytes, revisions
pointers, status), `transcript_revisions` (immutable via API and SQLite
triggers), `session_queue` (durable entries with state, position,
coalesce/cancel groups), `context_revisions` (per-session committed rev index
with history sha256/snapshot path/checkpoint/token count/parent rev),
`context_blobs`, `turn_records`, `artifacts`, `tool_state`, `feedback_cues`.

## JSONL records (v1)

`src/protocol/records.rs`:

- `HistoryRecord` (internally tagged `type`): `turn` (turn_id, created_at,
  user_text, optional utterance_id, typed assistant outcome `speak {text,
  close_audio}` or `silence {close_audio}`, metadata), `barge_in` (user_text,
  optional utterance_id, metadata), `compaction` (summary_text, metadata). Each
  record carries `v: 1`; validation rejects unsupported versions, invalid
  RFC3339 timestamps, empty turn ids, and empty compaction summaries.
- `SessionEvent` (`log.jsonl`): `{v:1, event_id, session_id, rev, time, type,
  data}` with monotonic positive `rev`. Append-only (fsync per event).

## Session/context/fork/bootstrap APIs

- `create_session`: creates private session dirs/files (`system.txt`,
  `turn_suffix.txt`, empty `history.jsonl`/`log.jsonl`, empty snapshot 0) and
  the session row; logs `session.created`.
- `commit_context_rev`: encodes validated history records, writes the immutable
  `history-snapshots/<rev>.jsonl` (refuses overwrite), atomically replaces
  `history.jsonl`, inserts `context_revisions` and updates session
  `context_rev`/token count/checkpoint transactionally, logs `context.committed`.
  Compaction commits archive the previous history to
  `history-archive/<old_rev>.jsonl`. Failures keep old history effective.
- `update_session_metadata` replaces the session metadata map atomically and
  logs `session.updated` (used by `session_settings` voice/turn-signal tweaks).
- Text turns use an immutable `agent_correction` revision with
  `source_model:"user"` and metadata `origin:"user_text"`/`input_kind:"text"`
  (schema v1's revision-kind constraint stays unchanged).
- `open_persona_readonly(paths, persona_id)` opens a read-only handle with
  schema/migration verification but **without** crash recovery, for safe CLI/
  diagnostics inspection while the daemon owns active turns/queue entries
  (`gabby session show/watch/queue/compaction`, `log` read files directly).
- Read APIs: `read_history`, `read_history_snapshot`, `read_session_events`,
  `list_context_revisions`, `archive_history_snapshot`.
- `fork_session`: copies source snapshot(s) up to the chosen `context_rev`
  (default latest) into an independent new session (independent
  `history.jsonl`, snapshots, log, checkpoint); sets `seed_kind = fork`,
  `parent_session_id`, `fork_context_rev`; system/turn-suffix copied or
  overridden; logs `session.forked`. `context_rev = 0` yields an empty fork.
- `bootstrap_session`: `Empty` seed (also logs `session.bootstrapped`),
  `ContextBlob`/`Summary` seed writes a single canonical `compaction` record
  as rev 1, snapshot/context revision, and a `context_blobs` row; logs
  `session.bootstrapped` + `context.committed`.
- `SessionCheckpointHook` (fork/rebuild seam): `fork_checkpoint` receives
  source/new session, rev, selected source checkpoint, persona id and may
  return the new session's checkpoint name; `request_rebuild` can be invoked
  via `request_checkpoint_rebuild` and stores/logs `context.rebuilt`.
  `NullCheckpointHook` returns `None` (M2 Loom adapter implements the hook).

## Utterances, revisions, artifacts, queue, turns

- `store_audio_artifact(utterance_id, ext, bytes)` writes private
  `artifacts/audio/<id>.<ext>`, records an `artifacts` row with sha256/bytes/
  media type; `create_utterance` records the utterance link/geometry/status and
  logs `utterance.captured` (or `utterance.draft`).
- `add_transcript_revision` inserts an immutable `quick_asr`/`quality_asr`/
  `agent_correction` revision (text in its own field, provenance in
  `source_model`/`source_ref`); quick ASR sets `quick_asr_revision_id`; the
  first revision is auto-selected. `select_transcript_revision` updates the
  pointer, returns `context_dirty` when the utterance appears in committed
  history, and logs `transcript.revised`.
- `enqueue_utterance` assigns monotonic `position`; `activate_next_queued`,
  `complete_queue_entry`, `cancel_queue_entry`, `cancel_queue_group` (queued
  entries in a cancel group), `coalesce_queue_group` (keeps earliest queued
  entry, marks later ones `coalesced` with `coalesced_into`); all log
  `utterance.queued/dequeued/completed/cancelled/coalesced`.
- `start_turn`/`finish_turn` record queryable turn projections and log
  `turn.started/completed/failed/interrupted/cancelled`.
- `set_tool_state`/`get_tool_state`/`list_tool_state`/`delete_tool_state` and
  typed `feedback_cues` CRUD (`FeedbackChannels` spoken/displayed/both).

## Crash/restart recovery

`open_required` runs `recover_incomplete` (idempotent, report exposed via
`PersonaStore::recovery_report`):

- `turn_records.status = 'running'` → `interrupted`, `ended_at` set,
  metadata `recovered: "interrupted"`, log `turn.interrupted`;
- `utterances.status = 'transcribing'` → `interrupted`, log
  `utterance.interrupted`;
- `session_queue.state = 'active'` → `queued` (durable redelivery), metadata
  `recovered: "requeued"`, log `utterance.requeued`.

Canonical history, snapshots, revisions, and session context pointer are
preserved across restart. No half-open active job state remains.

## CLI (M1)

```sh
gabby [--home DIR] [--json] db upgrade [--persona ID]
gabby [--home DIR] [--json] db status [--persona ID]
gabby persona create ID [--display-name NAME]
gabby persona list
gabby persona show ID
gabby session create PERSONA SESSION [--display-name NAME] [--kind chat|controller]
    [--owned-chat SESSION] [--system-file FILE] [--turn-suffix-file FILE]
gabby session list PERSONA
gabby session show PERSONA SESSION [--json]
gabby session fork PERSONA SRC NEW [--display-name NAME] [--context-rev N]
    [--system-file FILE] [--turn-suffix-file FILE]
gabby session bootstrap PERSONA NEW --seed-file FILE [--seed-kind context_blob|summary]
    [--display-name NAME] [--kind chat|controller] [--owned-chat SESSION]
    [--system-file FILE] [--turn-suffix-file FILE]
```

Exit codes: 0 success, 1 runtime/store error, 2 usage/config error (clap usage
errors also exit 2).
