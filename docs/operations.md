# Operations: install, user service, CLI/observability, logs

## Install & user service (`gabbyd.service`)

Artifacts in the repo:

- `packaging/gabbyd.service` — user-level systemd unit (installed to
  `${XDG_CONFIG_HOME:-~/.config}/systemd/user/gabbyd.service`). Runs
  `%h/.local/bin/gabbyd --check` as `ExecStartPre` (hard-fails on stale/newer
  schema or invalid config) then `%h/.local/bin/gabbyd` with
  `GABBY_HOME=%h/.gabby`, `RUST_LOG=info`, `Restart=on-failure`.
- `scripts/install.sh` — installs `gabbyd`/`gabby` binaries into
  `$GABBY_BIN_DIR` (default `~/.local/bin`), creates `$GABBY_HOME` (0700) and
  installs `config.example.toml` only if `config.toml` is missing (preserves
  existing config; 0600), runs `gabbyd --check`, installs the user unit, runs
  `systemctl --user daemon-reload`, and optionally `--enable` / `--start`.
  It touches **only** Gabby-owned paths; it never modifies
  `loom-serve-live.service`, `~/workspace` systemd configs, model files, or
  the Loom stack.

```sh
./scripts/ci.sh                         # build + 16 test targets + version smoke
./scripts/install.sh                    # install binaries/config/unit (no enable/start)
./scripts/install.sh --enable --start   # install, enable, start/restart gabbyd.service
systemctl --user status gabbyd.service
systemctl --user journalctl -u gabbyd.service -f   # or: journalctl --user -u gabbyd.service -f
curl -fsS http://127.0.0.1:8090/v1/health
gabby --home "$HOME/.gabby" status
```

Defaults: public protocol/debug UI `http://127.0.0.1:8090/` (HTTP + `/v1/ws` +
`/v1/events` SSE), Unix socket `$GABBY_HOME/run/gabbyd.sock` (0600), canonical
daemon log `$GABBY_HOME/logs/gabbyd.jsonl`, per-session ledger
`$GABBY_HOME/personas/<persona>/sessions/<session>/log.jsonl`, pid
`$GABBY_HOME/run/gabbyd.pid`. Persistent Loom stays on
`http://127.0.0.1:8080` (`loom-serve-live.service`); Gabby only talks to it
over HTTP using logical aliases in `config.toml`:

```toml
[loom]
endpoint = "http://127.0.0.1:8080"
[aliases.chat]          # Qwen4 256K production deployment, preset fp8-paged-dflash2
deployment = "Qwen/Qwen4-35B-A3B"
preset = "fp8-paged-dflash2"
[aliases.quick-asr]     # Granite quick ASR (GPU0), preset default
deployment = "ibm-granite/granite-speech-5.0-470m-turboctc"
preset = "default"
[aliases.quality-asr]   # Qwen3-ASR 1.7B quality ASR (GPU0), preset cold
deployment = "Qwen/Qwen3-ASR-1.7B"
preset = "cold"
[aliases.tts]           # Qwen3-TTS 1.7B (GPU0), preset custom, default voice attribute
deployment = "Qwen/Qwen3-TTS-12Hz-1.7B"
preset = "custom"
[aliases.tts.attributes]
voice = "ryan"
```

`config.example.toml` also documents `[turn]` timeouts/tool step cap/feedback
thresholds and `[context] max_tokens=262144 soft_ratio=0.80 hard_ratio=0.90
output_headroom_tokens=32768`.

### Restart / session rehydration

`systemctl --user restart gabbyd.service` stops only `gabbyd` and starts it
again. Listeners bind from `config.toml` and re-read state from
`$GABBY_HOME`; sessions, histories, snapshots, archives, queue rows, revisions,
artifacts, settings metadata, tool state, and feedback catalog live in SQLite/
session files and are preserved. On open the store runs crash recovery:
`turn_records.status=running → interrupted` (`turn.interrupted`), transcribing
utterances → `interrupted`, active queue entries → `queued`
(`utterance.requeued`) so no incomplete work is hidden. TTS playback is
in-memory and stopped on restart; clients reconnect with `attach {persona_id,
session_id, since_rev}` to replay session-log events or get a fresh snapshot.

`loom-serve-live.service` is never restarted by Gabby install/runbook
operations; verify it stays `active` with all four deployments `ready` before/after
smokes. If the Loom checkpoint/session cache was lost (e.g. Loom restart), the
next turn/extension enters explicit `RebuildingContext` from canonical
history/blob and emits `context.rebuilding`/`context.rebuilt` (or
`context.rebuild_failed` if Loom is still unavailable).

## CLI (`gabby`)

All commands accept `--home DIR` (default `$GABBY_HOME` or `~/.gabby`),
`--config FILE` (default `$GABBY_HOME/config.toml`), and `--json` for
machine-readable output (agents/scripts). Exit codes: 0 success, 1 runtime/
store/health error, 2 usage/config output.

| Command | Purpose |
|---|---|
| `gabby status` | Offline home/config/daemon inspection: pid/running, config + daemon alias validity, schema version validity (all personas), personas/session counts, aliases, listen/endpoint, log path+bytes, socket presence. |
| `gabby health` | Live Loom readiness via configured aliases (`/v1/status`); exits 1 unless all aliases ready. |
| `gabby db status [--persona ID]` | Read-only in-database schema version + applied migrations. |
| `gabby db upgrade [--persona ID]` | Ordered transactional migrations with per-persona backup; refuses newer/unknown/checksum mismatch (see `docs/schema-upgrade.md`). |
| `gabby persona create/list/show` | Persona admin (`create` writes; list/show read-only). |
| `gabby session create/list/show/fork/bootstrap` | Session admin and inspection; `list`/`show` open the datastore **read-only** so they never trigger recovery on a live daemon's active turn/queue. `create`/`fork`/`bootstrap` write the store and should be run with the daemon stopped for that persona (or use the public protocol commands while running). `show` includes session record, history, queue, context revisions, turn records, surfaces, session events. |
| `gabby log [--daemon] [--persona P --session S] [--limit N] [--follow]` | Tail/follow canonical daemon `gabbyd.jsonl` (default) or a session's `log.jsonl`; `--json` preserves raw JSONL lines, human mode formats time/level/event/ids/fields or `#rev type data`; `--follow` polls for appended lines (log rotation deferred). |
| `gabby watch [--persona P --session S] [--interval-ms N] [--once] [--limit N]` | Periodic local status, or per-session diagnostics (queue counts/active entries, context_rev, history count/last type, context revisions, turn status counts, recent events) via read-only store; `--json` emits compact JSON per tick. |
| `gabby queue PERSONA SESSION` | Read-only queue state counts + ordered entries. |
| `gabby compaction PERSONA SESSION` | Read-only compaction diagnostics: current context rev/checkpoint/tokens, history size/last record, current blob chars/bytes/preview/metadata, compaction context revisions, archive filenames, event counts (scheduled/started/committed/failed/forced/emergency), last compaction event. |

Live protocol diagnostics are also available over the public protocol:
`context_stats` (thresholds, headroom, cache state, context revisions,
compaction stats/last/active, usage), `log_tail {limit}` (daemon log tail for
agents), `snapshot`/`attach` (`SessionView` with active turn/capture/compaction,
queue, bindings, utterances/revisions, last events), and the debug web UI.

## Logs & observability

- `$GABBY_HOME/logs/gabbyd.jsonl`: canonical structured JSONL daemon log
  (0600) with timestamp/level/component/event, correlation ids
  (`persona_id`, `session_id`, `turn_id`, `utterance_id`, `request_id`,
  `job_id`, `playback_id`, `barge_in_id`, `conn_id`), bounded fields. Every
  command, capture, ASR/TTS job, turn phase, tool, budget decision, compaction,
  cache event, failure/error, and state-machine reject is logged with
  structured fields; `RUST_LOG` tracing also mirrors to stderr/journal.
- Per-session `log.jsonl`: append-only typed event ledger (`v:1, event_id,
  session_id, rev, time, type, data`) used for live WS/SSE delivery, attach
  replay/gap detection, and `gabby log --session`. Ephemeral instructions,
  reasoning, tool scratch, and control markup never appear here or in history;
  playback PCM is broadcast live-only (`live_only`, rev 0) and never persisted.
- Loom session keys/checkpoints are persona-scoped (`gabby-<persona>--<session>`,
  hash-based checkpoint names) so multiple personas can share session ids;
  Loom request/usage/timings, checkpoints, ASR/TTS timings and playback frame
  counts, token budget/compaction statistics, and tool outcomes are recorded
  in events/logs for tuning.
- No log rotation in v0 (deferred by design); watch file sizes if running long
  sessions, or rotate externally while the daemon is stopped.


## M7 live verification (2026-12-28, running `gabbyd.service`)

- `./scripts/ci.sh` passes 16/16 test targets (added `schema_upgrade_test`
  running real built `gabbyd`/`gabby` binaries against v0/v99 fixtures and
  verifying refusal, upgrade, idempotency, read-only inspection safety, and
  CLI JSON diagnostics) + version smoke.
- `./scripts/install.sh --enable --start` installed
  `~/.local/bin/{gabbyd,gabby}`, preserved/created `~/.gabby/config.toml`
  from `config.example.toml`, installed/enabled/started
  `~/.config/systemd/user/gabbyd.service`; service `active`/`enabled`,
  `http://127.0.0.1:8090/` HTML/JS/health served; `gabby status` reports
  daemon running, schema ok v1, aliases chat/quick-asr/quality-asr/tts.
  `loom-serve-live.service` remained active with all four deployments `ready`
  throughout (never restarted/touched).
- Scripted public-protocol client (`/v1/protocol` + `/v1/events` SSE) against
  the running service (persona `final5`, session `s1`):
  - static/health checks passed; UI includes turn/barge-in/compaction/playback
    knobs (`10,326` byte HTML, `45,750` byte JS).
  - espeak WAV upload `utt-2d19…`: `170,992` bytes, `3876 ms`; `quick-asr`
    (Granite) transcript "Gabby, my favorite drink is green tea. Please
    remember that." and `quality-asr` (Qwen3-ASR) revision "My favorite drink
    is green tea. Please remember that."; quality selected with
    `context_dirty:false`.
  - automatic Qwen4 `chat` turn: automatic `feedback.cue` `thinking` spoken
    via TTS (`playback.started`/`finished` kind feedback), tool
    `turn.finish` started/finished, `response.final` speak "Got it — green tea
    is your favorite drink!" voice `ryan`, `response.final → context.committed`
    in `0.007 s`, response TTS playback started before extension completed,
    extension ack clean `checkpoint.pinned`; canonical history user_text is
    the corrected quality transcript (no markup/ephemeral leakage).
  - barge-in during a long-story turn: `pre_commit_cancel`, `barge_in.recorded`
    rev2 "Actually, just agree: green tea is great."; history
    `[turn, barge_in]`.
  - fork `s1-fork` at rev2, `session_switch` moved `mic1` to fork, fork turn
    "Your favorite drink is green tea."; admin forced `context_compact` →
    `context.compaction.committed` rev4 post-tokens `1230`, summary `169`
    bytes, archive `sessions/s1-fork/history-archive/3.jsonl`,
    `cache_rebuilt:false`, `cache_error:null`; follow-up turn "Your favorite
    drink is green tea — and I agree, it's great!"; fork history
    `[compaction, turn]`; no `context.rebuilding`/`context.rebuild_failed`/
    `error` events (clean extension acks after line-discipline + reworded
    extension prompt fix).
  - `systemctl --user restart gabbyd.service`: MainPID `821785 → 822655`,
    service active, history intact, snapshot `s1-fork` context_rev 5
    checkpoint `gabby-1a48e2132dd87efe-r5`, follow-up turn "Ok!"; CLI
    read-only `session show` (`ctx_rev 6`, 3 history records, 87 events),
    `watch --once` (`turns completed 3`), `compaction` (`scheduled 1, started
    1, committed 1, failed 0, forced 1, emergency 0`, archives `["3.jsonl"]`),
    daemon log tail formatted; service memory `VmRSS≈20,928 kB`,
    `VmHWM≈20,928 kB`, `Threads=65`.
  - Additional live issues found and fixed before this clean run: Loom chat
    validation requires a user query in blob-only/extension requests
    (ephemeral user ack prompt/placeholder count); extension ack requests
    include the v1 line discipline and reworded instruction/user prompt so
    Qwen4 emits `<context-ack/>` instead of refusing/silence; Loom
    session/checkpoint keys are persona-scoped (`gabby-<persona>--<session>`)
    so identical session ids across personas no longer collide in the
    deployment-wide checkpoint namespace.
