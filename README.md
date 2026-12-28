# Gabby

**Gabby** is a dedicated real-time agent harness for assistant/companion
interaction with a local LLM (`chat` alias via `loom-serve`) and utterance-level
speech models. It is an owned `stellarmuppet` project, written in Rust as a
single unified Bazel codebase laid out like a C++ project.

Current status: **M7 packaging, observability/CLI polish, schema-upgrade
runbook, gabbyd user service, full live utturn smoke** done — all milestones
**M0–M7** (`sw-ec0.1`–`sw-ec0.8`) complete. Delivered: human-confirmed base
dependencies (no frameworks) in one unified Bazel/Rust codebase; config/home/
JSONL logging/CLI; per-persona SQLite store with in-database schema version,
`gabby db upgrade` backups/migrations, daemon hard-fail, sessions/snapshots/
history/log v1, utterances/revisions/artifacts, durable queue, fork/bootstrap;
`LoomBackend` port + HTTP/SSE adapter, logical model aliases, canonical
history renderer, checkpoints/cache manager + `RebuildingContext`, schema-
driven streaming control-channel codec, fake Loom fixture, `gabby health`;
public protocol gateway HTTP/WS/SSE `:8090` + Unix socket, public-protocol
debug web UI, capture/surface machines, WAV artifacts, quick/quality ASR jobs,
immutable revisions/selection; turn/context SessionMachine + queue consumption,
ephemeral prompt assembly, typed tools + structured tool errors, feedback
catalog/automatic cues, TTS speech actor with live playback, canonical turn
commit + `<context-ack/>` extension/pin/rebuild; cooperative cancellation
scopes, interrupt/barge-in half-turn races, finish-turn session switching with
surface `Switching` transaction, fork/bootstrap/multi-persona; 256K token
budgeting (exact `input_tokens`, soft 80%/hard 90% + output headroom),
cooperative/forced/admin compaction with single context blob, archive/snapshot,
checkpoint rebuild, non-cancellable/not-bargable queue semantics and stats;
`gabbyd.service` user unit + `scripts/install.sh`, CLI `status`/`log --follow`/
`watch`/`queue`/`compaction`/`--json`, read-only inspection, schema-upgrade
runbook + binary fixture test, full live utturn smoke through the running
service. The design snapshot is `docs/design.md`;
the canonical design lives in the workspace at
`/home/stella/media-hub-ws/docs/design/gabby.md`.

## Quick start

```sh
cd /home/stella/media-hub-ws/sources/gabby
./scripts/ci.sh
```

Install the user service (only touches Gabby paths; never restarts
`loom-serve-live.service` or `~/workspace` systemd configs):

```sh
./scripts/install.sh --enable --start   # binaries -> ~/.local/bin, config -> ~/.gabby/config.toml (preserved if present), user unit -> ~/.config/systemd/user/gabbyd.service
systemctl --user status gabbyd.service
open http://127.0.0.1:8090/              # debug-quality web UI (public protocol only)
gabby --home "$HOME/.gabby" status       # human status (--json for agents)
gabby --home "$HOME/.gabby" health       # persistent Loom alias readiness (:8080)
```

Manual/foreground usage:

```sh
./bazel-bin/bin/gabby --version
./bazel-bin/bin/gabbyd --version
./bazel-bin/bin/gabbyd --check            # validates config/schema, creates private home layout + logs/gabbyd.jsonl (hard-fails exit 2 on stale/newer schema)
./bazel-bin/bin/gabbyd                    # run the public protocol gateway (HTTP/WS/SSE :8090 + Unix socket)
./bazel-bin/bin/gabby status              # daemon/config/schema/personas/log/socket status
./bazel-bin/bin/gabby --config config.example.toml health  # Loom alias readiness via /v1/status
```

`GABBY_HOME` overrides the home directory (default `~/.gabby`), `--home DIR`
overrides both, and `--config FILE` selects a config file explicitly.
`gabbyd --check` verifies every existing persona datastore schema and
hard-fails (exit 2) on older/uninitialized/unknown-newer/corrupt schemas
without auto-upgrading (`gabby db upgrade` is the explicit migration path; see
`docs/schema-upgrade.md`). A plain `gabbyd` invocation starts the gateway
listener (HTTP/WS/SSE `server.http_listen` default `127.0.0.1:8090`, Unix
socket `$GABBY_HOME/run/gabbyd.sock`, pid file, structured logs) and stops
cleanly on SIGINT/SIGTERM. Open `http://127.0.0.1:8090/` for the debug-quality
web UI (public protocol only: personas/sessions/fork/bootstrap/switch,
listen/stop/upload capture, transcripts/revisions/quality ASR, text/turn
controls, voice/feedback/earcon/silence, TTS WebAudio playback, queue, context
stats/checkpoint/cache/compaction, daemon log tail, live events, raw inspector).
CLI observability: `gabby log [--daemon|--persona P --session S] [--follow]`,
`gabby watch`, `gabby queue`, `gabby compaction` (read-only; see
`docs/operations.md`).

M1 admin CLI:

```sh
./bazel-bin/bin/gabby persona create alice --display-name Alice
./bazel-bin/bin/gabby persona list
./bazel-bin/bin/gabby persona show alice
./bazel-bin/bin/gabby db status
./bazel-bin/bin/gabby db upgrade
./bazel-bin/bin/gabby session create alice s1 --display-name "Chat One" \
    --system-file system.txt --turn-suffix-file turn_suffix.txt
./bazel-bin/bin/gabby session list alice
./bazel-bin/bin/gabby session show alice s1 --json
./bazel-bin/bin/gabby session fork alice s1 s2 --context-rev 1
./bazel-bin/bin/gabby session bootstrap alice s3 --seed-file summary.txt \
    --seed-kind context_blob
```

Exit codes: 0 ok, 1 runtime/store error, 2 usage/config error (clap usage
errors also exit 2). See `docs/store.md` for schema/migration/recovery/fork
semantics.

## Configuration and home layout

`config.example.toml` defines:

- `[server] http_listen` default `127.0.0.1:8090` (public protocol + debug UI)
- `[loom] endpoint` default `http://127.0.0.1:8080`
- `[context]` 256K context (`max_tokens = 262144`) with soft 80% (~209,715
  tokens) / hard 90% (~235,929 tokens) compaction thresholds, configurable
- `[aliases.<alias>] deployment / preset / optional endpoint / attributes`
  mapping logical aliases (`chat`, `quick-asr`, `quality-asr`, `tts`) to Loom
  backend deployments. Application code, state machines, and session data
  never embed precise model names.

Home layout (`$GABBY_HOME`, default `~/.gabby`; managed dirs 0700, files 0600):

```text
config.toml
logs/gabbyd.jsonl          # canonical structured JSONL log (append-only, no rotation v0)
run/{gabbyd.sock,gabbyd.pid}
personas/<persona_id>/
  persona.db
  artifacts/audio/
  sessions/<session_id>/
    system.txt, turn_suffix.txt, history.jsonl, log.jsonl
    history-snapshots/<context_rev>.jsonl
    history-archive/<context_rev>.jsonl
```

Canonical log record schema (`logs/gabbyd.jsonl`, `v: 1`): RFC3339 `ts`,
`level`, `component`, `event`, optional top-level correlation ids (`persona_id`,
`session_id`, `turn_id`, `utterance_id`, `request_id`), and a structured
`fields` object.

## Layout and principles

- One unified Rust codebase (`//src:gabby` plus `//bin:gabbyd`, `//bin:gabby`),
  module directories for core/control/protocol/store/loom/daemons/config;
  no Cargo workspace / crate farm.
- Pure state machines (`src/core`: `StateMachine`, `StepResult`, exhaustive
  harness, `JobMachine` reference) with typed rejects/actions; tokio actors are
  added in later milestones.
- Persona/session store (`src/store`): serialized SQLite (`persona.db`, WAL,
  foreign keys, 0700/0600), in-database schema version + ordered migrations
  with backup/transaction and daemon hard-fail, atomic private session files,
  immutable history snapshots, append-only session event ledger (v1 JSONL),
  fork/bootstrap/checkpoint hooks, durable queue, crash recovery.
- Confirmed base-capability crates only (see `docs/build.md`); no middleware/
  framework dependencies that own application behavior.
- Model names live only in config aliases (`chat`, `quick-asr`, `quality-asr`,
  `tts`); control signals are decoded at the innermost boundary into typed
  signals, never parsed out of free text by later layers.
- Debug-quality web UI uses only the public protocol.
- Local backend (provisioned): `loom-serve-live.service` at
  `http://127.0.0.1:8080` serving the Gabby stack; see the workspace design.

## Docs

- [docs/design.md](docs/design.md) — design snapshot (canonical workspace copy
  linked in docs/README.md)
- [docs/build.md](docs/build.md) — Bazel wiring, dependency gate record,
  repinning, CI
- [docs/state-machines.md](docs/state-machines.md) — pure state-machine
  pattern, harness, reference machine
- [docs/store.md](docs/store.md) — persona/session SQLite schema, migrations,
  JSONL records, fork/bootstrap/queue/recovery APIs, M1 CLI
- [docs/loom.md](docs/loom.md) — LoomBackend port, HTTP/SSE adapter, alias
  resolution, cache/checkpoint manager, history renderer, fake fixture, health
- [docs/control-channel.md](docs/control-channel.md) — versioned v1 control
  schema, streaming decoder, escaping/fail-closed rules, line discipline
- [docs/protocol-gateway.md](docs/protocol-gateway.md) — M3 public protocol
  (HTTP/WS/SSE + Unix socket), SessionView/attach/replay, capture/queue/ASR
  commands, surface/capture state machines, debug web UI
- [docs/operations.md](docs/operations.md) — install/`gabbyd.service`, defaults,
  restart rehydration, CLI/observability, logs
- [docs/schema-upgrade.md](docs/schema-upgrade.md) — schema upgrade runbook and
  refusal behavior
- [docs/compaction-budgeting.md](docs/compaction-budgeting.md) — M6 token
  budgeting, cooperative/forced compression transaction, archive/blob/
  checkpoint rebuild, queue/cancel semantics, stats/events/tests/live smoke
- [docs/barge-in-switching.md](docs/barge-in-switching.md) — M5 cooperative
  cancellation, interrupt/barge-in races, finish-turn session switching,
  fork/bootstrap, multi-persona, UI, tests/live smoke
- [docs/turn-loop.md](docs/turn-loop.md) — M4 turn/context state machine, queue
  consumption, prompt assembly, control/tool outcomes, feedback catalog, TTS
  speech actor, `<context-ack/>` extension/rebuild, full debug UI
- [docs/skeleton.md](docs/skeleton.md) — repository layout and verification
- License: Apache-2.0 (`LICENSE`, `NOTICE`)
