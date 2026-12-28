# Gabby

**Gabby** is a dedicated real-time agent harness for assistant/companion
interaction with a local LLM (`chat` alias via `loom-serve`) and utterance-level
speech models. It is an owned `stellarmuppet` project, written in Rust as a
single unified Bazel codebase laid out like a C++ project.

Current status: **M4 turn loop + full debug UI** done after **M0 foundation**,
**M1 persona/session store**, **M2 Loom backend + control codec**, and **M3
utturn input/protocol/debug UI shell** (epic `sw-ec0`, `sw-ec0.1`–`sw-ec0.5`):
M0 dependency gate/config/home/JSONL logging/CLI/state-machine harness; M1
per-persona SQLite store (in-database schema version + `gabby db upgrade`,
daemon hard-fail), session files/snapshots, history/log v1 records,
utterances/revisions/artifacts, durable queue, context revisions,
fork/bootstrap/checkpoint hooks, recovery; M2 `LoomBackend` port + HTTP/SSE
adapter, logical model aliases, canonical history renderer, cache/checkpoint
manager with explicit `RebuildingContext`, schema-driven streaming
control-channel codec, fake Loom fixture, `gabby health`; M3 public protocol
gateway (HTTP/WS/SSE `:8090` + Unix socket), public-protocol debug UI shell,
surface/capture state machines (`utturn` capture/upload → WAV → quick ASR,
quality ASR command), immutable transcript revisions/selection, durable queue
commands, ASR job machine/timeouts/cancel, live events/replay; M4 session/turn/
context state machine + queue consumption, ephemeral prompt assembly
(system/turn_suffix/TurnSignal/line discipline/history/tools/current
utterance), streaming model generation decoded through the inner-most control
codec, validated canonical outcomes (speak/silence/voice/earcon/feedback/
close-audio), typed tool dispatch (`utterance.quality_transcribe`,
`utterance.revise_transcript`, `session.switch`, `feedback.emit`,
`earcon.play`, `turn.finish`) with structured tool error results, feedback cue
catalog + automatic rate-limited progress cues + spoken TTS, TTS interaction/
speech actor emitting live playback events overlapping context maintenance,
canonical turn commit + snapshots, caller-side `<context-ack/>` extension hack
+ checkpoint pin/rebuild fallback, cooperative `turn_cancel`, `turn_text`
command, and full debug-quality web UI knobs (turn send/cancel, response/
voice/earcon/feedback/silence display, TTS WebAudio playback, feedback catalog
editor, session settings, fork/bootstrap, context stats/log tail, raw
inspector). The design snapshot is `docs/design.md`;
the canonical design lives in the workspace at
`/home/stella/media-hub-ws/docs/design/gabby.md`.

## Quick start

```sh
cd /home/stella/media-hub-ws/sources/gabby
./scripts/ci.sh
```

Install/config skeleton:

```sh
# Copy the example config (backend deployment ids/presets live only in config).
mkdir -p ~/.gabby && chmod 700 ~/.gabby
cp config.example.toml ~/.gabby/config.toml

./bazel-bin/bin/gabby --version
./bazel-bin/bin/gabbyd --version
./bazel-bin/bin/gabbyd --check            # validates config/schema, creates private home layout + logs/gabbyd.jsonl
./bazel-bin/bin/gabbyd                    # run the M3 public protocol gateway (HTTP/WS/SSE :8090 + Unix socket)
./bazel-bin/bin/gabby status              # human-friendly status (add --json for machines)
./bazel-bin/bin/gabby --config config.example.toml health  # Loom alias readiness via /v1/status
```

`GABBY_HOME` overrides the home directory (default `~/.gabby`), `--home DIR`
overrides both, and `--config FILE` selects a config file explicitly.
`gabbyd --check` also verifies every existing persona datastore schema and
hard-fails (exit 2) on older/uninitialized/unknown-newer schemas without
auto-upgrading. A plain `gabbyd` invocation starts the M3 gateway listener
(HTTP/WS/SSE `server.http_listen` default `127.0.0.1:8090`, Unix socket
`$GABBY_HOME/run/gabbyd.sock`, pid file, structured logs) and stops cleanly on
SIGINT/SIGTERM. Open `http://127.0.0.1:8090/` for the debug-quality web UI
shell (public protocol only: personas/sessions, listen/stop/upload capture,
transcripts/revisions/quality ASR, queue, live events, raw inspector).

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
- [docs/turn-loop.md](docs/turn-loop.md) — M4 turn/context state machine, queue
  consumption, prompt assembly, control/tool outcomes, feedback catalog, TTS
  speech actor, `<context-ack/>` extension/rebuild, full debug UI
- [docs/skeleton.md](docs/skeleton.md) — repository layout and verification
- License: Apache-2.0 (`LICENSE`, `NOTICE`)
