# Gabby

**Gabby** is a dedicated real-time agent harness for assistant/companion
interaction with a local LLM (`chat` alias via `loom-serve`) and utterance-level
speech models. It is an owned `stellarmuppet` project, written in Rust as a
single unified Bazel codebase laid out like a C++ project.

Current status: **M0 foundation** (epic `sw-ec0`, task `sw-ec0.1`): dependency
gate confirmed, config/home layout, canonical JSONL logging, CLI/daemon
skeleton, and the pure state-machine runtime/trait + exhaustive edge-test
harness. The design snapshot is `docs/design.md`; the canonical design lives in
the workspace at `/home/stella/media-hub-ws/docs/design/gabby.md`.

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
./bazel-bin/bin/gabbyd --check            # validates config, creates private home layout + logs/gabbyd.jsonl
./bazel-bin/bin/gabby status              # human-friendly status (add --json for machines)
```

`GABBY_HOME` overrides the home directory (default `~/.gabby`), `--home DIR`
overrides both, and `--config FILE` selects a config file explicitly.
`gabbyd` validates that all logical aliases (`chat`, `quick-asr`, `quality-asr`,
`tts`) are mapped in config; a plain `gabbyd` invocation refuses with exit code
3 in M0 (network/gateway/session services arrive in M3+). `gabby db upgrade`
and `gabby persona ...` are explicit M1 stubs (exit code 3).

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
- [docs/skeleton.md](docs/skeleton.md) — repository layout and verification
- License: Apache-2.0 (`LICENSE`, `NOTICE`)
