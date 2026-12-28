# Repository layout

Created 2026-12-27 as the fresh owned repo `stellarmuppet/gabby`
(`sources/gabby`); M0 foundation landed 2026-12-28 (`sw-ec0.1`), M1
persona/session store (`sw-ec0.2`), M2 Loom backend port + control-channel
codec (`sw-ec0.3`), M3 public protocol gateway + utturn capture/ASR + debug UI
shell (`sw-ec0.4`), and M4 turn loop + control/tool integration + feedback +
TTS speech actor + context commit/extension + full debug UI (`sw-ec0.5`), and
M5 cooperative cancel/interrupt/barge-in + finish-turn switch + fork/bootstrap/
persona switching (`sw-ec0.6`), and M6 token budgeting + cooperative/forced
compaction transaction (`sw-ec0.7`), and M7 packaging/user service/CLI/schema
runbook/full live smoke (`sw-ec0.8`).

## Layout

```
MODULE.bazel / .bazelrc / .bazelversion   Bazel bzlmod + rules_rust + crate_universe specs
Cargo.Bazel.lock                          crate_universe Cargo-format lockfile (no Cargo.toml)
BUILD.bazel                               root exports
config.example.toml                       example config with logical model aliases
src/                                      unified Rust library `//src:gabby`
  lib.rs                                  crate root and module map
  config/                                 settings (config.toml/aliases), home layout, JSONL logging
  core/                                   state-machine trait, exhaustive harness, JobMachine,
                                          SurfaceBindingMachine, CaptureMachine, SessionMachine,
                                          feedback catalog/throttle, outcome validation,
                                          Cancelling/BargeInRecording/Compacting,
                                          budget evaluation, compaction transaction
  control/                                schema-driven v1 control-channel codec, line discipline
  protocol/                               v1 history/session-log JSONL record schemas; public protocol later
  store/                                  persona SQLite schema/migrations, session files/snapshots,
                                          utterances/revisions/artifacts, queue/turns/tool/feedback, recovery
  loom/                                   LoomBackend port, HTTP/SSE adapter, alias registry, cache/checkpoint
                                          manager, canonical history renderer, SSE parser, fake Loom fixture
  daemons/                                gateway transport, session turn runner, speech actor,
                                          capture/WAV helpers
bin/                                      `gabbyd` gateway daemon + `gabby` admin/inspection/health/log/watch CLI
packaging/gabbyd.service                  user systemd unit
scripts/{ci,install}.sh                   CI checks + install-user-service script
tests/                                    state-machine/store/control/loom/daemons/gateway/turn/M5 tests + skeleton test
web/                                      debug-quality UI shell (public protocol only: /v1/ws)
docs/                                     design snapshot, build, state-machines, skeleton notes
scripts/ci.sh                             Bazel build/test + version smoke checks
```

The codebase is one unified Rust project built with canonical Bazel Rust rules
(`rules_rust`), not a Cargo workspace/crate farm. Architectural layering is by
module/API first; later milestones may split Bazel library targets where it
enforces boundaries (e.g. `loom` port vs HTTP adapter vs future in-process
adapter). Third-party crates are limited to the confirmed base capability list
in `docs/build.md`; M0 wired serde/serde_json/toml/thiserror/time/clap/tracing/
tracing-subscriber/tempfile; M1 added rusqlite (bundled), uuid, sha2; M2 added
tokio, reqwest (no TLS), futures-util, base64; M3 added hyper, hyper-util,
http-body-util, tokio-tungstenite (handshake only), bytes.

## Verify

```sh
cd /home/stella/media-hub-ws/sources/gabby
./scripts/ci.sh
# or with the managed workspace Bazel:
/home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel test //...
```

Expected: `//tests:{skeleton,config,logging,state_machine,store_schema,store_session,store_data,control_codec,loom_render,loom_http,loom_cache,daemons_state,gateway,turn_state,turn_gateway,schema_upgrade}_test`
pass;
`//bin:gabbyd` and `//bin:gabby` build and report `--version` `0.1.0`. The
persistent `loom-serve-live.service` on `127.0.0.1:8080` is the local Gabby
backend; see the workspace design and goal prompt.
