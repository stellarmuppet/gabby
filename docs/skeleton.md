# Repository layout

Created 2026-12-27 as the fresh owned repo `stellarmuppet/gabby`
(`sources/gabby`); M0 foundation landed 2026-12-28 (task `sw-ec0.1`) and M1
persona/session store landed 2026-12-28 (`sw-ec0.2`).

## Layout

```
MODULE.bazel / .bazelrc / .bazelversion   Bazel bzlmod + rules_rust + crate_universe specs
Cargo.Bazel.lock                          crate_universe Cargo-format lockfile (no Cargo.toml)
BUILD.bazel                               root exports
config.example.toml                       example config with logical model aliases
src/                                      unified Rust library `//src:gabby`
  lib.rs                                  crate root and module map
  config/                                 settings (config.toml/aliases), home layout, JSONL logging
  core/                                   state-machine trait, exhaustive harness, JobMachine
  control/                                control-channel codec placeholder (M2)
  protocol/                               v1 history/session-log JSONL record schemas; public protocol later
  store/                                  persona SQLite schema/migrations, session files/snapshots,
                                          utterances/revisions/artifacts, queue/turns/tool/feedback, recovery
  loom/                                   LoomBackend port placeholder (M2+)
  daemons/                                event-driven actors placeholder (M3+)
bin/                                      `gabbyd` daemon skeleton + `gabby` admin/inspection CLI
tests/                                    config/logging/state-machine/store tests + skeleton test
web/                                      debug-quality UI static skeleton (public protocol only)
docs/                                     design snapshot, build, state-machines, skeleton notes
scripts/ci.sh                             Bazel build/test + version smoke checks
```

The codebase is one unified Rust project built with canonical Bazel Rust rules
(`rules_rust`), not a Cargo workspace/crate farm. Architectural layering is by
module/API first; later milestones may split Bazel library targets where it
enforces boundaries (e.g. `loom` port vs HTTP adapter vs future in-process
adapter). Third-party crates are limited to the confirmed base capability list
in `docs/build.md`; M0 wired serde/serde_json/toml/thiserror/time/clap/tracing/
tracing-subscriber/tempfile; M1 added approved rusqlite (bundled), uuid, sha2.

## Verify

```sh
cd /home/stella/media-hub-ws/sources/gabby
./scripts/ci.sh
# or with the managed workspace Bazel:
/home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel test //...
```

Expected: `//tests:{skeleton,config,logging,state_machine,store_schema,store_session,store_data}_test`
pass;
`//bin:gabbyd` and `//bin:gabby` build and report `--version` `0.1.0`. The
persistent `loom-serve-live.service` on `127.0.0.1:8080` is the local Gabby
backend; see the workspace design and goal prompt.
