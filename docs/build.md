# Build, Bazel wiring, and dependency gate

Gabby is one unified Bazel/Rust project laid out like a C++ project (no Cargo
workspace or crate farm): `//src:gabby` library, `//bin:gabbyd` and
`//bin:gabby` binaries, `//tests:*` tests. Build tooling is `rules_rust` 0.76.2
(bzlmod) with the managed workspace Bazel 9.4.0; `scripts/ci.sh` uses the
managed tool path when present.

## Dependency gate confirmation (M0, 2026-12-28)

Human confirmation was requested and granted before adding any third-party
application crate (design §8/§12.8.1). The confirmed policy is **base
capabilities as dependencies, application behavior ours**:

- Prefer small, auditable, well-maintained base libraries pinned hermetically
  through Bazel `crate_universe`.
- Avoid "middleware"/framework dependencies that own application behavior
  (agent orchestrators, LLM SDKs, workflow/state-machine frameworks,
  opinionated web backends). Gabby's state machines, protocol, control codec,
  storage semantics, and turn/context logic stay in our code.
- Add a confirmed crate in the milestone that first uses it; remove/avoid
  unused deps. Any crate outside the approved list needs a new human
  confirmation.
- `tracing`/`tracing-subscriber` were explicitly included in the confirmation:
  canonical logs use Gabby's own JSONL schema (serde_json) while records are
  mirrored to `tracing` for stderr/systemd journal diagnostics.

### Approved base crate list

| Capability | Crates (confirmed) | Status |
|---|---|---|
| Serialization / JSON / TOML config | `serde` (derive), `serde_json`, `toml` 0.8 | **Wired in M0** |
| Typed errors | `thiserror` 2 | **Wired in M0** |
| Time / RFC3339 timestamps | `time` 0.3 (formatting, parsing, serde) | **Wired in M0** |
| CLI | `clap` 4 (derive) | **Wired in M0** |
| Structured logging plumbing | `tracing` 0.1, `tracing-subscriber` 0.3 (env-filter) | **Wired in M0** |
| Test/dev helpers | `tempfile` 3 | **Wired in M0** |
| SQLite | `rusqlite` (`bundled` builds SQLite via crate_universe build script) | **Wired in M1** |
| IDs / hashing | `uuid` 1 (v4, serde), `sha2` 0.11 | **Wired in M1** |
| Async runtime / net | `tokio` 1 (rt-multi-thread, net, io-util, sync, time, macros, fs) | **Wired in M2** (signal feature for daemon later) |
| HTTP/SSE client | `reqwest` 0.13 (json, stream, multipart; default-features=false, local HTTP, no TLS) | **Wired in M2** |
| Streaming helpers | `futures-util` 0.3 (sink, std) | **Wired in M2** (reqwest byte streams) |
| HTTP/WS/SSE server primitives | `hyper` 1 (http1/server), `hyper-util` 0.1 (server/http1/tokio), `http-body-util` 0.1, `tokio-tungstenite` 0.30 (handshake only, no TLS), `bytes` 1 | **Wired in M3** |
| Encoding | `base64` 0.23 (also used in M2 for SSE speech audio chunks) | **Wired in M2** |

No regex crate; no agent/LLM/state-machine/web-framework crates. The existing
`rules_rust` Bazel module is build tooling, not an application dependency.

## Bazel crate_universe wiring

`MODULE.bazel` declares the crate specs and one hub:

```python
crate = use_extension("@rules_rust//crate_universe:extensions.bzl", "crate")
crate.spec(package = "serde", version = "1.0.230", features = ["derive"])
# ...
crate.from_specs(
    name = "crates",
    cargo_lockfile = "//:Cargo.Bazel.lock",
)
use_repo(crate, "crates")
```

- There is deliberately **no `Cargo.toml`**; `Cargo.Bazel.lock` is only
  crate_universe's Cargo-format lockfile for resolved versions/checksums, and
  `MODULE.bazel.lock` carries the rendered crate resolution facts.
- BUILD targets depend on direct hub labels (`@crates//serde`, etc.); only the
  crates actually used by a target are listed in its `deps`.
- M0 wired `serde`, `serde_json`, `toml`, `thiserror`, `time`, `tracing`,
  `tracing-subscriber`, `clap`, `tempfile`; M1 added the approved `rusqlite`
  (bundled SQLite), `uuid`, and `sha2`; M2 added approved `tokio` (now with
  `signal`), `reqwest` (no TLS features), `futures-util`, `base64`; M3 added
  approved `hyper`, `hyper-util`, `http-body-util`, `tokio-tungstenite`
  (handshake only), and `bytes`, updating both lockfiles each time. M4 added
  no new crates (turn loop/TTS actor/control integration use the existing
  confirmed base set).
- `.bazelrc` uses `common --lockfile_mode=error`. After changing crate specs,
  repin explicitly and commit both lockfiles:

  ```sh
  CARGO_BAZEL_REPIN=true /home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel \
      mod deps --lockfile_mode=update
  ```

- Normal builds/tests/CI never repin; they verify the committed lockfiles.

## Verify

```sh
cd /home/stella/media-hub-ws/sources/gabby
./scripts/ci.sh
```

`scripts/ci.sh` builds `//bin:gabbyd` and `//bin:gabby`, runs `bazel test //...`
(`skeleton_test`, `config_test`, `logging_test`, `state_machine_test`,
`store_schema_test`, `store_session_test`, `store_data_test`,
`control_codec_test`, `loom_render_test`, `loom_http_test`,
`loom_cache_test` in M2, plus `daemons_state_test` and `gateway_test` in M3,
`turn_state_test` + `turn_gateway_test` in M4, and `schema_upgrade_test` in
M7), and smoke-checks both binaries' `--version` output.
