# Repository skeleton

Created 2026-12-27 as the fresh owned repo `stellarmuppet/gabby`
(`sources/gabby`). This is the bootstrap skeleton only; feature work is tasked
in the workspace beads tracker and described by the workspace goal prompt.

## Layout

```
MODULE.bazel / .bazelrc / .bazelversion   Bazel bzlmod + rules_rust setup
BUILD.bazel                               root exports
src/                                      unified Rust library `//src:gabby`
  lib.rs                                  crate root and module map
  core/ control/ protocol/ store/ loom/ daemons/ config/
bin/                                      `gabbyd` daemon + `gabby` CLI binaries
tests/                                    skeleton test (more state/edge tests per milestone)
web/                                      debug-quality UI static skeleton (public protocol only)
docs/                                     design snapshot + skeleton notes
scripts/ci.sh                             Bazel test checks (uses workspace tool root)
```

The codebase is one unified Rust project built with canonical Bazel Rust rules
(`rules_rust`), not a Cargo workspace/crate farm. Architectural layering is by
module/API first; later milestones may split Bazel library targets where it
enforces boundaries (e.g. `loom` port vs HTTP adapter vs future in-process
adapter). Third-party crate dependencies are deliberately not added yet: the
human must confirm dependency additions (base capabilities preferred; avoid
middleware/framework deps) per design §8/§12.

## Verify

```sh
cd /home/stella/media-hub-ws/sources/gabby
./scripts/ci.sh
# or with the managed workspace Bazel:
/home/stella/media-hub-ws/programs/hrx-system-tools/bin/bazel test //...
```

Expected: `//tests:skeleton_test` passes and `//bin:gabbyd`, `//bin:gabby`
build. The persistent `loom-serve-live.service` on `127.0.0.1:8080` is the
local Qwen4/media backend for Gabby; see the workspace design and goal prompt.
