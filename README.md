# Gabby

**Gabby** is a dedicated real-time agent harness for assistant/companion
interaction with a local LLM (Qwen4 via `loom-serve`) and utterance-level
speech models. It is an owned `stellarmuppet` project, written in Rust as a
single unified Bazel codebase laid out like a C++ project.

This repository is currently a **skeleton** with the design snapshot and
`rules_rust` Bazel build in place. Implementation is tasked as workspace beads;
see the workspace goal prompt
`/home/stella/media-hub-ws/docs/goals/gabby.md` and the canonical design
`/home/stella/media-hub-ws/docs/design/gabby.md`.

## Quick start

```sh
cd /home/stella/media-hub-ws/sources/gabby
./scripts/ci.sh
```

## Layout and principles

- One unified Rust codebase (`//src:gabby` plus `//bin:gabbyd`, `//bin:gabby`),
  module directories for core/control/protocol/store/loom/daemons/config;
  no Cargo workspace / crate farm.
- Event-driven state machines for real concurrent behavior; normal serialized
  in-process APIs for datastore/config/logging/short helpers (tokio runtime).
- Model names live only in config aliases (`chat`, `quick-asr`, `quality-asr`,
  `tts`); control signals are decoded at the innermost boundary into typed
  signals, never parsed out of free text by later layers.
- Debug-quality web UI uses only the public protocol.
- Local backend (provisioned): `loom-serve-live.service` at
  `http://127.0.0.1:8080` serving Qwen4 (256K context, GPU 1) and
  Granite/Qwen3-ASR/Qwen3-TTS (GPU 0). See the workspace design for details.

## Docs

- [docs/design.md](docs/design.md) — design snapshot (canonical workspace copy
  linked in docs/README.md)
- [docs/skeleton.md](docs/skeleton.md) — skeleton layout and verification
- License: Apache-2.0 (`LICENSE`, `NOTICE`)
