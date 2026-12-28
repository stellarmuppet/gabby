# Gabby documentation

- [`design.md`](design.md) — snapshot of the Gabby design (Draft 0.2). The
  canonical design during kickoff lives in the workspace at
  `/home/stella/media-hub-ws/docs/design/gabby.md`; sync this copy when design
  updates land.
- [`build.md`](build.md) — Bazel/crate_universe wiring, dependency gate record
  (M0 human confirmation), repinning, CI.
- [`state-machines.md`](state-machines.md) — pure state-machine trait,
  exhaustive edge-test harness, reference `JobMachine`, and how later
  machines/actors use the pattern.
- [`store.md`](store.md) — M1 persona/session store: SQLite schema,
  in-database schema version + migrations, history/log v1 records, snapshots,
  fork/bootstrap/queue/recovery, CLI.
- [`loom.md`](loom.md) — M2 LoomBackend port + HTTP/SSE adapter, aliases,
  canonical history renderer, cache/checkpoint manager, fake fixture, live
  health check.
- [`control-channel.md`](control-channel.md) — M2 versioned control schema and
  innermost streaming control-channel codec.
- [`operations.md`](operations.md) — install script + `gabbyd.service`
  user unit, defaults/config aliases, restart/rehydration, CLI/observability
  (`status`, `log --follow`, `watch`, `queue`, `compaction`, `--json`), logs.
- [`schema-upgrade.md`](schema-upgrade.md) — in-database version identity,
  daemon hard-fail refusal (stale/newer/corrupt), `gabby db upgrade` backup/
  transaction/idempotency runbook, fixture test.
- [`compaction-budgeting.md`](compaction-budgeting.md) — M6 256K token
  budgeting (exact input_tokens, soft 80%/hard 90% + output headroom),
  cooperative/forced/admin compaction transaction (model summary tool,
  candidate ack, archive/snapshot/blob, checkpoint/rebuild), queue/cancel
  semantics while compacting, stats/events/UI, tests/live smoke.
- [`barge-in-switching.md`](barge-in-switching.md) — M5 cooperative
  cancellation scopes, interrupt/barge-in (pre/post-commit races), finish-turn
  session switching with surface Switching transaction, fork-at-rev/bootstrap,
  multi-persona switching, UI additions, tests/live smoke.
- [`turn-loop.md`](turn-loop.md) — M4 session/turn/context state machine,
  queue consumption, prompt assembly, control/tool outcomes, feedback catalog,
  TTS speech actor, canonical commit + `<context-ack/>` extension/rebuild,
  protocol additions, debug UI, tests/live smoke.
- [`protocol-gateway.md`](protocol-gateway.md) — M3 public protocol gateway
  (HTTP/WS/SSE + Unix socket), capture/queue/ASR commands, state machines,
  debug web UI shell.
- [`skeleton.md`](skeleton.md) — repository layout and verification.

Workspace goal prompt: `/home/stella/media-hub-ws/docs/goals/gabby.md`.
Task tracker: workspace beads (epic `sw-ec0`, M0–M7 `sw-ec0.1`–`sw-ec0.8`).
