# State-machine pattern

Gabby's concurrent domain logic is written as **pure state machines** in
`src/core`; tokio task actors (later milestones) own mailboxes, execute the
typed actions, and persist/log results. Shared services (config, logging,
SQLite store, artifact helpers, control-codec library, Loom adapter calls)
remain normal in-process APIs rather than actors (design §6.1).

## Trait

`src/core/state_machine.rs`:

- `StateMachine` defines explicit associated types `State`, `Event`, `Action`,
  `Env`, `Reject` and one pure function:

  ```rust
  fn step(&self, state: &State, event: Event, env: &Env)
      -> StepResult<State, Action, Reject>;
  ```

- `StepResult::Transitioned(Transition { next, actions })` names the next state
  and returns typed side-effect actions (`Persist`, `EmitEvent`, `CallLoom`,
  `StartTimer`, `Send`, ...). The actor executes them; `step` never performs IO
  and never hides callbacks.
- `StepResult::Rejected { state, reject }` is an explicit typed reject. The
  returned state **must equal the input state** and no actions are produced.
  Invalid event/state pairs are rejects, never panics or silent ignores.
- `StateMachine::is_terminal(state)` marks terminal states (e.g. `Succeeded`,
  `Failed`, `Cancelled`). Every event in a terminal state must be rejected with
  a typed terminal reject.
- Stale correlation ids (turn/generation id, attempt id, request id, job id)
  are carried in events and checked against the state's expected id; mismatches
  are typed stale-id rejects (e.g. `StaleJobId`, `StaleAttempt`). Late Loom or
  job events therefore cannot mutate newer state.

## Exhaustive edge-test harness

`src/core/harness.rs` provides `exhaustive_check(&machine, &env, &states,
&events)`. It calls `step` for **every state × event pair** and enforces the
universal invariants:

1. totality (no panics for any pair);
2. terminal states reject every event;
3. rejects leave the state unchanged.

It returns an `ExhaustiveReport` with counts and per-edge `EdgeKind`
(`Transitioned { actions }` / `Rejected { terminal }`), allowing tests to
assert exact transition/reject totals and inspect the matrix. Tests also call
`step` directly to assert specific next states, actions, and reject reasons
(including every stale-id and error/timeout path). The harness itself is tested
with deliberately broken machines to prove terminal and reject invariants are
enforced.

## Reference machine (M0)

`src/core/job.rs` (`JobMachine`) models bounded background jobs (ASR/TTS/media
job shape from design §6.1/§6.3):

```text
Queued --Start(attempt)--> Running --Complete(attempt)--> Succeeded
  |                          |--Fail(attempt, error)----> Failed
  |                          |--Timeout(attempt)--------> Failed("timeout")
  |--Cancel(reason)--------> Cancelled <--Cancel(reason)--|
```

- `Queued` rejects `Complete`/`Fail`/`Timeout` as `InvalidTransition`;
  `Running` rejects another `Start` as `InvalidTransition`.
- Job-id mismatch rejects `StaleJobId`; attempt/generation mismatch on
  completion/failure/timeout rejects `StaleAttempt`.
- `Succeeded`, `Failed`, and `Cancelled` are terminal: every event is rejected
  with `Terminal { state, event }`.
- Actions (`EmitStarted`, `EmitSucceeded`, `EmitFailed`, `EmitCancelled`) are
  typed events for the owning actor to emit/persist.
- `tests/state_machine_test.rs` runs the full exhaustive sweep (5 states × 10
  representative events across valid, invalid, stale-job, stale-attempt, and
  terminal cases) and asserts exact edge counts plus every individual edge.

## Adding a machine (later milestones)

1. Put states/events/actions/rejects/environment in `src/core/<domain>.rs`;
   keep the machine pure (`step` + `is_terminal`).
2. Use explicit state data, not strings; include correlation/stale ids in the
   state and events; return typed reject variants for invalid transitions and
   stale ids.
3. Emit side effects only as typed actions; the tokio actor executes them with
   logging/correlation and persists via the store API.
4. Add an exhaustive test with all states (including terminal states) × all
   event kinds (valid, invalid, stale, cancelled/timeout/error) and assert both
   the harness report counts and specific edges/rejects.
5. Add the machine to `docs/state-machines.md` transition summary.

## Session/turn/context machine (M4)

`core::turn::SessionMachine` (`tests/turn_state_test.rs`) covers
`Idle → Preparing → Generating ↔ ToolPending/ToolRunning → Finalizing →
ExtendingContext → Idle` with explicit `RebuildingContext` and `Failed` states,
step cap (`TurnMachineEnv::max_tool_steps`), tool call batch remaining count,
universal stale-turn-id rejection (`TurnReject::StaleTurnId`), and structured
reject reasons; `tests/turn_state_test.rs` runs the exhaustive state × event
harness and exact edge assertions. Session settings/feedback validation live in
`core::feedback`.

## Cancellation, barge-in, and compaction seam (M5)

`SessionMachine` adds `Cancelling{turn_id}` (reachable via `Cancel` from
`Preparing`/`Generating`/`ToolPending`/`ToolRunning`; `NotCancellable` rejects
from `Finalizing`/`ExtendingContext`/`RebuildingContext`/`BargeInRecording`/
`Compacting`), `BargeInRecording{barge_in_id}` (`StartBargeIn` from Idle,
`BargeInCommitted` → `ExtendingContext`), and `Compacting{kind}`
(`StartCompaction`, `CompactionCompleted`, `CompactionFailed`; cancel/barge-in
rejected). The exhaustive sweep in `tests/turn_state_test.rs` covers all new
states/events and stale-id rejects; M5 gateway tests cover cancellation races,
playback interrupt, barge-in before/after commit, pending switch/surface
transaction, and fork/bootstrap/persona flows.

## Compaction + budget (M6)

Pure `core::budget::evaluate_budget` applies exact Loom `input_tokens` counts
against `max_tokens`, soft/hard thresholds, and output/tool headroom
(`hard = input >= hard_threshold || input + output_budget > max_tokens`).
`tests/turn_state_test.rs` covers 256K default boundaries (209,715 / 235,929 /
229,376 headroom boundary), requested-output override, and tight limits;
`tests/turn_gateway_test.rs` covers forced `Preparing → Compacting{turn_id} →
Preparing` retry, cooperative/admin `Compacting{turn_id:None} → Idle`,
non-cancellable/barge-in queueing, failure rollback/preservation, and
checkpoint rebuild recovery.
