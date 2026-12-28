# Cooperative cancellation, interrupt/barge-in, finish-turn switching, fork/bootstrap + personas (M5)

Implementation: `src/core/turn.rs` (Cancelling/BargeInRecording/Compacting
states + events), `src/daemons/session.rs` (cancel scope, interrupt, barge-in
recording task, pending switch apply/rollback, fork/bootstrap through existing
store plumbing), `src/daemons/gateway.rs` (command dispatch, surface
`Switching` guards, pending switch persistence), `src/daemons/transport.rs`
(deferred connection lock move), `web/{index.html,app.js}`. Design references:
§4.1, §6.2, §6.4, §6.5, §7, §12.7, §12.11.

## Cooperative cancellation model

- Only cancellable work can be cancelled: `Preparing` (input token count),
  `Generating` (Loom stream), `ToolPending`/`ToolRunning` (cancellable tool
  jobs such as `utterance.quality_transcribe`), queued entries, and speech
  playback. Pure `SessionMachine::Cancel` transitions `Preparing`/`Generating`/
  `ToolPending`/`ToolRunning` → `Cancelling{turn_id}`, emits
  `turn.phase{phase:"cancelling"}`, and rejects `Finalizing`,
  `ExtendingContext`, `RebuildingContext`, `BargeInRecording`, `Compacting`
  with typed `TurnReject::NotCancellable { phase }` (still rejecting stale turn
  ids with `StaleTurnId`). `Cancelling` blocks further phase events and
  finalizes through `Fail → Failed → Recover → Idle`.
- `turn_cancel {reason?, cancel_queued_group?}` cancels the active turn's
  cancel token and interrupts session speech playback; an explicit error
  (`no_active_turn` / `not_cancellable`) is returned when the request is
  rejected. On acceptance the result is
  `{turn_id, cancel_requested:true, accepted:true, cancelled:true,
  partial:false, reason, cancelled_queue_entries[], playback_interrupted}`.
  When `cancel_queued_group` is true and the active queue entry has a durable
  `cancel_group`, queued entries in that group are cancelled atomically
  (`store.cancel_queue_group`) with `turn.cancel_scope` event and returned in
  the result; the active entry is cancelled by turn finalization.
- `interrupt {reason?, cancel_queued_group?}` is the richer orchestration
  command: it always interrupts playback and returns an explicit structured
  result/event `interrupt.requested`:
  - cancellable active turn → `accepted:true, cancelled:true, partial:false`;
  - non-cancellable phase (extension/rebuild/compacting/barge-in record) →
    `accepted:false, cancelled:false, partial:true,
    reason:"not_cancellable:<phase>"` and the phase finishes first;
  - idle/no active turn → `accepted:false, partial:false,
    cancelled:false, reason:"no_active_turn"` with playback interruption
    count.
- Cancellation is cooperative and rollback-safe: the turn runner selects on
  the cancel token for input counting, Loom stream open/recv and ASR tool waits;
  cancelling a tool job transitions the `JobMachine` to `Cancelled`
  (`asr.cancelled`) and discards the tool result without attempting invalid
  phase transitions; stale/late job events are rejected/ignored by job id.
  Failure finalization cancels the active queue entry, finishes the turn record
  (`turn.cancelled`, `error{code:"turn_cancelled"}`, status `cancelled`), keeps
  canonical history at the last-good revision (no partial commit), clears the
  active turn and advances the queue.
- Compaction seam: `SessionMachine` now has explicit `Compacting { kind }`
  (`StartCompaction`, `CompactionCompleted`, `CompactionFailed`) with cancel
  rejected `NotCancellable { phase: "compacting" }`; barge-in/cancel requests
  during compaction queue without cancelling it (M6 implements the compaction
  transaction and exercises this seam end-to-end).

## Interrupt / barge-in

- `interrupt` (stop/cancel without a new utterance) interrupts playback,
  cancels cancellable work as above, and leaves canonical history at the
  last-good revision; the cancelled turn emits `turn.cancelled` and returns the
  session to `Idle` (queued work then proceeds normally).
- `barge_in {text?, utterance_id?, audio_base64?, media_type?, surface_id?,
  sample_rate?, channels?, reason?, cancel_queued_group?, cancel_group?}`
  accepts exactly one utterance source:
  - `text`: creates a ready text utterance (`agent_correction` revision with
    metadata `origin:"user_text"`, `input_kind:"barge_in_text"`) and a durable
    queue entry kind `barge_in`;
  - `utterance_id`: uses an existing utterance's selected transcript (must
    belong to the session and have a selected transcript);
  - `audio_base64`: stores the WAV/PCM upload as an utterance artifact and
    starts a `quick-asr` job; the bare utterance/queue entry stays `pending`
    until quick ASR completes (or fails/cancels).
- The command always interrupts speech playback for the session and registers
  `pending_barge_in` (visible in `SessionView.pending_barge_in`). Commit-timing
  race semantics are explicit in the result:
  - **cancellable active turn** (`cancel_requested:true`,
    `commit_race:"pre_commit_cancel"`): the turn is cancelled/rolled back to
    last-good; once the turn task reaches `Idle`, the barge-in half-turn is
    recorded on top of last-good canonical history, then normal queue work may
    continue;
  - **non-cancellable active phase** (`commit_race:"after_commit"`,
    `queued_after_commit:true`): the turn/commit/extension finishes cleanly as
    last-good; the barge-in is recorded after it;
  - **idle** (`commit_race:"idle"`): recorded immediately on top of the current
    canonical history.
- A second barge-in while one is pending is rejected (`barge_in_pending`).
  Cancelling the barge-in utterance's queue entry/group before it is recorded
  clears the pending barge-in and emits `barge_in.cancelled` (no history
  change, cooperative cancel scope honored); a failed quick ASR produces
  `barge_in.failed` and cancels its queue entry. The barge-in utterance's
  queue entry is marked cancelled with reason `barge_in_recorded` once the
  half-turn record commits; it never produces a normal response turn.
- **Recording task** (`run_barge_in`): loads current canonical history (which
  is last-good, or last-good + just-committed turn in the after-commit race),
  appends one `HistoryRecord::BargeIn { user_text, utterance_id, metadata
  {barge_in_id, utterance_id} }` (not an assistant turn), commits a context
  revision kind `barge_in` with immutable snapshot, emits `barge_in.recorded`,
  runs the same caller-side `<context-ack/>` extension (line discipline +
  extension instruction + final user ack prompt) + checkpoint pin /
  `RebuildingContext` rebuild fallback as a turn, then completes through
  `BargeInCommitted → ExtendingContext → Idle`. Commit failure emits
  `barge_in.failed` + typed `error` and leaves history unchanged. Events:
  `barge_in.requested`, `barge_in.started`, `barge_in.recorded`,
  `barge_in.cancelled`, `barge_in.failed`; ephemeral `playback.interrupted`.

## Session switching (model tool and UI)

- `session.switch` (model tool) and public `session_switch {session_id,
  persona_id?, surface_id?}` share a pending-switch transaction:
  - Target session must exist in the persona (missing → `not_found`); target
    equal to current → `invalid_request`; an existing pending switch rejects
    with `switch_pending`.
  - When the attached session is `Idle`, `session_switch` applies immediately
    (returns `SessionView`, updates the connection lock); with an active turn
    (or non-idle context phase) it returns
    `{pending:true, from_session_id, to_session_id, surface_id, turn_id,
    command_id, persisted:true}` and emits `session.switch_requested
    {source:"ui"|"model", pending:true, persisted:true}`.
  - Pending intent is persisted in session metadata (`pending_switch`, with
    `store.update_session_metadata` → `session.updated`) and remembered as
    runtime `pending_switch` (`SessionView.pending_switch`).
  - If `surface_id` is supplied: active capture on the surface rejects with
    `capture_active`; surfaces bound to another session reject
    `surface_not_bound`; the pure `SurfaceBindingMachine` moves
    `Bound{from} → Switching{from,to,command_id}` (rejects
    `surface_switching` on conflict) while the durable surface binding remains
    on the old session until the turn boundary. `capture_begin` on a
    `Switching` surface returns `surface_switching`; a second pending switch
    returns `switch_pending`.
  - At the `Idle` boundary (turn completion **or** explicit cancel-before-
    switch), `apply_pending_switch` validates target/source, switches the
    requested surface (UI) or all surfaces currently bound to the source
    session (model tool) through `SurfaceBindingMachine::SwitchCompleted` /
    `Bind`, persists atomically per surface (`store.bind_surface` emits
    `surface.switched` on both sessions or `surface.bound`), emits
    `session.switch_applied {from_session_id, to_session_id, surface_id,
    surfaces[], source, turn_id}`, clears persisted metadata, and moves the
    initiating connection's lock to the target session (delivered after the
    `session.switch_applied` event; transport refreshes its attachment).
    Any failure rolls back already-switched surfaces to the source session,
    returns `Switching` surfaces to `Bound{from}`, clears pending metadata and
    emits `session.switch_failed` (no half-bound state).
  - Multiple attached observers remain locked to their own sessions; observers
    attached to the target receive the target's event stream including
    `surface.switched`.
- Explicit user cancel before switch: `turn_cancel`/`interrupt` cancels the
  turn and the pending switch is still applied as the session returns to
  `Idle` (observed in `session.switch_applied`).

## Session fork at any context revision, bootstrap, and multi-persona

- `session_fork {persona_id, source_session_id, new_session_id, display_name?,
  context_rev?, system_text?, turn_suffix_text?, metadata?}` wires the M1 store
  fork transaction to the live protocol/CLI/UI: copies immutable snapshots up
  to `context_rev` (default latest, `0` empty), sets `seed_kind:"fork"`,
  `parent_session_id`, `fork_context_rev`, current `history.jsonl` equal to the
  chosen snapshot, independent session dir/log/snapshots, optional
  system/turn-suffix instruction overrides, `session.forked` event. A forked
  turn sees only the forked prefix + overridden instructions and pins its own
  checkpoint name (session-hash scoped); the source session is unchanged.
- `session_bootstrap {persona_id, new_session_id, seed_kind?:
  context_blob|summary|empty, summary_text, system_text?, turn_suffix_text?,
  ...}` creates a seeded session: `context_blob`/`summary` writes a single
  canonical `compaction` record at context rev 1 (rendered as a separate
  developer context segment on the next turn), `session.bootstrapped` +
  `context.committed`; subsequent turns append after the seeded context.
- Multi-persona: personas/sessions remain independent (per-persona SQLite,
  histories, surfaces). The debug UI persona selector switches via a fresh
  public `attach` to the selected persona's session (replacing the connection
  lock) and same-persona session clicks use `session_switch`; admin commands
  (`persona_create/list/show`, `session_create/list/show/fork/bootstrap`) are
  available over the same protocol and CLI.
- Debug UI additions: interrupt button, cancel-queued-group checkbox, barge-in
  text input/send, pending barge-in / pending switch display in turn detail,
  deferred `session.switch_applied` auto-reattach, multi-persona attach,
  session switch/barge events in live list.

## Tests (15/15 targets; M5 additions)

- `tests/turn_state_test.rs`: exhaustive sweep extended with `Cancelling`,
  `BargeInRecording`, `Compacting`, `Cancel`, `StartBargeIn`,
  `BargeInCommitted`, `StartCompaction`, `CompactionCompleted`,
  `CompactionFailed`; asserts NotCancellable rejects, barge-in
  record→extension→idle, compaction seam rejecting cancel/barge-in/turn
  events, stale-id rejects across all states.
- `tests/turn_gateway_test.rs` M5 cases: cancel scope cancels active + queued
  group entries and next turn clean; interrupt partial during non-cancellable
  extension stops playback while commit/extension completes; idle interrupt
  stops playback; text barge-in during generation cancels stream/rolls back
  and records half-turn (history/renderer/tool-free extension) then next turn;
  audio barge-in waits for quick ASR and records half-turn, plus cancel-group
  cancellation of pending audio barge-in; barge-in during extension appends
  after the committed turn (`context_rev 2`, two history records); barge-in
  during playback interrupts speech and records; cancel during quality ASR
  tool cancels job, rejects stale completion, no half-commit; UI
  finish-turn-then-switch with capture-active/conflict/Switching guards,
  observer events, persistence + connection move, and explicit cancel-before-
  switch applying the switch; fork at rev1/rev0 with instruction overrides,
  bootstrap context_blob/summary seeds, fork turn request assertions and
  independent histories/checkpoints, multi-persona create/attach/turn
  isolation.
- Live smoke (persistent `:8080` untouched, all 4 deployments still `ready`;
  `gabbyd` temp home `:18093`): text turn "Reply with the single word: ready"
  → speak `"ready"` (voice `ryan`) rev1; second turn long story requested then
  text `barge_in` 1.2 s later → `cancel_requested:true,
  commit_race:"pre_commit_cancel"` → `barge_in.recorded` rev2 text "Never mind,
  just say hello again."; fork `s1-fork` at rev2 with concise turn suffix;
  `session_switch` moved `mic1` to `s1-fork`; fork turn "What did I ask you to
  say?" → speak "You asked me to say hello again — hello!" rev3; bootstrap
  `s1-boot` context_blob rev1 compaction record; histories: s1 = `[turn,
  barge_in]`, s1-fork = `[turn, barge_in, turn]`, s1-boot = `[compaction]`.
