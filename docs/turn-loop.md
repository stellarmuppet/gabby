# Turn loop, control-channel integration, feedback, TTS actor, context commit + extension (M4)

Implementation: `src/core/{turn,feedback}.rs`, `src/daemons/{session,speech}.rs`,
protocol additions in `src/protocol/{wire,view}.rs`, gateway integration in
`src/daemons/gateway.rs`, debug UI `web/{index.html,app.js}`. Design references:
§5.1–§5.5, §6.4, §7, §9, §12.6–§12.12.

## Session/turn/context state machine (`core::turn::SessionMachine`)

Pure transition function `step(state, event, env)` with typed
`TurnAction`/`TurnReject`; invalid events reject with state unchanged, and a
universal stale-turn guard rejects any turn-correlated event whose `turn_id`
does not match the active state (`TurnReject::StaleTurnId`).

States: `Idle`, `Preparing{turn_id}`, `Generating{turn_id, step}`,
`ToolPending{turn_id, step, remaining}`, `ToolRunning{turn_id, step, remaining,
call_id}`, `Finalizing{turn_id}`, `ExtendingContext{turn_id, context_rev}`,
`RebuildingContext{reason, turn_id?, context_rev?}`, `Failed{turn_id?, reason}`.

Events: `StartTurn{turn_id, entry_id}` (Idle → Preparing),
`Prepared` (Preparing → Generating{step:0}), `ToolCalls{turn_id, calls}`
(Generating → ToolPending; `calls > 0`; rejects `ToolCalls` when
`step >= env.max_tool_steps` with `StepCapExceeded`),
`BeginToolCall` (ToolPending → ToolRunning), `FinishToolCall` (matches
`call_id`, decrements remaining or returns to Generating{step+1}),
`FinalOutcome` (Generating → Finalizing), `ContextCommitted{context_rev ≥ 1}`
(Finalizing → ExtendingContext), `ContextExtended` ( → Idle),
`NeedRebuild{reason}` (any active turn phase → RebuildingContext, preserving
turn/context correlation), `Rebuilt` (RebuildingContext → Idle),
`Fail{turn_id?, reason}` (any non-Idle/non-Failed state → Failed; stale turn
ids reject), `Recover` (Failed → Idle).

`TurnMachineEnv { max_tool_steps }` comes from `turn.tool_step_cap`
(default 6). `tests/turn_state_test.rs` sweeps every state × event edge via
`exhaustive_check`, checks stale-id rejects, reject-unchanged/terminal
invariants, key transitions, tool batch decrementing, step cap, rebuild
correlation, and failure/recovery.

## Queue consumption and turn runner (`daemons::session`)

`Gateway::advance_session` is called when work may become runnable: quick ASR
completion, `queue_enqueue`, `transcript_select`, `turn_text`,
`queue_activate`, and turn completion/failure. Under the gateway lock it
starts the queue head only when the session state is `Idle`, no turn is
active, and the head utterance has a selected transcript revision. It:

1. steps `StartTurn` and atomically activates the next queued entry via the
   durable `session_queue` (`store.activate_next_queued` → `utterance.dequeued`);
2. records `store.start_turn` (`turn.started`, `TurnOrigin::Utterance`) and
   emits `turn.phase{phase:"preparing"}`;
3. if the active entry has a `coalesce_group`, coalesces remaining queued
   entries of that group (`store.coalesce_queue_group`, `utterance.coalesced`);
4. spawns one tokio task per turn (`run_turn`), which drives the FSM and
   always finalizes back to `Idle` (completing/cancelling the queue entry,
   finishing the turn record, applying any pending switch, advancing the next
   queued item).

`turn_text` creates a text utterance (`status: ready`, `input_kind: text`) with
an immutable `agent_correction` revision (`source_model: "user"`, metadata
`origin: "user_text"`) and enqueues it; there is no audio/ASR step. No schema
migration is needed (v1 revision-kind constraint preserved).

### Turn phases

- **Preparing**: loads `system.txt`, `turn_suffix.txt`, canonical history,
  selected transcript revision, session/persona `turn_signal`/`voice` settings,
  feedback catalog + earcon catalog, tool specs (filtered by
  `TurnSignal.allowed_tools`), and sampling attributes from `[aliases.chat]`
  (`max_tokens`, temperature, top_p, top_k, seed, enable_thinking,
  reasoning_effort, preserve_thinking). Renders messages with
  `CanonicalHistoryRenderer` (system; committed history; ephemeral developer
  `turn_suffix.txt`; developer line discipline v1; typed `TurnSignal` JSON;
  current user transcript), attaches `X-Loom-Session`, then counts exact
  input tokens through stateless `count_chat_input`
  (`/v1/chat/completions/input_tokens`, never session/checkpoint headers).
  Emits `turn.tokens`, then `Prepared` → `Generating`.
- **Generating**: `chat_stream` through the `LoomBackend` port (`chat` alias).
  Reasoning deltas remain a separate typed channel (only a character count is
  retained/emitted in `turn.usage`; reasoning content is never stored or
  emitted). Content deltas are decoded at the inner-most
  `ControlChannelDecoder` into opaque free text + typed `ControlSignal`s;
  malformed/unknown control fails closed as a typed `control_boundary` error
  with a sanitized message. `ToolCalls`, `Usage`/`Timings`, `ResponseStarted`,
  `Finished`, `Error`, `Cancelled` are handled separately. A per-step model
  timeout (`turn.model_timeout_ms`) and `CancelToken` select abort the stream
  (dropping the HTTP connection). Automatic feedback timer may emit a
  rate-limited ordinary cue while waiting.
- **ToolPending/ToolRunning**: if a step carries tool calls, intermediate
  controls (feedback/earcon/voice/close-audio) are handled as ephemeral
  side-effects; intermediate free text is discarded; `<silent-response/>` with
  tool calls and `<context-ack/>` in a normal turn fail closed. Calls get
  stable ids (supplied id or `call-<turn>-<step>-<i>`); the assistant message
  with `tool_calls` plus `role:"tool"` results are appended to the in-memory
  ephemeral conversation only (never history/snapshots). The next generation
  step receives the full structured message list.
- **Finalizing**: the next tool-free step's content + controls are validated by
  `validate_final_outcome` into one canonical `ResponseOutcome`:
  `<silent-response/>` (no free text), or non-empty free text (`speak`), plus
  typed `voice` (at most one), `earcon` ids (catalog lookup), `feedback` cues
  (catalog lookup + channel support), `close_audio`. Invalid combinations fail
  closed with a typed code (`control_outcome_invalid`,
  `unexpected_context_ack`, etc.). Ephemeral outcome cues/earcons are emitted
  (`feedback.cue`, `earcon.play`); `response.final` is emitted with outcome,
  resolved voice, earcons/feedback, and `speech_plan`; the TTS speech actor
  starts synthesis immediately (overlapping commit/extension).
- **ExtendingContext**: canonical history commit + caller-side context
  extension + checkpoint pin (below).

`session.switch` tool requests are stored as `pending_switch`, emitted as
`session.switch_requested`, and applied at the `Idle` boundary
(`session.switch_applied`, store `surface.switched` events on both sessions,
surface binding updated atomically). M5 extends this with deferred UI
switches/cancel interactions.

### Failure/cancellation hygiene

Every failure path rolls back to the last-good canonical history (no commit or
partial commit), cancels the active queue entry, finishes the turn record
(`turn.failed`/`turn.cancelled`), appends a typed `error` event
(`{source:"turn", turn_id, code, message, cancelled}`), logs structured
event/log fields, clears the active turn, returns the FSM to `Idle` through
`Failed → Recover`, and advances the queue. Stale Loom/job events are ignored
or rejected by correlation ids. `turn_cancel` cancels the active turn's
`CancelToken` (cancellable Preparing/Generating/Tool phases); requests during
non-cancellable `finalizing`/`extending_context`/`rebuilding_context` return
`not_cancellable` and let that step finish first (M5 adds barge-in/interrupt
scopes).

## Tool catalog (`tools` in chat request)

| Tool | Arguments | Behavior |
|---|---|---|
| `utterance.quality_transcribe` | `utterance_id?`, `language?` | Spawns the `quality-asr` job on stored audio (defaults to current utterance), waits with `turn.tool_timeout_ms` + cancel + automatic `checking-heard` cue, creates immutable `quality_asr` revision, selects it, returns `{ok, job_id, revision_id, text, selected:true, context_dirty}`. Timeouts cancel the job and return a structured tool error result. |
| `utterance.revise_transcript` | `utterance_id?`, `text` | Creates immutable `agent_correction` revision (`source_model:"chat"`, `source_ref:turn_id`), selects it, returns revision/text/context_dirty; updates the current transcript used at commit. |
| `session.switch` | `session_id` | Validates target session exists in the persona, stores `pending_switch`, emits `session.switch_requested`, returns `{ok, target_session_id, applied:"after_turn"}`. Invalid target returns tool error. |
| `feedback.emit` | `id`, `channels?` | Looks up typed feedback catalog, validates channels, emits ephemeral `feedback.cue` (spoken channel routed to speech actor), returns `{ok, cue_id, channels}`. |
| `earcon.play` | `id` | Validates typed earcon catalog id, emits ephemeral `earcon.play`. |
| `turn.finish` | `outcome: speak|silence`, `text?`, `close_audio?`, `voice?`, `earcons?`, `feedback?` | Structured equivalent of inline final controls; validated into the canonical `ResponseOutcome` and ends the turn without another model step. |

Unknown tools, malformed JSON, wrong types, missing required fields, unknown
cue/earcon ids, or invalid target args return a structured `role:"tool"` error
result (`{ok:false,error:{code,message}}`) so the model can correct itself.
Per-turn tool rounds are capped (`turn.tool_step_cap`); exceeding it fails the
turn with `tool_step_cap`. Tool calls/results and assistant tool-call messages
are ephemeral scratch and never enter canonical history.

## Feedback cues and earcons

`core::feedback` defines the built-in `FeedbackCueDef` catalog (`thinking` ->
"Still thinking", `checking-heard` -> "Making sure I heard that right",
`working` -> "One moment"/"Working on it", `one-moment`) and built-in typed
earcon ids (`ack`, `attention`, `done`, `error`, `listening`, `thinking`).
Persona-scoped stored cues override/extend built-ins by id
(`feedback_list/feedback_set/feedback_delete`). Cues map to typed
`FeedbackCueRef` (`cue_id`, `channels` spoken/displayed/both, texts, optional
earcon/voice).

- Model-requested cues come from `<feedback .../>` inline controls, the
  `feedback.emit` tool, or `turn.finish` feedback, and are emitted as ephemeral
  `feedback.cue` events (`source:"model"`).
- Automatic progress cues are emitted by the turn runner when waiting on the
  model (`thinking`) or a long tool job (`checking-heard`), gated by a pure
  logical-clock `FeedbackThrottle` (`turn.feedback_rate_limit_ms`) and one
  shot per wait (`turn.auto_feedback_delay_ms`), with `source:"automatic"`.
- Cues are ephemeral live/session-log events only, never in canonical history;
  the speech actor may synthesize the spoken channel via the `tts` alias while
  the debug UI displays text and plays the typed earcon.

## TTS interaction/speech actor (`daemons::speech::SpeechActor`)

Owned by the user-agent side, not the core session actor: `response.final`
with a speech plan is handed to `SpeechActor`, which runs synthesis in its own
tokio task through `backend.synthesize` using the configured `tts` alias
(`SpeechFormat::Sse`, PCM16 24 kHz mono chunks). It emits live-only events
(`GatewayEvent { live_only: true }`, `rev: 0`, never persisted in
`log.jsonl` and not advancing replay cursors): `playback.started {playback_id,
kind, turn_id, utterance_id, cue_id, alias, voice, sample_rate, channels}`,
`playback.audio {playback_id, pcm_base64, pcm_bytes, position, frames,
sample_rate, channels}`, `playback.finished {frames, metrics}`,
`playback.interrupted`, `playback.failed {error, error_kind}`. Feedback cue
spoken channels are synthesized similarly with `kind:"feedback"`. A new final
response interrupts prior active playback for the session; explicit
interrupt/barge-in cancellation arrives in M5. TTS failures are explicit
`playback.failed` events/logs and never block canonical context commit.

Voice precedence: utterance `<voice>`/tool override > session voice tweak
(`session_settings` metadata `voice`) > persona defaults `voice` > `tts` alias
config attributes (`[aliases.tts.attributes] voice = "..."`). No voice ids are
hardcoded in source; a missing configured voice yields an explicit
`playback.failed` (`invalid_request: speech voice must not be empty`).

## Canonical turn commit, `<context-ack/>` extension, checkpoint/rebuild

- **Commit**: canonical history = prior canonical history + one
  `HistoryRecord::Turn` containing the current utterance's selected transcript
  at commit time and a typed `AssistantHistory::Speak{text, close_audio}` or
  `Silence{close_audio}`. Ephemeral instructions, line discipline, turn signal,
  reasoning, tool calls/scratch, controls, voice/earcon/feedback metadata, and
  the extension instruction/ack are excluded. `commit_context_rev` atomically
  writes `history.jsonl` + immutable `history-snapshots/<rev>.jsonl`,
  records the deterministic Loom checkpoint name
  (`gabby-<hash>-r<rev>`) and token count in `context_revisions`, and appends
  `context.committed` (failure keeps old history effective and fails the turn
  `context_commit_failed`).
- **Requests and checkpoints**: every chat request sends the full canonical
  conversation under `X-Loom-Session` (Loom's retained-conversation contract:
  superset history, longest eligible retained prefix). Normal turns and
  extension/rebuild ack requests do not send `X-Loom-Checkpoint`; the
  checkpoint manager still pins `gabby-<hash>-r<rev>` after a verified
  extension ack, deletes the prior pin, tracks `CacheStatus`, and exposes
  `ContextStats`. Explicit rewind/fork checkpoint routing remains available in
  `SessionCacheManager` for M5/later.
- **Caller-side extension hack**: after `response.final` (TTS already
  overlapping) the runner sends a control-ack request with the committed
  canonical messages plus ephemeral request-only segments: the same v1 line
  discipline as normal turns (so the model recognizes `<context-ack/>` as a
  typed control element), a developer `EXTENSION_INSTRUCTION`, and a final
  user `EXTENSION_USER_PROMPT` (Loom chat validation requires a user query and
  Qwen models comply most reliably with a final user turn). None of these
  segments enter canonical history or events. No tools,
  `enable_thinking:false`, timeout `turn.extension_timeout_ms`.
  The stream must contain exactly one `ControlSignal::ContextAck`, no free
  text/other controls/tool calls. On success the ack is discarded (never
  event/history/UI), the new checkpoint is pinned (`checkpoint.pinned`), and
  `ContextExtended` returns to `Idle`.
- **Rebuild fallback**: if the extension ack fails (non-ack, error, timeout) or
  checkpoint pin fails, the runner transitions `NeedRebuild` →
  `RebuildingContext` (`context.rebuilding`), marks the cache rebuilding,
  re-issues a full canonical-history ack request from `history.jsonl`
  (canonical-basis rebuild), and on success pins a fresh checkpoint, emits
  `context.rebuilt`/`checkpoint.pinned`, and returns to `Idle`. If rebuild also
  fails, canonical history stays committed, an explicit `context.rebuild_failed`
  error event/log is emitted, cache stays `RebuildingContext`, and the turn
  completes with metadata `context_extension:"rebuild_failed"` (next turn
  rebuilds). Pre-commit cache-loss errors (`LoomError::NotFound`/cache mismatch
  via `SessionCacheManager::handle_chat_error`) trigger `NeedRebuild`, rebuild
  from current canonical history, and retry the turn once; a second failure or
  rebuild failure fails the turn explicitly (`context_rebuild_failed`,
  `cache_rebuild_retry_exhausted`) with no partial history.

## Public protocol & config additions

- Commands: `turn_text {text, surface_id?, coalesce_group?, cancel_group?}`,
  `turn_cancel {reason?}`, `feedback_list`, `feedback_set {cue_id,
  spoken_text?, display_text?, channels?, earcon_id?, voice?}`,
  `feedback_delete {cue_id}`, `earcon_list`,
  `session_settings {voice?, turn_signal?}` (null clears, omitted unchanged;
  stored in session metadata), `context_stats`, `log_tail {limit?}`.
- Events: `turn.started` (store), `turn.phase {turn_id, phase,
  session_phase, step, tool}`, `turn.tokens`, `turn.model`, `turn.usage`,
  `tool.started`, `tool.finished`, `feedback.cue`, `earcon.play`,
  `response.final`, `context.committed` (store), `checkpoint.pinned`,
  `context.rebuilding`, `context.rebuilt`, `context.rebuild_failed`,
  `turn.cancel_requested`, `session.switch_requested`,
  `session.switch_applied`, `session.updated`, `turn.completed/failed/
  cancelled` (store), `error`, plus live-only `playback.*`.
- `SessionView` adds `active_turn` (turn_id, utterance_id, entry_id, phase,
  step, tool, started_at, session_state), `pending_switch`, and `metadata`;
  `compaction` remains present (M6 populates it).
- Config `[turn]`: `tool_step_cap`, `model_timeout_ms`,
  `extension_timeout_ms`, `tool_timeout_ms`, `auto_feedback_delay_ms`,
  `feedback_rate_limit_ms`; `[aliases.tts.attributes] voice = "..."` supplies
  the deployment default voice (config only, never source).
- Debug UI: turn text send/cancel + active turn details; last final response
  (speak/silence/voice/earcon/feedback/speech plan); local WebAudio playback of
  streamed TTS PCM + typed earcon tones with mute; ephemeral feedback cue
  display; voice/session-settings and turn-signal forms; feedback catalog
  list/save/delete + earcon list; fork/bootstrap/switch; queue/utterance
  revisions; context stats/checkpoint/cache display and compaction trigger/
  status; daemon log tail; live events and raw protocol inspector. Uses only
  `/v1/ws` and static assets.

## M6 additions

Token budgeting and compaction (see [`compaction-budgeting.md`](compaction-budgeting.md)):
before-turn exact `input_tokens` budget checks (`context.budget`), soft
threshold cooperative compaction after commit overlapping TTS, hard-budget
forced compaction retried in `Preparing`, compaction model turn with
`compaction.commit` tool, candidate ack validation, archive/snapshot single
`compaction` blob commit, checkpoint pin/rebuild fallback, non-cancellable/
not-bargable `Compacting` with queued utterances waiting, admin
`context_compact` trigger, `SessionView.compaction`/`ContextStats` stats, and
UI compaction mode/status.

## Tests and live smoke

- `tests/turn_state_test.rs`: exhaustive SessionMachine sweep, stale-id
  rejects, outcome/silence/control validation, feedback catalog/throttle/voice
  validation.
- `tests/turn_gateway_test.rs` (Fake Loom): text speak with split control
  chunks + voice/feedback/earcon/close-audio + TTS playback + extension
  ack/pin/history/snapshot exclusion + prompt boundary/tool/request header
  assertions; silence with earcon/close-audio and no TTS; utturn capture →
  quick ASR → automatic turn → quality_transcribe tool (quality-asr alias,
  selected revision) → multi-tool batch (revise_transcript, feedback.emit,
  earcon.play, unknown tool error result) → structured tool messages → final
  commit using corrected transcript; session.switch tool deferred until turn
  completion with atomic surface switch; cooperative cancel (rollback, queue
  entry cancelled, stream disconnect observed, no_active_turn, non-cancellable
  guard); extension non-ack fallback rebuild; persistent pin failure explicit
  rebuild_failed; pre-commit 404 cache loss rebuild + one retry; automatic
  feedback cue + spoken feedback TTS + silence; step cap, boundary control
  error sanitized/fail-closed, failed turn then next turn clean; feedback
  catalog commands, session voice/settings, TTS error explicit, missing voice
  explicit.
- Live smoke against the persistent `:8080` stack (HTTP only; service
  untouched, all 4 deployments still `ready`): `gabbyd` temp home on
  `127.0.0.1:18091` with `config.example.toml`; espeak WAV upload → Granite
  `quick-asr` transcript → automatic turn on `chat` (Qwen4) → model called
  `turn.finish` (speak "Hello! It's lovely to hear your voice.") → automatic
  `feedback.cue thinking` spoken via TTS (`playback.finished` frames 120960) →
  `response.final` + response TTS (`playback.finished` frames 69120) →
  `context.committed` rev 1 (tokens 1235) → extension `<context-ack/>` ack →
  `checkpoint.pinned gabby-e8bc163c82eee187-r1` → `turn.completed`; history
  contains only the turn record (318 bytes, no control/ephemeral text).
