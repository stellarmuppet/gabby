# Compaction + 256K token budgeting (M6)

Implementation: `src/core/budget.rs`, `src/core/turn.rs` (Compacting state with
optional turn correlation), `src/daemons/{session,gateway}.rs`, config
`context` fields, debug UI compaction mode/status. Design references: §5.4,
§6.4–§6.6, §12.5.

## Token budgeting (`core::budget`)

- Config `[context]` (defaults match production 256K chat): `max_tokens =
  262144`, `soft_ratio = 0.80` (soft threshold `209,715` tokens),
  `hard_ratio = 0.90` (hard threshold `235,929` tokens), and
  `output_headroom_tokens = 32768` (output/tool headroom reserved by the hard
  budget check unless a request supplies `sampling.max_tokens` from the chat
  alias attributes). Validation requires `0 < soft_ratio < hard_ratio <= 1`,
  `max_tokens > 0`, and `output_headroom_tokens <= max_tokens`.
- Pure `evaluate_budget(input_tokens, requested_output_tokens, limits)` returns
  `{input_tokens, output_budget, max_tokens, soft_threshold_tokens,
  hard_threshold_tokens, soft_exceeded, hard_exceeded, hard_reason
  (hard_threshold|output_headroom), effective_hard_tokens}` where
  `output_budget = requested.unwrap_or(output_headroom_tokens)`,
  `soft_exceeded = input >= soft_threshold`,
  `hard_exceeded = input >= hard_threshold || input + output_budget >
  max_tokens`, and `effective_hard_tokens = min(hard_threshold,
  max_tokens - output_headroom_tokens)`. Edge tests cover 209714/209715,
  235928/235929, exact max+headroom boundary 229376/229377, requested output
  override, small tight limits, and effective boundary.
- Counts come from Loom's stateless exact `/v1/chat/completions/input_tokens`
  (no session/checkpoint headers):
  - **before_turn** (Preparing): exact count of the planned turn shape
    (`system.txt`, canonical history, `turn_suffix.txt`, line discipline,
    typed `TurnSignal`, tool catalog, sampling/thinking, current utterance).
    `context.budget {period:"before_turn", input_tokens, output_budget,
    requested_output_tokens, thresholds, hard_reason, soft_exceeded,
    hard_exceeded, action}` is emitted/logged. `action` is `admit`,
    `admit_soft_pending`, or `compact_forced`.
  - **after_commit** (after context commit/extension or rebuild): exact count
    of canonical history + planned ephemeral shape/tools (no user utterance;
    for compacted-only histories a minimal placeholder user segment is added
    because Loom chat validation requires a user query). Emits
    `context.budget {period:"after_commit", canonical_tokens, ...,
    action:"schedule_cooperative"|"none"}` and records
    `metadata.canonical_tokens` on the turn.
- `commit_context_rev` token count for turns remains exact preparing input
  tokens + completion tokens (stats), while budget decisions use the exact
  counts above. Compaction commits store the post-compaction canonical count
  as the context revision token count.

## Threshold behaviors

- **Soft threshold (default 80% / 209,715):** after a completed turn's
  context commit/extension (and only when cache state is `Ready`), if the
  post-commit canonical count is ≥ soft threshold, cooperative compaction is
  scheduled after `response.final`: TTS synthesis/playback continues
  concurrently in the speech actor, while the session state moves
  `Idle → Compacting{kind:"cooperative", turn_id:None}`.
  Scheduling is skipped (logged `context.compaction.skipped`) if a pending
  session switch or pending barge-in is present or the session is no longer
  idle; the next turn re-evaluates the soft threshold.
- **Hard threshold (default 90% / 235,929) or output-headroom overflow:**
  before admitting a turn, `Preparing` returns `NeedForcedCompaction`; the
  session transitions `Preparing{turn_id} → Compacting{kind:"forced",
  turn_id:Some(turn_id)}` and runs the same compaction transaction
  synchronously/blocking while the queue waits. On success
  `CompactionCompleted` returns to `Preparing{turn_id}` and the same turn
  record/queue entry retries Preparing against the compacted canonical blob
  (token count re-measured; if still over hard budget the turn fails
  explicitly with `context_budget_exceeded`; no unbounded compaction loop).
  Forced compaction failure emits `context.compaction.failed` +
  `error{source:"compaction"}` and the pending turn fails explicitly
  (`compaction_failed`) without cancelling the queue group silently.
- **Admin/test trigger:** `context_compact {mode?: "cooperative"|"forced"}`
  (default `forced`). Requires an `Idle` session with no pending switch/barge-in
  and no compaction active (`turn_active` / `compacting` / invalid mode errors).
  Starts a task with `kind=mode`, `trigger:"admin"`; returns
  `{started:true, kind, trigger:"admin", compaction:{active:true,...}}`.
  Admin forced compaction counts in `forced_started` but not
  `emergency_compactions` (which counts `trigger:"hard_budget"`). Debug UI has a
  compaction mode selector and trigger button; snapshot/stats show active/last
  compaction status.
- **Stats/logs/events:** `GatewayInner.compaction_stats` accumulates
  `{cooperative_started, forced_started, committed, failed,
  emergency_compactions, last}`; exposed in `ContextStats.compaction_stats`
  and embedded in compaction events/logs. `ContextStats` also exposes
  `compaction_active`, `last_compaction`, thresholds including
  `output_headroom_tokens`. `SessionView.compaction` shows active status
  (`{active:true, kind, trigger, stage, started_at, pre_tokens}`) or the last
  compaction outcome (`{active:false, status, kind, trigger, pre/post tokens,
  summary_chars, summary_blob_bytes, cache_rebuilt, cache_error, timestamp}`).
  Events: `context.budget`, `context.compaction.scheduled`,
  `context.compaction.started`, `context.compaction.committed`,
  `context.compaction.failed`, plus `checkpoint.pinned`,
  `context.rebuilding`/`context.rebuilt`/`context.rebuild_failed`, and typed
  `error` records on failures. Every compaction event/log records pre/post
  token counts, summary blob character/byte size, archive/snapshot paths,
  cache status, model usage/timings, and cumulative stats for tuning.

## Compaction transaction (`daemons::session`)

1. **Compaction model turn:** separate ephemeral developer segment
   `COMPACTION_INSTRUCTION` (never persisted in history/events) appended after
   canonical history; tools catalog contains only `compaction.commit`
   (`{summary_text: string}`, additionalProperties false);
   `enable_thinking:false`; full canonical history under `X-Loom-Session`, no
   explicit checkpoint header. The model must make exactly one
   `compaction.commit` call with valid JSON containing only non-empty
   `summary_text` (max 128 KiB); reasoning/content/controls are discarded and
   never persisted. Errors/timeouts/missing/invalid/multiple calls fail the
   compaction explicitly.
2. **Candidate context validation (pre-commit):** build a single candidate
   `HistoryRecord::Compaction { summary_text, metadata {kind, trigger,
   pre_tokens, summary_chars, summary_blob_bytes, archived_from_rev} }` and
   issue a caller-side `<context-ack/>` verification request over the candidate
   compacted canonical messages plus ephemeral request-only line discipline,
   `EXTENSION_INSTRUCTION`, and final user `EXTENSION_USER_PROMPT` (Loom chat
   validation requires a user query; the combination makes Qwen models
   reliably reply with the typed context-ack control instead of treating it as
   hidden output or selecting silence). Any failure leaves old canonical
   history untouched and emits `context.compaction.failed`/error.
3. **Commit transaction:** exact post-compaction canonical count is measured
   (placeholder user segment for blob-only histories), then
   `store.commit_context_rev(kind=Compaction, records=[single compaction
   record], token_count=post_tokens, loom_checkpoint=Some(checkpoint_name))`
   atomically archives the old `history.jsonl` to
   `history-archive/<old_rev>.jsonl` (when old rev > 0), writes the immutable
   snapshot `history-snapshots/<new_rev>.jsonl`, replaces `history.jsonl` with
   the single typed compaction record, updates `context_revisions`/session
   token count/checkpoint, and appends `context.committed` (store reporting
   `archive_path`). `system.txt` and `turn_suffix.txt` are never rewritten.
   Commit failure keeps old history effective and fails the compaction
   explicitly (no half-compacted state).
4. **Checkpoint/rebuild:** pins `gabby-<hash>-r<rev>`
   (`checkpoint.pinned {compaction:true}`) and deletes the old pin. If the pin
   fails, emits `context.rebuilding` and runs explicit `rebuild_context` from
   the committed canonical blob (`context.rebuilt` + pin on success, or
   `context.rebuild_failed` + typed error source `compaction_cache`); the
   compaction is still reported committed with `cache_rebuilt:false` and
   `cache_error`, canonical history is the valid single blob and the cache is
   explicitly `RebuildingContext` (next turn rebuilds). Pin failure never
   leaves a half-compacted file/DB state.
5. **Completion:** emits `context.compaction.committed {context_rev, kind,
   trigger, pre_tokens, post_tokens, summary_chars, summary_blob_bytes,
   archive_path, snapshot_path, checkpoint, pin_position, cache_rebuilt,
   cache_error, model_usage, model_timings, model_stats, stats}` and logs the
   same statistics. Cooperative/admin tasks then transition
   `CompactionCompleted → Idle`; forced compaction returns to `Preparing` for
   its turn. Failure transitions `CompactionFailed → Failed → Recover → Idle`;
   queued work proceeds after failure.

History rendering of the single compaction record uses the existing
`CanonicalHistoryRenderer`: system message from unchanged `system.txt`, then
the summary blob as a separate developer context message, then ephemeral
`turn_suffix.txt`/line discipline/typed turn signal, then the next user
utterance; no compaction instruction/reasoning/tool scratch/control markup is
ever in history or events.

## Queue / cancellation semantics while Compacting

- `Compacting` is not `Idle`: `advance_session` refuses to dequeue normal queue
  work, so new utterances arriving during compaction are durably enqueued in
  `session_queue` (text/audio capture quick ASR completion queues them) and
  wait. Queued entries can be coalesced or cancelled as groups (`queue_coalesce`
  / `queue_cancel_group` / `queue_cancel_entry`) without affecting the running
  compaction. After compaction completes (or fails), `advance_session` starts
  pending barge-in records first if any, then normal queued work (with normal
  dequeue-time coalescing).
- Compaction is **non-cancellable and cannot be barged in**: `SessionMachine`
  rejects `Cancel` from `Compacting` with `NotCancellable { phase }`;
  `turn_cancel` returns `not_cancellable`; `interrupt` returns
  `{accepted:false, partial:true, reason:"not_cancellable:compacting"}`
  (playback interruption still applies); `barge_in` while compacting registers
  `pending_barge_in` with `commit_race:"after_commit"`,
  `queued_after_commit:true`, `cancel_requested:false` and the barge-in
  half-turn is recorded only after compaction commits. No preemption or
  partial compaction state exists.

## Tests and live smoke

- `tests/turn_state_test.rs`: pure budget edge tests (256K defaults, exact
  boundaries, headroom overflow, requested output override, tight limits) and
  exhaustive machine sweep including `Compacting{turn_id:None/Some}`,
  `StartCompaction` from Idle and Preparing, `CompactionCompleted` returning
  to Idle vs Preparing, `CompactionFailed`, NotCancellable cancel rejects.
- `tests/turn_gateway_test.rs` M6 Fake Loom tests:
  - cooperative soft-threshold compaction overlapping speech playback
    (committed before playback finished), compaction request shape (only
    `compaction.commit`, separate compaction instruction, no line discipline),
    rewrite to single blob + archive/old snapshot + unchanged instruction
    files, blob rendered as developer context on next turn, queue entries
    arriving during compaction wait/cancel-as-group and process after commit,
    no compaction instruction/tool scratch/control leak in history/log,
    stats/ContextStats/events;
  - hard-budget forced compaction before admitting a turn (budget decision
    `compact_forced` → forced scheduled/started/committed → same turn retried
    against blob → commit rev3; ordering assertions, emergency=1, retry request
    includes blob + turn suffix, archive preserved);
  - compaction model failure keeps old context (history still only turn1, no
    archive), emits failed + error, queued turn processes afterward;
  - compaction non-cancellable + barge-in queued until after commit
    (`not_cancellable:compacting`, barge-in recorded after blob at rev3);
  - admin `context_compact forced` with persistent pin failure: committed blob
    + `cache_rebuilt:false` + `cache_error`, explicit rebuilding/rebuild_failed
    error events, cache `RebuildingContext`, next turn after clearing error
    recovers and commits rev3; admin `forced_started` counted but
    `emergency_compactions` unchanged;
  - admin compaction rejects active turn (`turn_active`), invalid mode,
    double trigger (`compacting`), and compacts empty history into a blob rev1
    (`archived_from_rev:0`, no archive).
- Live smoke (persistent `:8080` untouched; all 4 deployments still `ready`;
  temp `gabbyd` `:18095` with `config.example.toml`): turn1 "My favorite drink
  is green tea. Please remember that." → speak "Got it — green tea is your
  favorite drink!" rev1 tokens 1211; turn2 "My favorite number is seven." →
  speak "Noted — seven is your favorite number!" rev2 tokens 1250; admin
  `context_compact forced` → compaction model turn called `compaction.commit`
  with summary "User preferences: favorite drink is green tea; favorite number
  is seven. Assistant persona: Gabby, a concise friendly voice assistant that
  replies in one short sentence. No open tasks." (184 chars/bytes) →
  `context.compaction.committed` rev3 kind forced trigger admin post_tokens
  1223 archive `sessions/s1/history-archive/2.jsonl`, cache_rebuilt false,
  cache_error null; turn3 "What is my favorite drink and favorite number?" →
  speak "Your favorite drink is green tea and your favorite number is seven!"
  rev4 tokens 1254; live history `[compaction, turn]`; `system.txt` and
  `turn_suffix.txt` byte-identical; archive exists; compaction_stats
  `{forced_started:1, committed:1, failed:0, emergency_compactions:0, last
  status committed}`. (A first live attempt exposed that Loom requires a user
  query for blob-only chat requests; the ephemeral user ack prompt/placeholder
  count fix was verified by this smoke.)
