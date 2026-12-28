# Public protocol, gateway, capture/queue/ASR, debug web UI (M3)

> M4 extends this protocol with turn/feedback/settings/stats/log-tail
> commands, `response.final`/`playback.*`/turn/tool/context events, SessionView
> `active_turn`/`pending_switch`/`metadata`, and the full debug UI knobs; see
> [`turn-loop.md`](turn-loop.md). M3 behavior below remains valid.

Implementation: `src/protocol/{wire,view}.rs`, `src/daemons/{gateway,transport,wav}.rs`,
`web/{index.html,app.js}`, `bin/gabbyd.rs`, `bin/gabby.rs`. Design references:
§4, §5.2–§5.5, §6.2–§6.4, §7, §12.

## Transports (same typed public protocol)

- **HTTP** (default `127.0.0.1:8090`):
  - `GET /` → embedded debug console `index.html`; `GET /app.js` → embedded UI JS (CSP `default-src 'self'`, no external resources).
  - `GET /v1/health` → `{"status":"ok","server":"gabby","version":"0.1.0","protocol_version":1}`.
  - `POST /v1/protocol` → one JSON `ClientMessage` (hello/attach/command) to one `ServerMessage` response envelope (stateless; commands may carry top-level `persona_id`/`session_id` for context).
  - `GET /v1/events?persona_id=&session_id=&since_rev=` → SSE stream of typed `SessionEvent` envelopes (`data: {...}\n\n`). Replays events with `rev > since_rev` (if given; default live-only); subscribes before reading replay to avoid gaps; events are filtered by persona+session and deduped by rev. A future `since_rev` returns an explicit `gap` error.
  - `GET /v1/ws` → WebSocket upgrade (same protocol as newline JSON on the Unix socket). Live session events are pushed as `Event` frames after attach; attach/switch snapshot resets the per-connection rev cursor.
- **Unix domain socket** `$GABBY_HOME/run/gabbyd.sock` (0600): newline-delimited JSON `ClientMessage` lines in, `ServerMessage` lines out, same connection/session lock semantics.
- No privileged/hidden routes: the debug UI uses only `/v1/ws` (plus static assets).

## Wire envelopes (`v: 1`)

`ClientMessage` (tagged `type`): `hello {v, client?}`, `attach {v, request_id, persona_id?, session_id, since_rev?}`,
`command {v, request_id, persona_id?, session_id?, command}`.

`ServerMessage` (tagged `type`): `hello {server, version, protocol_version}`,
`attached {request_id, view: SessionView, replay: [SessionEvent], gap}`,
`result {request_id, result}`, `error {request_id?, error: {code, message}}`,
`event {event: SessionEvent}`.

Unsupported versions, bad JSON, unknown fields, invalid commands, store errors, and state-machine rejects are explicit `error` envelopes with typed codes (`bad_request`, `not_found`, `session_locked`, `capture_active`, `invalid_state`, `not_attached`, `surface_not_bound`, `capture_too_large`, `invalid_audio`, `unknown_alias`, `schema_incompatible`, ...). Every command has a `request_id` and receives a `result` or `error`.

### Session attach / lock / replay

- `attach` returns a `SessionView` snapshot: persona/session ids, display name, kind, parent/seed metadata, `schema_version`, latest session-event `rev`, `context_rev`, active capture/turn/compaction, durable queue, bound surfaces, recent utterances with immutable revisions + selected text, last events (bounded), checkpoint/token stats.
- Connections are persistently locked to the attached session; multiple connections may attach/observe. A command with an explicit session that conflicts with the attachment is rejected as `session_locked`.
- Reconnect with `since_rev=N` replays session-log events with `rev > N`; `since_rev` ahead of the log sets `gap=true` with a fresh snapshot. Fresh attach returns the snapshot (`last_events` included) and no replay.
- `session.switch {session_id, surface_id?}` atomically changes the connection lock (and optionally the surface binding) after validating the target; result is the new `SessionView`. M3 has no turn loop, so switch is immediate at idle; M5 adds finish-turn-then-switch. `snapshot` refreshes the current view.

### Commands

Admin/dictionary: `persona_create`, `persona_list`, `persona_show`, `session_create`, `session_list`, `session_show`, `session_fork`, `session_bootstrap`, `session_switch`, `snapshot`, `surface_bind`, `surface_list`.

Capture (`utturn`): `capture_begin {surface_id, sample_rate, channels}`, `capture_append {utterance_id, pcm_base64}`, `capture_commit {utterance_id}`, `capture_abort {utterance_id, reason?}`, `capture_upload {surface_id, audio_base64, media_type?, sample_rate?, channels?}`.
- Surface binding must match the attached session (`surface_not_bound` otherwise); an input surface has one active capture.
- `capture_begin` generates an utterance id, creates a draft utterance, opens a private temp PCM file, starts the pure `CaptureMachine` (`Idle → Capturing`), emits `capture.started`, and schedules a capture timeout.
- `capture_append` base64-decodes PCM16LE, validates capture/session and max size, appends to the temp file, updates machine bytes; emits no per-chunk event.
- `capture_commit` transitions `Capturing → Finalizing`, wraps PCM16 in a WAV container (`daemons/wav.rs`, header geometry/duration), stores the audio artifact (`artifacts/audio/<utterance_id>.wav` with sha256/bytes/media type), finalizes the utterance (`captured`), enqueues a durable `session_queue` entry, logs `capture.committed`/`capture.finalized`, removes the temp file, and auto-starts the quick ASR job. Result: `{utterance, queue_entry, job_id}`.
- `capture_upload` accepts a WAV file (parses geometry/duration; rejects non-PCM16/truncated) or raw PCM16 with explicit geometry, stores it, creates a captured utterance, enqueues it, logs `capture.uploaded`, and auto-starts quick ASR.
- `capture_abort` (and timeout/disconnect) runs the pure machine to `Idle` with cleanup, sets the utterance `aborted`, and emits explicit `capture.aborted` / `capture.timeout` / `capture.disconnected`. Disconnect aborts captures owned by the closing connection. Switching a surface with an active capture is rejected (`capture_active`) rather than silently dropping it.
- `wav` parse/encode tests: roundtrip 16k mono / 24k stereo, odd length, invalid geometry, truncated/unsupported bits.

Transcripts: `transcript_list {utterance_id}`, `transcript_quality {utterance_id, language?}` (starts async `quality-asr` job), `transcript_select {utterance_id, revision_id}` (updates selected pointer, returns `{revision, context_dirty}` where `context_dirty` is true when the utterance appears in committed history; emits `transcript.revised`).

Queue: `queue_list`, `queue_enqueue {utterance_id, kind?, coalesce_group?, cancel_group?}`, `queue_coalesce {coalesce_group, reason?, session_id?}`, `queue_cancel_group {cancel_group, reason?, session_id?}`, `queue_cancel_entry {entry_id, reason?}`, `queue_activate`. Durable `session_queue` states/positions/groups via M1 store; events `utterance.queued/dequeued/completed/cancelled/coalesced`. No turn loop yet: `queue_activate` marks an entry `active` and records `utterance.dequeued`; M4 consumes queued work.

ASR jobs: `asr_jobs {session_id?}`, `asr_cancel {job_id, reason?}`. Quick ASR auto-starts on capture commit/upload (`quick-asr` alias); quality ASR starts on `transcript_quality` (`quality-asr` alias). Jobs use the pure `JobMachine` (`Queued → Running → Succeeded/Failed/Cancelled`; timeout via `asr_timeout`; cancellation via `CancelToken`; stale/terminal events rejected and logged, never committing a revision after cancel/timeout). Events: `asr.queued`, `asr.started`, `asr.completed`, `asr.failed`, `asr.cancelled`, plus store `transcript.revised` (immutable revision; provenance metadata includes alias/deployment/preset/job id/timings; quick revision auto-selected, quality does not auto-select). Failure paths set quick utterance `failed` (cancel → `interrupted`) and emit explicit structured events/logs.

## Pure state machines (M3)

- `src/core/surface.rs` (`SurfaceBindingMachine`): `Unbound → Bound{session_id}`; `Bound → Switching{from,to,command_id} → Bound{to}` or failure back to `Bound{from}`; stale command ids and invalid transitions are typed rejects; no half-bound state. Gateway uses it for `surface_bind`/`session_switch`/`session_switch` with surface and persists via `surfaces`.
- `src/core/capture.rs` (`CaptureMachine`): `Idle → Capturing → Finalizing → Idle`; Begin/Append/Commit/Finalized/FinalizeFailed/Abort/Timeout/Disconnect; stale utterance ids, empty commit, zero append, overflow, busy-begin are typed rejects; actions describe draft/temp/finalize/cleanup/persist/event effects.
- Exhaustive state × event sweeps in `tests/daemons_state_test.rs` assert exact transition/reject counts and edge outcomes (Surface 3×8, Capture 3×16).

## Gateway state & observability

`Gateway` (`src/daemons/gateway.rs`) owns cached persona stores (hard schema checks via `open_persona`), capture runtimes (temp file, machine state, timeout task, owner connection), surface machine states, ASR job runtimes (`JobMachine`), and per-session last-published rev. After mutations it drains new session-log events (`rev > last_published`) and broadcasts typed `GatewayEvent {persona_id, event}` to connected clients/SSE. Commands, captures, ASR outcomes, errors, and connection events are logged to `$GABBY_HOME/logs/gabbyd.jsonl` with correlation ids.

`gabbyd` starts the M3 gateway: loads config/home, verifies schema/migrations (hard-fail), opens canonical log, binds `server.http_listen` and Unix socket `$GABBY_HOME/run/gabbyd.sock` (0600), writes `$GABBY_HOME/run/gabbyd.pid`, logs `daemon.started`, serves HTTP/WS/SSE and Unix JSON until SIGINT/SIGTERM, then removes pid/socket and logs `daemon.stopped`. `gabbyd --check` remains the config/schema dry-run.

## Debug-quality web UI shell (`web/`)

`web/index.html` + `web/app.js` (bundled by `include_str!` into `gabbyd`) is a rough functional public-protocol client:
- WebSocket `/v1/ws` hello/attach/command/event envelope handling and raw protocol inspector;
- persona list/create/select; session list/create/switch; snapshot refresh;
- surface bind (`web-debug`), live Listen/Stop capture via `getUserMedia` + `AudioContext` (linear resample to 16 kHz PCM16 chunks over `capture_begin`/`capture_append`/`capture_commit`), Abort capture, WAV upload (`capture_upload`);
- queue table with activate/cancel entry/coalesce group/cancel group;
- utterances with selected transcript, immutable revisions, Quality ASR trigger, revision selection;
- live event list and error display.
It has no privileged routes or backends; it uses only `/v1/ws` + static assets (verified by tests).

## Tests

`tests/gateway_test.rs` covers static/health/HTTP protocol, public-UI-only checks, WS hello/attach/capture/quick ASR/quality ASR/revisions/selection/context_dirty/queue/abort, timeout/disconnect/observer replay/gap, session lock/switch/surface binding/active-capture refusal, fork/bootstrap, ASR timeout/cancel/failure, SSE replay+live, Unix socket parity. Live GPU0 smoke verified `gabbyd` + `capture_upload` WAV → Granite quick-asr transcript → Qwen3-ASR quality revision → selection on persistent `:8080` (no Qwen4 call, service untouched).
