# Loom backend port, HTTP/SSE adapter, cache manager, renderer (M2)

Implementation: `src/loom/` (`port.rs`, `models.rs`, `http.rs`, `sse.rs`,
`cancel.rs`, `cache.rs`, `render.rs`, `fake.rs`). Design references:
§5.1–§5.5, §6.1, §6.4, §12.5.

## Port (`LoomBackend`)

`LoomHttpClient` is the default adapter; an in-process adapter can implement
the same object-safe trait (`BoxFuture` returns) later without touching core.
Methods:

- `chat_stream(ChatRequest, CancelToken) -> ChatEventStream` (streaming SSE,
  `include_usage: true`). Events: `ResponseStarted`, `ReasoningDelta`,
  `FreeTextDelta`, `Control(ControlSignal)`, `ToolCalls`, `Usage`, `Finished`,
  `Error`, `Cancelled`. Assistant `content` deltas are decoded at this boundary
  by `ControlChannelDecoder`; raw control tags never appear as free text.
- `count_chat_input(ChatCountRequest) -> u64` (`POST
  /v1/chat/completions/input_tokens`; stateless, never sends session/checkpoint
  headers).
- `pin_checkpoint` / `delete_checkpoint` / `suspend_checkpoint`
  (`/v1/checkpoints/NAME`, `/suspend`, DELETE with `X-Loom-Model`; pin requires
  `X-Loom-Session`), returning typed `CheckpointInfo`.
- `transcribe(TranscribeRequest)` — multipart `POST /v1/audio/transcriptions`
  (`model`, `file` with filename/media type, optional `language`/`prompt`/
  `temperature`, `response_format=json`), typed `TranscribeResult` with
  text/timings/`Loom-Request-Metrics` header, resolved alias deployment/preset.
- `synthesize(SpeechRequest, CancelToken)` — `POST /v1/audio/speech` with
  `response_format:"pcm"`; `SpeechFormat::Sse` (`stream_format:"sse"`, base64
  `speech.audio.delta`/`speech.audio.done`) or `SpeechFormat::Pcm` (binary
  `audio/pcm;rate=…;channels=…` chunks + synthesized `Done`).
- `health()` — `GET /v1/status`, returns endpoints' deployments and per-alias
  readiness (`all_aliases_ready`).

### Errors

Typed `LoomError` variants: `Config`, `UnknownAlias`, `Transport`, `Cancelled`,
`Timeout`, `InvalidRequest`, `NotFound`, `Conflict` (`409 ALREADY_EXISTS`),
`Busy` (other 409), `Unavailable` (503), `HttpStatus`, `RemoteError` (SSE error
object), `Protocol` (malformed JSON/SSE/stream without `[DONE]`), `Control`
(boundary decode error, fail-closed). HTTP errors parse Loom's
`{"error":{"message","code","type"}}` envelope.

### Request construction and headers

- Logical aliases (`chat`, `quick-asr`, `quality-asr`, `tts`) resolve through
  `ModelRegistry` from `config.toml`; deployment ids/presets/endpoints live only
  in config. Requests send both JSON `model` = resolved deployment and
  `X-Loom-Model: <deployment>`.
- Chat request body: `model`, structured `messages` (roles system/developer/
  user/assistant/tool preserved; optional `tool_calls`, `tool_call_id`,
  `name`, `reasoning_content`), `tools` (function schema array), sampling fields
  (`max_tokens`, `temperature`, `top_p`, `top_k`, `seed`, `enable_thinking`,
  `reasoning_effort`, `preserve_thinking`), `stream:true`,
  `stream_options:{include_usage:true}`; optional `X-Loom-Session`,
  `X-Loom-Checkpoint` headers.
- Streamed tool calls arrive as typed `LoomToolCall { index?, id?, type
  "function", function { name, arguments } }`; shape/type/name/arguments are
  validated, invalid shapes fail closed as `Protocol`.
- `CancelToken` (watch-channel based, no lost wakeups): cancelling a stream
  selects cancellation, emits `ChatStreamEvent::Cancelled` (or speech
  `Cancelled`), drops the response connection (server observes disconnect) and
  closes the channel. Pre-cancelled requests return `Err(Cancelled)` without
  sending.

### SSE parsing

`SseParser` incrementally parses `event:`/`data:`/comments/CRLF/LF/multi-line
data across arbitrary byte chunks, ignores heartbeats/comments, rejects
invalid UTF-8 lines, and returns typed `SseEvent`s. Chat SSE chunks parse
`choices[].delta.{reasoning_content,content,tool_calls}`,
`finish_reason`, and the usage-only chunk (`usage` + `timings`, including
`prompt_tokens_details.cached_tokens`, `cache_n`, `prompt_n`, `prompt_ms`,
`predicted_*`, `queue_ms`, optional `draft_*`). `timings` unknown fields are
preserved in `RequestTimings.extra`. `[DONE]` finishes the control decoder and
ends the stream; EOF without `[DONE]` is a protocol error.

## Cache manager (`SessionCacheManager`)

- Stable session key: `session_key(session_id) = "gabby-<session_id>"`. The
  gateway scopes this per persona by passing `"<persona_id>--<session_id>"`
  (e.g. `gabby-alice--s1`), and makes checkpoint names/state scoped the same
  way, so identical session ids in different personas never collide in the
  deployment-wide Loom namespace.
- Deterministic last-good checkpoint name: `checkpoint_name(session_id,
  context_rev) = "gabby-<16-hex-sha256(session_id)>-r<rev>"` (valid Loom 1–64
  ASCII name).
- State per session: `session_key`, `context_rev`, `last_good_checkpoint`,
  `last_good_position`, `CacheStatus::{Ready, RebuildingContext{reason}}`.
- `prepare_request`: sets `alias`, `X-Loom-Session`, and `X-Loom-Checkpoint`
  when `Ready` (canonical rewind/extend from last-good); omits checkpoint while
  `RebuildingContext` (full canonical history under session key).
- `pin_after_commit(session_id, context_rev)`: pins the new checkpoint, records
  position, marks `Ready`, emits `CheckpointPinned` (and `ContextRebuilt` if
  recovering), then deletes the previous pin and emits `CheckpointDeleted`
  (cleanup errors are returned explicitly in `PinRecord.cleanup_error`, never
  silently ignored). Re-pinning the same revision while `Ready` is a no-op.
  Pin failures emit `CheckpointPinFailed`; missing session/checkpoint/conflict/
  busy/invalid-request failures transition to `RebuildingContext` with an
  explicit `RebuildingContext` event and return the typed error.
- `handle_chat_error(session_id, error, used_checkpoint)`: missing session or
  checkpoint/cache mismatch transitions to `RebuildingContext` and emits the
  event; other errors leave cache state intact.
- `prepare_rebuild_request`: explicit canonical rebuild route (no checkpoint
  header) while in/entering `RebuildingContext`.
- `prepare_fork_request(source_session_id, source_context_rev,
  new_session_id)`: destination session key + source checkpoint header (fork
  reuses the pinned prefix or processes full history on miss).
- `prepare_rewind_request(session_id, target_context_rev)`: same session key +
  checkpoint name for the target revision.
- `suspend_last_good` / `delete_last_good` wrappers; `take_events()` drains
  typed `CacheEvent`s for logging/UI.

## Canonical history renderer (`CanonicalHistoryRenderer`)

- `render_messages(system_text, history, EphemeralTurnContext,
  current_utterance)` validates each `HistoryRecord` (v1) and emits ordered,
  boundary-preserving `ChatMessage`s:
  - system message = `system.txt` contents (if non-empty);
  - `Turn` -> `user` message with selected transcript text + `assistant`
    message with final response text, or empty `assistant` content for typed
    silence (never injected control markup);
  - `BargeIn` -> separate `developer` interruption marker + `user` half-turn
    transcript (marker never shares the transcript string);
  - `Compaction` -> separate `developer` message containing the opaque summary
    blob;
  - ephemeral `turn_suffix` report -> separate `developer` segment; line
    discipline v1 -> separate `developer` segment; typed `TurnSignal` ->
    separate `developer` JSON segment (`Turn signal (JSON): {...}`) containing
    no transcript/response free text;
  - current utterance -> last `user` message.
- `render_request` builds a `ChatRequest` with alias/tools/sampling and no
  session/checkpoint headers (cache manager adds them).
- `TurnSignal` fields: `response_style`, `max_sentences`, `follow_up`,
  `close_mic`, `response_modality`, `allowed_tools`, `voice`.

## Fake Loom fixture (`FakeLoom`)

Plain `std::net` HTTP/1.1 fixture server (no GPU/network) for deterministic
tests: scripted chat SSE plans (split writes/delays, hold-open cancellation),
tool calls, JSON errors, SSE errors, input_tokens, checkpoint state
(pin/suspend/delete/duplicate/busy/restart loss), multipart transcription,
speech SSE/PCM, `/v1/status` deployment readiness, request recording/header
inspection, `simulate_restart()`, `cancel_observed()`.

## Live health check

`gabby [--config FILE] health [--json]` resolves aliases from config and calls
`GET /v1/status` via the adapter; all configured aliases must report
`registration=ready` (exit 0), otherwise it prints explicit readiness and exits
1. Verified against the persistent local `:8080` stack.

## Tests

`tests/loom_http_test.rs`, `tests/loom_cache_test.rs`,
`tests/loom_render_test.rs`, `tests/control_codec_test.rs`.
