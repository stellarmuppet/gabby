# Control channel codec (M2)

Implementation: `src/control/` (`schema.rs`, `decoder.rs`, `line_discipline.rs`).
Design references: §3.2, §5.2–§5.3, §12.3/§12.6.

## Boundary rule

The model may write XML-like control elements in assistant content as
instructed by the versioned line discipline. The **inner-most
`ControlChannelDecoder`** consumes assistant content deltas (arbitrary chunk
boundaries) and emits ordered typed values:

- `BoundaryEvent::TextDelta(String)` / `BoundarySegment::FreeText(String)` —
  opaque free text (unescaped); never raw control markup.
- `BoundaryEvent::Control(ControlSignal)` / `BoundarySegment::Control(...)` —
  typed decoded signals.

No regex is used. The decoder is a schema-driven streaming state machine that
holds partial tags/entities across chunks. Unknown or malformed control syntax
**fails closed** as a typed `ControlDecodeError` and poisons the decoder
(subsequent calls return `Poisoned`). Assistant content leaving the Loom port
is already decoded (`ChatStreamEvent::FreeTextDelta`/`Control`); session,
storage, protocol, and UI layers never parse control out of free text. Tool
calls decode separately into typed `LoomToolCall` values; reasoning stays a
separate `ReasoningDelta` channel. User/ASR transcripts are never passed
through this codec.

## v1 schema (`CONTROL_SCHEMA_VERSION = 1`)

Grammar: self-closing elements only, `<name/>` or `<name attr="value" .../>`
(single or double quotes; optional whitespace before `/>` and between
attributes; no whitespace immediately after `<` or after `/`; no nested tags,
closing tags, declarations/comments).

| Element | Attributes | Typed signal |
|---|---|---|
| `<silent-response/>` | none | `ControlSignal::SilentResponse` (final outcome silence; must be sole non-whitespace content per line discipline) |
| `<close-audio/>` | none | `ControlSignal::CloseAudio` |
| `<voice id="..." instructions="..." speed="..." seed="..."/>` | at least one of: `id` (non-empty no control chars), `instructions` (non-empty), `speed` (finite `0.25..=4.0`), `seed` (unsigned decimal u64) | `ControlSignal::Voice(VoiceDirective)` |
| `<earcon id="..."/>` | `id` required: 1–64 ASCII alnum/`-`/`_`/`.` starting alnum | `ControlSignal::Earcon { id }` |
| `<feedback id="..." channels="spoken\|displayed\|both"/>` | `id` required (catalog id); optional `channels` enum | `ControlSignal::Feedback { id, channels: Option<FeedbackChannelSelection> }` |
| `<context-ack/>` | none | `ControlSignal::ContextAck` (caller-side context extension ack; consumed at boundary, never user-visible/persisted) |

Duplicate attributes, unknown attributes, missing required attributes, invalid
values, unknown elements, and malformed syntax are typed errors. Attribute
length is bounded (4096 chars); control tag size is bounded (4096 bytes).

## Escaping/entities

In free text, literal markup is escaped as `&lt;` / `&gt;` and literal `&` as
`&amp;`; `&quot;`/`&apos;` and decimal/hex numeric character references are
also decoded. Escaped markup decodes as opaque free text (e.g.
`&lt;silent-response/&gt;` is literal text, not a control signal). Unknown
complete entities ending in `;` and invalid numeric scalars fail closed as
`MalformedEntity`; a bare `&` not forming an entity (e.g. `AT&T`, or an
unterminated `&amp`) is preserved literally. Entities split across chunks are
held and resolved across chunks.

## Streaming behavior

- Text before a tag is emitted immediately; a partial tag (`<...` without `>`)
  is buffered across chunks; `finish()` rejects an unterminated tag.
- A partial entity (`&am`) is held across chunks; `finish()` flushes it
  literally if unterminated.
- Attribute values are entity-decoded; raw `<` in an attribute or a nested `<`
  inside a tag is rejected.
- `decode_all(input)` returns merged `BoundarySegment`s (adjacent text merged);
  `ControlChannelDecoder::feed` emits incremental `BoundaryEvent`s; helper
  `events_to_segments` merges adjacent text.

## Line discipline

`line_discipline_text()` returns `LINE_DISCIPLINE_V1` (version 1), the
ephemeral developer instruction that teaches the same schema (elements,
self-closing-only rule, escaping, context-ack extension turn, structured tools
for complex actions, transcripts never control). It is rendered by
`CanonicalHistoryRenderer` in a separate ephemeral developer segment and never
persisted in history.

## Tests

`tests/control_codec_test.rs` covers all signals/attributes, every split
boundary (including one-char chunks and three-way splits), quoted/escaped
attributes, entities/numeric entities/bare ampersands/malformed/unknown
entities, malformed/unknown/duplicate/missing/out-of-range attributes, nested
and closing tags, size limits, poison/finish semantics, schema-version refusal,
and line-discipline content.
