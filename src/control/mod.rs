// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Line-discipline schema and the inner-most model control-channel codec.
//!
//! The codec is a schema-driven streaming state machine (not a regex). It
//! consumes assistant content deltas and splits them into ordered typed
//! [`BoundaryEvent`]s (`TextDelta` opaque free text and typed [`ControlSignal`]
//! values) before any higher layer sees model content. Unknown/malformed
//! control syntax fails closed as a typed [`ControlDecodeError`]. User/ASR
//! transcripts are never passed through this codec.

pub mod decoder;
pub mod line_discipline;
pub mod schema;

pub use decoder::{
    BoundaryEvent, BoundarySegment, ControlChannelDecoder, decode_all, decode_all_with_schema,
    decode_chunk, events_to_segments, schema_version,
};
pub use line_discipline::{
    LINE_DISCIPLINE_V1, LINE_DISCIPLINE_VERSION, line_discipline_text,
};
pub use schema::{
    CONTROL_SCHEMA_VERSION, ControlDecodeError, ControlSchema, ControlSignal, FeedbackChannelSelection,
    VoiceDirective,
};
