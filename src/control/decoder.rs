// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Schema-driven streaming control-channel decoder.
//!
//! `ControlChannelDecoder` consumes assistant content deltas (arbitrary string
//! chunk boundaries) and emits ordered typed [`BoundaryEvent`]s: opaque
//! `TextDelta` free text (fully unescaped) and typed [`ControlSignal`]s.
//! Control syntax never leaks as text; any `<` that does not open a valid
//! control element, malformed tag/attribute, unknown element/attribute, or
//! malformed entity fails closed as a typed [`ControlDecodeError`] and poisons
//! the decoder.

use crate::control::schema::{
    CONTROL_SCHEMA_VERSION, ControlDecodeError, ControlSchema, ControlSignal,
    MAX_CONTROL_TAG_BYTES, MAX_ENTITY_BODY, entity_prefix_allowed, resolve_entity,
};

#[derive(Debug, Clone, PartialEq)]
pub enum BoundaryEvent {
    /// Opaque free-text delta (unescaped; contains no control markup).
    TextDelta(String),
    /// Typed control signal decoded from an XML-like control element.
    Control(ControlSignal),
}

#[derive(Debug, Clone, PartialEq)]
pub enum BoundarySegment {
    FreeText(String),
    Control(ControlSignal),
}

#[derive(Debug, Clone)]
enum DecodeState {
    Text,
    Tag { buf: String },
    Failed,
}

pub struct ControlChannelDecoder {
    schema: ControlSchema,
    state: DecodeState,
    text_buf: String,
    pending_entity: Option<String>,
    finished: bool,
}

impl Default for ControlChannelDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlChannelDecoder {
    pub fn new() -> Self {
        Self::with_schema(ControlSchema::v1())
    }

    pub fn with_schema(schema: ControlSchema) -> Self {
        Self {
            schema,
            state: DecodeState::Text,
            text_buf: String::new(),
            pending_entity: None,
            finished: false,
        }
    }

    pub fn schema(&self) -> ControlSchema {
        self.schema
    }

    /// Feed the next assistant content delta (arbitrary chunk boundary).
    pub fn feed(&mut self, chunk: &str) -> Result<Vec<BoundaryEvent>, ControlDecodeError> {
        if matches!(self.state, DecodeState::Failed) {
            return Err(ControlDecodeError::Poisoned);
        }
        if self.finished {
            return Err(ControlDecodeError::Finished);
        }
        if let Err(err) = self.schema.validate() {
            self.state = DecodeState::Failed;
            return Err(err);
        }
        let mut events = Vec::new();
        let result = self.feed_inner(chunk, &mut events);
        if let Err(err) = result {
            self.state = DecodeState::Failed;
            return Err(err);
        }
        Ok(events)
    }

    fn feed_inner(
        &mut self,
        chunk: &str,
        events: &mut Vec<BoundaryEvent>,
    ) -> Result<(), ControlDecodeError> {
        let mut chars = chunk.chars().peekable();
        while let Some(mut ch) = chars.next() {
            match &mut self.state {
                DecodeState::Failed => return Err(ControlDecodeError::Poisoned),
                DecodeState::Tag { buf } => {
                    if ch == '<' {
                        return Err(ControlDecodeError::NestedTag);
                    }
                    buf.push(ch);
                    if buf.len() > MAX_CONTROL_TAG_BYTES {
                        return Err(ControlDecodeError::TagTooLong);
                    }
                    if ch == '>' {
                        let body = &buf[1..buf.len() - 1];
                        let signal = self.schema.parse_tag_body(body)?;
                        events.push(BoundaryEvent::Control(signal));
                        self.state = DecodeState::Text;
                    }
                    continue;
                }
                DecodeState::Text => {
                    // Resolve any pending entity first, possibly reprocessing
                    // the current character as ordinary text.
                    if let Some(mut pending) = self.pending_entity.take() {
                        if ch == ';' {
                            let decoded = resolve_entity(&pending)?;
                            self.text_buf.push(decoded);
                            continue;
                        }
                        if entity_prefix_allowed(&pending, ch)
                            && pending.len() < MAX_ENTITY_BODY
                        {
                            pending.push(ch);
                            self.pending_entity = Some(pending);
                            continue;
                        }
                        // Not an entity (or too long): emit literal '&' +
                        // pending and reprocess the current char below.
                        self.text_buf.push('&');
                        self.text_buf.push_str(&pending);
                        self.pending_entity = None;
                    }
                    if ch == '&' {
                        self.pending_entity = Some(String::new());
                        continue;
                    }
                    if ch == '<' {
                        if !self.text_buf.is_empty() {
                            events.push(BoundaryEvent::TextDelta(std::mem::take(
                                &mut self.text_buf,
                            )));
                        }
                        let mut buf = String::with_capacity(16);
                        buf.push('<');
                        self.state = DecodeState::Tag { buf };
                        continue;
                    }
                    let _ = &mut ch;
                    self.text_buf.push(ch);
                }
            }
        }
        // Flush safe free text at end of each feed; a partial entity stays
        // buffered across chunks.
        if !self.text_buf.is_empty() {
            events.push(BoundaryEvent::TextDelta(std::mem::take(&mut self.text_buf)));
        }
        Ok(())
    }

    /// Finish the stream, flushing any pending literal and validating that no
    /// partial tag remains. After `finish`, further calls fail closed.
    pub fn finish(&mut self) -> Result<Vec<BoundaryEvent>, ControlDecodeError> {
        if matches!(self.state, DecodeState::Failed) {
            return Err(ControlDecodeError::Poisoned);
        }
        if self.finished {
            return Err(ControlDecodeError::Finished);
        }
        if let Err(err) = self.schema.validate() {
            self.state = DecodeState::Failed;
            self.finished = true;
            return Err(err);
        }
        if let DecodeState::Tag { .. } = self.state {
            self.state = DecodeState::Failed;
            self.finished = true;
            return Err(ControlDecodeError::UnterminatedTag);
        }
        let mut events = Vec::new();
        if let Some(pending) = self.pending_entity.take() {
            self.text_buf.push('&');
            self.text_buf.push_str(&pending);
        }
        if !self.text_buf.is_empty() {
            events.push(BoundaryEvent::TextDelta(std::mem::take(&mut self.text_buf)));
        }
        self.finished = true;
        Ok(events)
    }
}

fn push_segment(segments: &mut Vec<BoundarySegment>, event: BoundaryEvent) {
    match event {
        BoundaryEvent::TextDelta(text) => {
            if text.is_empty() {
                return;
            }
            match segments.last_mut() {
                Some(BoundarySegment::FreeText(existing)) => existing.push_str(&text),
                _ => segments.push(BoundarySegment::FreeText(text)),
            }
        }
        BoundaryEvent::Control(signal) => segments.push(BoundarySegment::Control(signal)),
    }
}

fn segments_from_events(events: Vec<BoundaryEvent>) -> Vec<BoundarySegment> {
    let mut segments = Vec::new();
    for event in events {
        push_segment(&mut segments, event);
    }
    segments
}

/// Convenience: decode a full content string into ordered segments.
pub fn decode_all(input: &str) -> Result<Vec<BoundarySegment>, ControlDecodeError> {
    decode_all_with_schema(&ControlSchema::v1(), input)
}

pub fn decode_all_with_schema(
    schema: &ControlSchema,
    input: &str,
) -> Result<Vec<BoundarySegment>, ControlDecodeError> {
    let mut decoder = ControlChannelDecoder::with_schema(*schema);
    let mut segments = Vec::new();
    for event in decoder.feed(input)? {
        push_segment(&mut segments, event);
    }
    for event in decoder.finish()? {
        push_segment(&mut segments, event);
    }
    Ok(segments)
}

/// Convenience: decode one chunk of a stream (callers streaming across chunks
/// keep a `ControlChannelDecoder`).
pub fn decode_chunk(chunk: &str) -> Result<Vec<BoundaryEvent>, ControlDecodeError> {
    let mut decoder = ControlChannelDecoder::new();
    let mut events = decoder.feed(chunk)?;
    events.extend(decoder.finish()?);
    Ok(events)
}

/// Helper for tests/callers to merge streamed events into segments.
pub fn events_to_segments(events: Vec<BoundaryEvent>) -> Vec<BoundarySegment> {
    segments_from_events(events)
}

pub fn schema_version() -> u32 {
    CONTROL_SCHEMA_VERSION
}
