// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Versioned control-element schema (v1): typed signals, strict attribute
//! grammar/validation, and entity decoding. No regex is used anywhere.

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const CONTROL_SCHEMA_VERSION: u32 = 1;
pub const MAX_CONTROL_TAG_BYTES: usize = 4096;
pub const MAX_ATTR_VALUE_CHARS: usize = 4096;
pub const MAX_ENTITY_BODY: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ControlDecodeError {
    #[error("unterminated control tag at end of stream")]
    UnterminatedTag,
    #[error("nested '<' inside control tag")]
    NestedTag,
    #[error("control tag exceeds {MAX_CONTROL_TAG_BYTES} bytes")]
    TagTooLong,
    #[error("malformed control syntax: {0}")]
    Malformed(String),
    #[error("unknown control element <{name}>")]
    UnknownControl { name: String },
    #[error("unknown attribute {attribute:?} on <{element}>")]
    UnknownAttribute { element: String, attribute: String },
    #[error("missing attribute {attribute:?} on <{element}>")]
    MissingAttribute { element: String, attribute: String },
    #[error("duplicate attribute {attribute:?} on <{element}>")]
    DuplicateAttribute { element: String, attribute: String },
    #[error("invalid value for {element}.{attribute}: {reason}")]
    InvalidAttributeValue {
        element: String,
        attribute: String,
        reason: String,
    },
    #[error("malformed entity: {0}")]
    MalformedEntity(String),
    #[error("unterminated quoted attribute value")]
    UnterminatedQuote,
    #[error("decoder is poisoned after a previous failure")]
    Poisoned,
    #[error("decoder already finished")]
    Finished,
    #[error("unsupported control schema version {found} (expected {expected})")]
    UnsupportedSchemaVersion { found: u32, expected: u32 },
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum FeedbackChannelSelection {
    Spoken,
    Displayed,
    Both,
}

impl FeedbackChannelSelection {
    pub fn as_str(&self) -> &'static str {
        match self {
            FeedbackChannelSelection::Spoken => "spoken",
            FeedbackChannelSelection::Displayed => "displayed",
            FeedbackChannelSelection::Both => "both",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "spoken" => Some(FeedbackChannelSelection::Spoken),
            "displayed" => Some(FeedbackChannelSelection::Displayed),
            "both" => Some(FeedbackChannelSelection::Both),
            _ => None,
        }
    }
}

/// Typed utterance-level voice override (`<voice .../>`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct VoiceDirective {
    pub id: Option<String>,
    pub instructions: Option<String>,
    pub speed: Option<f64>,
    pub seed: Option<u64>,
}

/// Typed control signals emitted by the inner-most control-channel codec.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "signal", rename_all = "snake_case")]
pub enum ControlSignal {
    SilentResponse,
    CloseAudio,
    Voice(VoiceDirective),
    Earcon { id: String },
    Feedback {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channels: Option<FeedbackChannelSelection>,
    },
    ContextAck,
}

impl ControlSignal {
    pub fn element_name(&self) -> &'static str {
        match self {
            ControlSignal::SilentResponse => "silent-response",
            ControlSignal::CloseAudio => "close-audio",
            ControlSignal::Voice(_) => "voice",
            ControlSignal::Earcon { .. } => "earcon",
            ControlSignal::Feedback { .. } => "feedback",
            ControlSignal::ContextAck => "context-ack",
        }
    }
}

/// Versioned control schema. v1 is the closed element/attribute grammar.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct ControlSchema {
    pub version: u32,
}

impl Default for ControlSchema {
    fn default() -> Self {
        Self::v1()
    }
}

impl ControlSchema {
    pub fn v1() -> Self {
        Self {
            version: CONTROL_SCHEMA_VERSION,
        }
    }

    pub fn validate(&self) -> Result<(), ControlDecodeError> {
        if self.version != CONTROL_SCHEMA_VERSION {
            return Err(ControlDecodeError::UnsupportedSchemaVersion {
                found: self.version,
                expected: CONTROL_SCHEMA_VERSION,
            });
        }
        Ok(())
    }

    /// Parse the body between `<` and `>` into a typed control signal.
    ///
    /// Grammar (v1): `<name/>` or `<name attr="value" other='value'/>`.
    /// Attribute delimiters may be double or single quotes; entities are
    /// decoded in attribute values. All elements are self-closing; nested or
    /// paired tags and closing tags are rejected.
    pub fn parse_tag_body(&self, body: &str) -> Result<ControlSignal, ControlDecodeError> {
        self.validate()?;
        if body.is_empty() {
            return Err(ControlDecodeError::Malformed("empty control tag".to_string()));
        }
        let starts = body.trim_start();
        if starts.starts_with('/') {
            return Err(ControlDecodeError::Malformed(
                "closing tags are not valid control syntax".to_string(),
            ));
        }
        if starts.starts_with('!') || starts.starts_with('?') {
            return Err(ControlDecodeError::Malformed(
                "declarations/comments are not control syntax".to_string(),
            ));
        }
        if starts.len() != body.len() {
            return Err(ControlDecodeError::Malformed(
                "whitespace is not allowed immediately after '<'".to_string(),
            ));
        }
        if !body.ends_with('/') {
            return Err(ControlDecodeError::Malformed(
                "control elements must be self-closing (<name .../>)".to_string(),
            ));
        }
        let trimmed = body[..body.len() - 1].trim_end();
        if trimmed.is_empty() {
            return Err(ControlDecodeError::Malformed(
                "missing control element name".to_string(),
            ));
        }

        // Parse element name.
        let mut pos = 0usize;
        let bytes = trimmed.as_bytes();
        if !bytes[0].is_ascii_lowercase() {
            return Err(ControlDecodeError::Malformed(
                "control element names start with a lowercase letter".to_string(),
            ));
        }
        while pos < bytes.len()
            && (bytes[pos].is_ascii_lowercase() || bytes[pos] == b'-')
        {
            pos += 1;
        }
        let name = &trimmed[..pos];
        let rest = &trimmed[pos..];
        if !rest.is_empty() && !rest.starts_with(|c: char| c.is_ascii_whitespace()) {
            return Err(ControlDecodeError::Malformed(format!(
                "unexpected character after control element name {name:?}"
            )));
        }
        let known = matches!(
            name,
            "silent-response" | "close-audio" | "voice" | "earcon" | "feedback" | "context-ack"
        );
        if !known {
            return Err(ControlDecodeError::UnknownControl {
                name: name.to_string(),
            });
        }
        let attrs = parse_attributes(name, rest)?;
        build_signal(name, attrs)
    }
}

fn parse_attributes(
    element: &str,
    input: &str,
) -> Result<Vec<(String, String)>, ControlDecodeError> {
    let mut parser = AttrParser {
        element,
        input,
        pos: 0,
    };
    let mut attrs: Vec<(String, String)> = Vec::new();
    loop {
        parser.skip_ws();
        if parser.is_end() {
            break;
        }
        let attr = parser.parse_name()?;
        if attrs.iter().any(|(existing, _)| existing == &attr) {
            return Err(ControlDecodeError::DuplicateAttribute {
                element: element.to_string(),
                attribute: attr,
            });
        }
        parser.skip_ws();
        parser.expect_char('=')?;
        parser.skip_ws();
        let value = parser.parse_quoted_value()?;
        if value.chars().count() > MAX_ATTR_VALUE_CHARS {
            return Err(ControlDecodeError::InvalidAttributeValue {
                element: element.to_string(),
                attribute: attr,
                reason: format!("value exceeds {MAX_ATTR_VALUE_CHARS} characters"),
            });
        }
        attrs.push((attr, value));
    }
    Ok(attrs)
}

struct AttrParser<'a> {
    element: &'a str,
    input: &'a str,
    pos: usize,
}

impl<'a> AttrParser<'a> {
    fn is_end(&self) -> bool {
        self.pos >= self.input.len()
    }

    fn peek(&self) -> Option<char> {
        self.input[self.pos..].chars().next()
    }

    fn next(&mut self) -> Option<char> {
        let ch = self.peek()?;
        self.pos += ch.len_utf8();
        Some(ch)
    }

    fn skip_ws(&mut self) {
        while let Some(ch) = self.peek() {
            if ch.is_ascii_whitespace() {
                self.next();
            } else {
                break;
            }
        }
    }

    fn expect_char(&mut self, expected: char) -> Result<(), ControlDecodeError> {
        match self.next() {
            Some(ch) if ch == expected => Ok(()),
            Some(ch) => Err(ControlDecodeError::Malformed(format!(
                "expected {expected:?} in <{}> attributes, found {ch:?}",
                self.element
            ))),
            None => Err(ControlDecodeError::Malformed(format!(
                "expected {expected:?} in <{}> attributes, found end of tag",
                self.element
            ))),
        }
    }

    fn parse_name(&mut self) -> Result<String, ControlDecodeError> {
        let start = self.pos;
        match self.peek() {
            Some(ch) if ch.is_ascii_lowercase() => {
                self.next();
            }
            Some(ch) => {
                return Err(ControlDecodeError::Malformed(format!(
                    "invalid attribute name start {ch:?} in <{}>",
                    self.element
                )));
            }
            None => {
                return Err(ControlDecodeError::Malformed(format!(
                    "missing attribute name in <{}>",
                    self.element
                )));
            }
        }
        while let Some(ch) = self.peek() {
            if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' || ch == '_' {
                self.next();
            } else {
                break;
            }
        }
        Ok(self.input[start..self.pos].to_string())
    }

    fn parse_quoted_value(&mut self) -> Result<String, ControlDecodeError> {
        let quote = match self.next() {
            Some(ch @ ('"' | '\'')) => ch,
            Some(ch) => {
                return Err(ControlDecodeError::Malformed(format!(
                    "attribute value must be quoted in <{}>, found {ch:?}",
                    self.element
                )));
            }
            None => {
                return Err(ControlDecodeError::UnterminatedQuote);
            }
        };
        let mut raw = String::new();
        loop {
            match self.next() {
                Some(ch) if ch == quote => break,
                Some('<') => {
                    return Err(ControlDecodeError::Malformed(format!(
                        "raw '<' is not allowed inside attribute values in <{}>",
                        self.element
                    )));
                }
                Some(ch) => raw.push(ch),
                None => return Err(ControlDecodeError::UnterminatedQuote),
            }
        }
        decode_entities(&raw)
    }
}

fn validate_catalog_id(
    element: &str,
    attribute: &str,
    value: &str,
) -> Result<(), ControlDecodeError> {
    let ok = !value.is_empty()
        && value.len() <= 64
        && value
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_' || c == '.')
        && value.chars().next().map(|c| c.is_ascii_alphanumeric()).unwrap_or(false);
    if ok {
        Ok(())
    } else {
        Err(ControlDecodeError::InvalidAttributeValue {
            element: element.to_string(),
            attribute: attribute.to_string(),
            reason: "must be 1-64 ASCII letters/digits/'-'/'_'/'.' starting alphanumeric"
                .to_string(),
        })
    }
}

fn build_signal(
    name: &str,
    attrs: Vec<(String, String)>,
) -> Result<ControlSignal, ControlDecodeError> {
    match name {
        "silent-response" | "close-audio" | "context-ack" => {
            if let Some((attr, _)) = attrs.first() {
                return Err(ControlDecodeError::UnknownAttribute {
                    element: name.to_string(),
                    attribute: attr.clone(),
                });
            }
            Ok(match name {
                "silent-response" => ControlSignal::SilentResponse,
                "close-audio" => ControlSignal::CloseAudio,
                _ => ControlSignal::ContextAck,
            })
        }
        "voice" => {
            if attrs.is_empty() {
                return Err(ControlDecodeError::Malformed(
                    "<voice> requires at least one of id, instructions, speed, seed".to_string(),
                ));
            }
            let mut directive = VoiceDirective {
                id: None,
                instructions: None,
                speed: None,
                seed: None,
            };
            for (attr, value) in attrs {
                match attr.as_str() {
                    "id" => {
                        if value.is_empty() || value.chars().any(char::is_control) {
                            return Err(ControlDecodeError::InvalidAttributeValue {
                                element: name.to_string(),
                                attribute: attr,
                                reason: "voice id must be non-empty without control characters"
                                    .to_string(),
                            });
                        }
                        directive.id = Some(value);
                    }
                    "instructions" => {
                        if value.is_empty() {
                            return Err(ControlDecodeError::InvalidAttributeValue {
                                element: name.to_string(),
                                attribute: attr,
                                reason: "instructions must not be empty".to_string(),
                            });
                        }
                        directive.instructions = Some(value);
                    }
                    "speed" => {
                        let parsed = value.parse::<f64>().map_err(|_| {
                            ControlDecodeError::InvalidAttributeValue {
                                element: name.to_string(),
                                attribute: attr.clone(),
                                reason: "speed must be a finite number".to_string(),
                            }
                        })?;
                        if !parsed.is_finite() || !(0.25..=4.0).contains(&parsed) {
                            return Err(ControlDecodeError::InvalidAttributeValue {
                                element: name.to_string(),
                                attribute: attr,
                                reason: "speed must be within 0.25..=4.0".to_string(),
                            });
                        }
                        directive.speed = Some(parsed);
                    }
                    "seed" => {
                        if value.is_empty() || !value.chars().all(|c| c.is_ascii_digit()) {
                            return Err(ControlDecodeError::InvalidAttributeValue {
                                element: name.to_string(),
                                attribute: attr,
                                reason: "seed must be an unsigned decimal integer".to_string(),
                            });
                        }
                        let parsed = value.parse::<u64>().map_err(|_| {
                            ControlDecodeError::InvalidAttributeValue {
                                element: name.to_string(),
                                attribute: attr.clone(),
                                reason: "seed does not fit unsigned 64-bit".to_string(),
                            }
                        })?;
                        directive.seed = Some(parsed);
                    }
                    other => {
                        return Err(ControlDecodeError::UnknownAttribute {
                            element: name.to_string(),
                            attribute: other.to_string(),
                        });
                    }
                }
            }
            Ok(ControlSignal::Voice(directive))
        }
        "earcon" => {
            let mut id: Option<String> = None;
            for (attr, value) in attrs {
                match attr.as_str() {
                    "id" => {
                        validate_catalog_id(name, &attr, &value)?;
                        id = Some(value);
                    }
                    other => {
                        return Err(ControlDecodeError::UnknownAttribute {
                            element: name.to_string(),
                            attribute: other.to_string(),
                        });
                    }
                }
            }
            let id = id.ok_or_else(|| ControlDecodeError::MissingAttribute {
                element: name.to_string(),
                attribute: "id".to_string(),
            })?;
            Ok(ControlSignal::Earcon { id })
        }
        "feedback" => {
            let mut id: Option<String> = None;
            let mut channels: Option<FeedbackChannelSelection> = None;
            for (attr, value) in attrs {
                match attr.as_str() {
                    "id" => {
                        validate_catalog_id(name, &attr, &value)?;
                        id = Some(value);
                    }
                    "channels" => {
                        let parsed = FeedbackChannelSelection::parse(&value).ok_or_else(|| {
                            ControlDecodeError::InvalidAttributeValue {
                                element: name.to_string(),
                                attribute: attr.clone(),
                                reason: "channels must be spoken, displayed, or both".to_string(),
                            }
                        })?;
                        channels = Some(parsed);
                    }
                    other => {
                        return Err(ControlDecodeError::UnknownAttribute {
                            element: name.to_string(),
                            attribute: other.to_string(),
                        });
                    }
                }
            }
            let id = id.ok_or_else(|| ControlDecodeError::MissingAttribute {
                element: name.to_string(),
                attribute: "id".to_string(),
            })?;
            Ok(ControlSignal::Feedback { id, channels })
        }
        other => Err(ControlDecodeError::UnknownControl {
            name: other.to_string(),
        }),
    }
}

fn entity_char_allowed(prefix: &str, ch: char) -> bool {
    if prefix.is_empty() {
        ch == '#' || ch.is_ascii_alphabetic()
    } else if prefix == "#" {
        ch == 'x' || ch == 'X' || ch.is_ascii_digit()
    } else if prefix.starts_with("#x") || prefix.starts_with("#X") {
        ch.is_ascii_hexdigit()
    } else if prefix.starts_with('#') {
        ch.is_ascii_digit()
    } else {
        ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'
    }
}

pub(crate) fn entity_prefix_allowed(prefix: &str, ch: char) -> bool {
    entity_char_allowed(prefix, ch)
}

pub(crate) fn resolve_entity(body: &str) -> Result<char, ControlDecodeError> {
    match body {
        "amp" => Ok('&'),
        "lt" => Ok('<'),
        "gt" => Ok('>'),
        "quot" => Ok('"'),
        "apos" => Ok('\''),
        _ if body.starts_with("#x") || body.starts_with("#X") => {
            let value = u32::from_str_radix(&body[2..], 16)
                .map_err(|_| ControlDecodeError::MalformedEntity(format!("invalid numeric entity &{body};")))?;
            char::from_u32(value).ok_or_else(|| {
                ControlDecodeError::MalformedEntity(format!("invalid scalar entity &{body};"))
            })
        }
        _ if body.starts_with('#') => {
            let value = body[1..].parse::<u32>()
                .map_err(|_| ControlDecodeError::MalformedEntity(format!("invalid numeric entity &{body};")))?;
            char::from_u32(value).ok_or_else(|| {
                ControlDecodeError::MalformedEntity(format!("invalid scalar entity &{body};"))
            })
        }
        _ => Err(ControlDecodeError::MalformedEntity(format!(
            "unknown entity &{body};"
        ))),
    }
}

/// Decode `&amp;`/`&lt;`/`&gt;`/`&quot;`/`&apos;` and numeric entities.
/// Unknown entity names ending in `;` fail closed; a bare `&` not forming an
/// entity is preserved literally.
pub fn decode_entities(input: &str) -> Result<String, ControlDecodeError> {
    use crate::control::schema::MAX_ENTITY_BODY;
    let mut out = String::new();
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '&' {
            out.push(ch);
            continue;
        }
        let mut candidate = String::new();
        let mut terminated = false;
        let mut resolved: Option<char> = None;
        let mut too_long = false;
        while let Some(&next) = chars.peek() {
            if next == ';' {
                chars.next();
                terminated = true;
                resolved = Some(resolve_entity(&candidate)?);
                break;
            }
            if !entity_prefix_allowed(&candidate, next) {
                break;
            }
            if candidate.len() >= MAX_ENTITY_BODY {
                too_long = true;
                break;
            }
            candidate.push(next);
            chars.next();
        }
        if too_long {
            return Err(ControlDecodeError::MalformedEntity(
                "entity body too long".to_string(),
            ));
        }
        if let Some(ch) = resolved {
            out.push(ch);
        } else if terminated {
            out.push('&');
            out.push_str(&candidate);
        } else {
            out.push('&');
            out.push_str(&candidate);
        }
    }
    Ok(out)
}
