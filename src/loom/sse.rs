// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Incremental Server-Sent Events parser (no regex; handles arbitrary byte
//! chunk boundaries, CRLF/LF, comments, multi-line data).

use crate::loom::LoomError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent {
    pub event: Option<String>,
    pub data: String,
}

pub struct SseParser {
    partial_line: Vec<u8>,
    event_name: Option<String>,
    data_lines: Vec<String>,
}

impl Default for SseParser {
    fn default() -> Self {
        Self::new()
    }
}

impl SseParser {
    pub fn new() -> Self {
        Self {
            partial_line: Vec::new(),
            event_name: None,
            data_lines: Vec::new(),
        }
    }

    fn process_line(&mut self, line_bytes: &[u8], events: &mut Vec<SseEvent>) -> Result<(), LoomError> {
        let mut line = line_bytes;
        if line.ends_with(b"\r") {
            line = &line[..line.len() - 1];
        }
        let line = std::str::from_utf8(line).map_err(|_| LoomError::Protocol {
            context: "sse".to_string(),
            message: "event stream line is not valid UTF-8".to_string(),
        })?;
        if line.is_empty() {
            if !self.data_lines.is_empty() || self.event_name.is_some() {
                let event = self.event_name.take();
                let data = self.data_lines.join("\n");
                self.data_lines.clear();
                if !data.is_empty() || event.is_some() {
                    events.push(SseEvent { event, data });
                }
            }
            return Ok(());
        }
        if line.starts_with(':') {
            // Comment/heartbeat line.
            return Ok(());
        }
        let (field, value) = match line.split_once(':') {
            Some((field, value)) => {
                let value = value.strip_prefix(' ').unwrap_or(value);
                (field, value)
            }
            None => (line, ""),
        };
        match field {
            "event" => {
                self.event_name = Some(value.to_string());
            }
            "data" => {
                self.data_lines.push(value.to_string());
            }
            "id" | "retry" => {}
            _ => {
                // Unknown SSE fields are ignored per spec.
            }
        }
        Ok(())
    }

    pub fn feed(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, LoomError> {
        let mut events = Vec::new();
        let mut start = 0usize;
        for (idx, byte) in chunk.iter().enumerate() {
            if *byte == b'\n' {
                self.partial_line.extend_from_slice(&chunk[start..idx]);
                let line = std::mem::take(&mut self.partial_line);
                self.process_line(&line, &mut events)?;
                start = idx + 1;
            }
        }
        if start < chunk.len() {
            self.partial_line.extend_from_slice(&chunk[start..]);
        }
        Ok(events)
    }

    pub fn finish(&mut self) -> Result<Vec<SseEvent>, LoomError> {
        let mut events = Vec::new();
        if !self.partial_line.is_empty() {
            let line = std::mem::take(&mut self.partial_line);
            self.process_line(&line, &mut events)?;
        }
        if !self.data_lines.is_empty() || self.event_name.is_some() {
            let event = self.event_name.take();
            let data = self.data_lines.join("\n");
            self.data_lines.clear();
            if !data.is_empty() || event.is_some() {
                events.push(SseEvent { event, data });
            }
        }
        Ok(events)
    }
}
