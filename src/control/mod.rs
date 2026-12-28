// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Line-discipline schema and the inner-most model control-channel codec.
//!
//! Implementation: milestone M0/M2. The codec is a schema-driven streaming
//! state machine, not a regex; it splits typed control signals from opaque
//! free-text segments before any higher layer sees model content.
