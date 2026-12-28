// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Configuration, home layout, logical model aliases, and logging.
//!
//! Implementation: milestone M0 (`sw` Gabby M0 task). The constants below are
//! the non-blocking defaults recorded in design §12.

pub const DEFAULT_HOME_DIR_NAME: &str = ".gabby";
pub const DEFAULT_HTTP_LISTEN: &str = "127.0.0.1:8090";
pub const DEFAULT_SYSTEMD_UNIT: &str = "gabbyd.service";
