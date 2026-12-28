// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

#[test]
fn skeleton_defaults_match_design() {
    assert_eq!(gabby::VERSION, "0.1.0");
    assert_eq!(gabby::config::DEFAULT_HOME_DIR_NAME, ".gabby");
    assert_eq!(gabby::config::DEFAULT_HTTP_LISTEN, "127.0.0.1:8090");
    assert_eq!(gabby::config::DEFAULT_SYSTEMD_UNIT, "gabbyd.service");
}
