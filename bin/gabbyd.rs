// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby daemon skeleton binary. Full daemon/config/logging behavior lands in
//! milestone M0+.

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|arg| arg == "--version" || arg == "-V") {
        println!("gabbyd {}", gabby::VERSION);
        return;
    }
    eprintln!(
        "gabbyd {} skeleton: not implemented yet (see docs/design.md)",
        gabby::VERSION
    );
}
