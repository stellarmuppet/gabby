// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Gabby CLI/admin skeleton binary. Full CLI behavior lands in milestone M0+.

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.iter().any(|arg| arg == "--version" || arg == "-V") {
        println!("gabby {}", gabby::VERSION);
        return;
    }
    println!("gabby {} — see docs/design.md and the workspace goal prompt", gabby::VERSION);
}
