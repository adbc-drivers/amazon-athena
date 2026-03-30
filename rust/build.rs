// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

fn main() {
    // Read the arrow-array version from Cargo.lock so we can report it at runtime.
    let lock_contents = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.lock"))
        .expect("failed to read Cargo.lock");
    let mut found_arrow_array = false;
    for line in lock_contents.lines() {
        if line.contains("name = \"arrow-array\"") {
            found_arrow_array = true;
        } else if found_arrow_array && line.starts_with("version = \"") {
            let version = line
                .trim_start_matches("version = \"")
                .trim_end_matches('"');
            println!("cargo:rustc-env=DEP_ARROW_VERSION={version}");
            return;
        }
    }
    println!("cargo:rustc-env=DEP_ARROW_VERSION=unknown");
}
