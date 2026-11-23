// Copyright (c) 2026 ADBC Drivers Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Read the arrow-array version from Cargo.lock so we can report it at runtime.
    let lock_path = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.lock");
    let lock_contents = std::fs::read_to_string(lock_path)
        .map_err(|e| format!("could not read {lock_path}: {e}"))?;
    let mut found_arrow_array = false;
    for line in lock_contents.lines() {
        if line.contains("name = \"arrow-array\"") {
            found_arrow_array = true;
        } else if found_arrow_array && line.starts_with("version = \"") {
            let version = line
                .trim_start_matches("version = \"")
                .trim_end_matches('"');
            println!("cargo:rustc-env=DEP_ARROW_VERSION={version}");
            return Ok(());
        }
    }
    println!("cargo:rustc-env=DEP_ARROW_VERSION=unknown");
    Ok(())
}
