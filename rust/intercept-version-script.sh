#!/bin/bash
# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

main() {
    local args=("$@")

    # Rust always marks no_mangle symbols as public. Dependency crates appear
    # to have such symbols, which get exported and trip our post-build
    # checks. We don't want that, so find and filter the version script by
    # hand.  https://github.com/rust-lang/rust/issues/73958
    # https://github.com/dtolnay/cxx/pull/1520
    for i in ${!args[@]}; do
        if [[ "${args[$i]}" == -Wl,--version-script=* ]]; then
            local -r version_script="${args[$i]#*=}"
            local -r scratch=$(mktemp)
            # We can't just replace the script as it breaks the build (I guess
            # Rust has some internal things that need to be here)
            cat "${version_script}" | grep -v 'crc_' > "${scratch}"
            mv "${scratch}" "${version_script}"
        fi
    done

    cc "$@"
}

main "$@"
