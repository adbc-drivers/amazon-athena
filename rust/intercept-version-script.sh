#!/bin/bash
# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

main() {
    local args=("$@")

    # Rust always marks no_mangle symbols as public. Dependency crates appear
    # to have such symbols, which get exported and trip our post-build
    # checks. We don't want that, so find and filter the version script by
    # hand.  https://github.com/rust-lang/rust/issues/73958
    # https://github.com/dtolnay/cxx/pull/1520

    # It seems we don't want to apply this to non-ADBC linking
    local is_adbc=0
    for i in ${!args[@]}; do
        if [[ "${args[$i]}" == *adbc_driver_athena* ]]; then
            is_adbc=1
            break
        fi
    done

    if [[ $is_adbc -eq 0 ]]; then
        cc "$@"
        return
    fi

    for i in ${!args[@]}; do
        if [[ "${args[$i]}" == -Wl,--version-script=* ]]; then
            local -r version_script="${args[$i]#*=}"
            local -r scratch=$(mktemp)
            # We can't just replace the script as it breaks the build (I guess
            # Rust has some internal things that need to be here)
            cat "${version_script}" | grep -v 'crc_fast_' > "${scratch}"
            mv "${scratch}" "${version_script}"
        fi
    done

    cc "$@"
}

main "$@"
