#!/bin/bash
# Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

main() {
    # Rust always marks no_mangle symbols as public. On macOS, rustc passes
    # those symbols to the linker in an exported symbols list. The crc-fast
    # crate has such symbols, so filter them from the list while preserving
    # the exports required by other Rust crates.
    # https://github.com/rust-lang/rust/issues/73958
    local previous_arg=""
    for arg in "$@"; do
        local exported_symbols_list=""
        if [[ "${previous_arg}" == -Wl,-exported_symbols_list && "${arg}" == -Wl,* ]]; then
            exported_symbols_list="${arg#-Wl,}"
        elif [[ "${arg}" == -Wl,-exported_symbols_list,* ]]; then
            exported_symbols_list="${arg#-Wl,-exported_symbols_list,}"
        fi

        if [[ -n "${exported_symbols_list}" ]]; then
            local scratch
            scratch=$(mktemp)
            grep -v 'crc_fast_' "${exported_symbols_list}" > "${scratch}" || true
            mv "${scratch}" "${exported_symbols_list}"
        fi

        previous_arg="${arg}"
    done

    cc "$@"
}

main "$@"
