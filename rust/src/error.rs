// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

#[derive(Clone, Copy, Debug)]
pub(crate) struct ErrorHelper {}

impl driverbase::error::ErrorHelper for ErrorHelper {
    const NAME: &'static str = "athena";
}
