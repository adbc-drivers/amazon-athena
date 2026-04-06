// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::database::AthenaDatabase;
use adbc_core::Driver;
use adbc_core::error::Result;
use adbc_core::options::{OptionDatabase, OptionValue};

#[derive(Default)]
pub struct AthenaDriver {}

impl Driver for AthenaDriver {
    type DatabaseType = AthenaDatabase;

    fn new_database(&mut self) -> Result<Self::DatabaseType> {
        self.new_database_with_opts(vec![])
    }

    fn new_database_with_opts(
        &mut self,
        opts: impl IntoIterator<Item = (OptionDatabase, OptionValue)>,
    ) -> Result<Self::DatabaseType> {
        crate::init_tracing();
        let mut db = AthenaDatabase::default();
        for (key, value) in opts {
            use adbc_core::Optionable;
            db.set_option(key, value)?;
        }
        Ok(db)
    }
}
