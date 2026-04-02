// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::database::AdbcDatabase;
use adbc_core::Driver;
use adbc_core::error::Result;
use adbc_core::options::{OptionDatabase, OptionValue};

#[derive(Default)]
pub struct AdbcDriver {}

impl Driver for AdbcDriver {
    type DatabaseType = AdbcDatabase;

    fn new_database(&mut self) -> Result<Self::DatabaseType> {
        self.new_database_with_opts(vec![])
    }

    fn new_database_with_opts(
        &mut self,
        opts: impl IntoIterator<Item = (OptionDatabase, OptionValue)>,
    ) -> Result<Self::DatabaseType> {
        let mut db = AdbcDatabase {
            output_location: None,
            aws_region: None,
            aws_profile: None,
            aws_access_key_id: None,
            aws_secret_access_key: None,
            aws_session_token: None,
        };
        for (key, value) in opts {
            use adbc_core::Optionable;
            db.set_option(key, value)?;
        }
        Ok(db)
    }
}
