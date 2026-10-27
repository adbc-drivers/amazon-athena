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
        use adbc_core::Optionable;
        // Apply the URI option first so that subsequent options can override
        // individual fields it sets (e.g. athena.work group after a URI).
        let (uri_opts, other_opts): (Vec<_>, Vec<_>) = opts
            .into_iter()
            .partition(|(k, _)| matches!(k, OptionDatabase::Uri));
        for (key, value) in uri_opts {
            db.set_option(key, value)?;
        }
        for (key, value) in other_opts {
            db.set_option(key, value)?;
        }
        Ok(db)
    }
}
