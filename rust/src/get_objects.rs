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

use crate::error::ErrorHelper;
use aws_sdk_athena::Client;
use driverbase::error::ErrorHelper as _;
use driverbase::get_objects::{ColumnInfo, GetObjectsImpl, TableAndColumnInfo, TableInfo};
use regex::Regex;
use tokio::runtime::Handle;

pub(crate) struct AthenaGetObjects {
    client: Client,
    rt_handle: Handle,
}

impl AthenaGetObjects {
    pub(crate) fn new(client: Client, rt_handle: Handle) -> Self {
        Self { client, rt_handle }
    }
}

/// Compile a SQL LIKE pattern into a [`Regex`].
///
/// `%` matches any sequence of characters, `_` matches any single character.
/// A backslash escapes the next character (e.g. `\%` matches a literal `%`).
/// All other regex metacharacters are escaped.
fn like_to_regex(pattern: &str) -> Result<Regex, driverbase::error::Error<ErrorHelper>> {
    let mut re = String::with_capacity(pattern.len() + 2);
    re.push('^');
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let Some(escaped) = chars.next() {
                    re.push_str(&regex::escape(&escaped.to_string()));
                }
            }
            '%' => re.push_str(".*"),
            '_' => re.push('.'),
            other => re.push_str(&regex::escape(&other.to_string())),
        }
    }
    re.push('$');
    Regex::new(&re).map_err(|e| {
        ErrorHelper::invalid_argument()
            .context("convert LIKE pattern to regexp")
            .message(format!("{e}"))
    })
}

impl AthenaGetObjects {
    fn collect_catalogs(
        &self,
        filter: Option<&Regex>,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        self.rt_handle.block_on(async {
            let items: Vec<_> = self
                .client
                .list_data_catalogs()
                .into_paginator()
                .items()
                .send()
                .collect::<Result<Vec<_>, _>>()
                .await
                .map_err(|e| ErrorHelper::from_aws(e).context("list data catalogs"))?;

            Ok(items
                .into_iter()
                .filter_map(|summary| {
                    let name = summary.catalog_name()?.to_string();
                    if filter.as_ref().is_none_or(|re| re.is_match(&name)) {
                        Some(name)
                    } else {
                        None
                    }
                })
                .collect())
        })
    }

    fn collect_databases(
        &self,
        catalog: &str,
        filter: Option<&Regex>,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        self.rt_handle.block_on(async {
            let items: Vec<_> = self
                .client
                .list_databases()
                .catalog_name(catalog)
                .into_paginator()
                .items()
                .send()
                .collect::<Result<Vec<_>, _>>()
                .await
                .map_err(|e| ErrorHelper::from_aws(e).context("list databases"))?;

            Ok(items
                .into_iter()
                .filter_map(|db| {
                    let name = db.name.clone();
                    if filter.as_ref().is_none_or(|re| re.is_match(&name)) {
                        Some(name)
                    } else {
                        None
                    }
                })
                .collect())
        })
    }

    fn collect_tables(
        &self,
        catalog: &str,
        db_schema: &str,
        table_filter: Option<&Regex>,
        table_type_filter: Option<&[String]>,
    ) -> Result<Vec<aws_sdk_athena::types::TableMetadata>, driverbase::error::Error<ErrorHelper>>
    {
        self.rt_handle.block_on(async {
            let items: Vec<_> = self
                .client
                .list_table_metadata()
                .catalog_name(catalog)
                .database_name(db_schema)
                .into_paginator()
                .items()
                .send()
                .collect::<Result<Vec<_>, _>>()
                .await
                .map_err(|e| ErrorHelper::from_aws(e).context("list table metadata"))?;

            Ok(items
                .into_iter()
                .filter(|table| {
                    if let Some(re) = table_filter
                        && !re.is_match(table.name())
                    {
                        return false;
                    }
                    if let Some(types) = table_type_filter {
                        if let Some(tt) = table.table_type() {
                            if !types.iter().any(|t| t == tt) {
                                return false;
                            }
                        } else {
                            return false;
                        }
                    }
                    true
                })
                .collect())
        })
    }
}

impl GetObjectsImpl<ErrorHelper> for AthenaGetObjects {
    fn get_catalogs(
        &self,
        filter: Option<&str>,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        let re = filter.map(like_to_regex).transpose()?;
        self.collect_catalogs(re.as_ref())
    }

    fn get_db_schemas(
        &self,
        catalog: &str,
        filter: Option<&str>,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        let re = filter.map(like_to_regex).transpose()?;
        self.collect_databases(catalog, re.as_ref())
    }

    fn get_tables(
        &self,
        catalog: &str,
        db_schema: &str,
        table_filter: Option<&str>,
        table_type_filter: Option<&[String]>,
    ) -> Result<Vec<TableInfo>, driverbase::error::Error<ErrorHelper>> {
        let re = table_filter.map(like_to_regex).transpose()?;
        let tables = self.collect_tables(catalog, db_schema, re.as_ref(), table_type_filter)?;
        Ok(tables
            .into_iter()
            .map(|t| TableInfo {
                table_name: t.name().to_string(),
                table_type: t.table_type().unwrap_or("TABLE").to_string(),
            })
            .collect())
    }

    fn get_columns(
        &self,
        catalog: &str,
        db_schema: &str,
        table_filter: Option<&str>,
        table_type_filter: Option<&[String]>,
        column_filter: Option<&str>,
    ) -> Result<Vec<TableAndColumnInfo>, driverbase::error::Error<ErrorHelper>> {
        let table_re = table_filter.map(like_to_regex).transpose()?;
        let column_re = column_filter.map(like_to_regex).transpose()?;
        let tables =
            self.collect_tables(catalog, db_schema, table_re.as_ref(), table_type_filter)?;
        Ok(tables
            .into_iter()
            .map(|t| {
                let columns: Vec<ColumnInfo> = t
                    .columns()
                    .iter()
                    .filter(|c| column_re.as_ref().is_none_or(|re| re.is_match(c.name())))
                    .map(|c| ColumnInfo {
                        column_name: c.name().to_string(),
                    })
                    .collect();
                TableAndColumnInfo {
                    table: TableInfo {
                        table_name: t.name().to_string(),
                        table_type: t.table_type().unwrap_or("TABLE").to_string(),
                    },
                    columns,
                }
            })
            .collect())
    }
}
