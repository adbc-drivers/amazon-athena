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
use aws_sdk_athena::error::ProvideErrorMetadata;
use aws_sdk_athena::operation::get_table_metadata::GetTableMetadataError;
use aws_sdk_athena::operation::list_databases::ListDatabasesError;
use aws_sdk_athena::operation::list_table_metadata::ListTableMetadataError;
use aws_sdk_athena::types::TableMetadata;
use driverbase::error::ErrorHelper as _;
use driverbase::get_objects::{ColumnInfo, GetObjectsImpl, TableAndColumnInfo, TableInfo};
use regex::Regex;
use tokio::runtime::Handle;

pub(crate) const TABLE_TYPE: &str = "TABLE";
pub(crate) const VIEW_TYPE: &str = "VIEW";
const GLUE_VIEW_TYPE: &str = "VIRTUAL_VIEW";
/// Maximum length of the `ListTableMetadata` `Expression` parameter.
const MAX_EXPRESSION_LENGTH: usize = 256;

pub(crate) struct AthenaGetObjects {
    client: Client,
    rt_handle: Handle,
    work_group: String,
}

impl AthenaGetObjects {
    pub(crate) fn new(client: Client, rt_handle: Handle, work_group: String) -> Self {
        Self {
            client,
            rt_handle,
            work_group,
        }
    }
}

/// Convert a SQL LIKE pattern into an unanchored regular expression, with `%`
/// translated to `any_sequence`.
///
/// `%` matches any sequence of characters, `_` matches any single character.
/// A backslash escapes the next character (e.g. `\%` matches a literal `%`).
/// All other regex metacharacters are escaped.
fn like_to_pattern(pattern: &str, any_sequence: &str) -> String {
    let mut re = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                if let Some(escaped) = chars.next() {
                    re.push_str(&regex::escape(&escaped.to_string()));
                }
            }
            '%' => re.push_str(any_sequence),
            '_' => re.push('.'),
            other => re.push_str(&regex::escape(&other.to_string())),
        }
    }
    re
}

/// Compile a SQL LIKE pattern into a [`Regex`] matching whole strings.
fn like_to_regex(pattern: &str) -> Result<Regex, driverbase::error::Error<ErrorHelper>> {
    Regex::new(&format!("^{}$", like_to_pattern(pattern, ".*"))).map_err(|e| {
        ErrorHelper::invalid_argument()
            .context("convert LIKE pattern to regexp")
            .message(format!("{e}"))
    })
}

/// Convert a SQL LIKE pattern into a `ListTableMetadata` expression.
///
/// Athena passes the expression to the catalog: Glue seems to expand `*` to `.*` and
/// treat the rest as a regular expression, while federated catalogs treat it
/// as a plain regular expression. `%` is sent as `.{0,}`, which means the same
/// to both. Patterns containing a literal `*` are not sent, since they cannot
/// be expressed for both, and neither are expressions longer than Athena
/// accepts.
fn like_to_expression(pattern: &str) -> Option<String> {
    if pattern.contains('*') {
        return None;
    }
    let expression = like_to_pattern(pattern, ".{0,}");
    let length = expression.chars().count();
    if length > MAX_EXPRESSION_LENGTH {
        tracing::warn!(
            pattern,
            length,
            "table name filter is too long to send as an expression, filtering tables client-side only"
        );
        return None;
    }
    Some(expression)
}

/// Whether a SQL LIKE pattern contains an unescaped `%` or `_`.
fn contains_wildcards(pattern: &str) -> bool {
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                chars.next();
            }
            '%' | '_' => return true,
            _ => {}
        }
    }
    false
}

/// Remove the escaping backslashes from a SQL LIKE pattern without wildcards.
fn unescape_like(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        match c {
            '\\' => out.extend(chars.next()),
            other => out.push(other),
        }
    }
    out
}

fn is_view(table: &TableMetadata) -> bool {
    table
        .table_type()
        .is_some_and(|t| t.eq_ignore_ascii_case(GLUE_VIEW_TYPE))
}

fn table_type(table: &TableMetadata) -> &'static str {
    if is_view(table) {
        VIEW_TYPE
    } else {
        TABLE_TYPE
    }
}

fn is_table_not_found(err: &impl ProvideErrorMetadata) -> bool {
    err.message()
        .is_some_and(|m| m.contains("Entity Not Found") || m.contains("No such table"))
}

struct TableTypeFilter {
    tables: bool,
    views: bool,
}

impl TableTypeFilter {
    fn parse(types: Option<&[String]>) -> Result<Self, driverbase::error::Error<ErrorHelper>> {
        let Some(types) = types else {
            return Ok(Self {
                tables: true,
                views: true,
            });
        };
        let mut filter = Self {
            tables: false,
            views: false,
        };
        for t in types {
            match t.as_str() {
                TABLE_TYPE => filter.tables = true,
                VIEW_TYPE => filter.views = true,
                other => {
                    return Err(ErrorHelper::invalid_argument()
                        .context("list tables")
                        .message(format!(
                            "unrecognized table type {other:?} (expected {TABLE_TYPE:?} or {VIEW_TYPE:?})"
                        )));
                }
            }
        }
        Ok(filter)
    }

    fn is_empty(&self) -> bool {
        !self.tables && !self.views
    }

    fn accepts(&self, table: &TableMetadata) -> bool {
        if is_view(table) {
            self.views
        } else {
            self.tables
        }
    }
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
            let items = self
                .client
                .list_databases()
                .catalog_name(catalog)
                .into_paginator()
                .items()
                .send()
                .collect::<Result<Vec<_>, _>>()
                .await
                .or_else(|e| match e.as_service_error() {
                    Some(ListDatabasesError::MetadataException(err)) => {
                        tracing::warn!(
                            catalog,
                            "could not list databases, skipping catalog: {err}"
                        );
                        Ok(vec![])
                    }
                    _ => Err(ErrorHelper::from_aws(e).context("list databases")),
                })?;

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
        table_filter: Option<&str>,
        table_types: &TableTypeFilter,
    ) -> Result<Vec<TableMetadata>, driverbase::error::Error<ErrorHelper>> {
        if table_types.is_empty() || table_filter == Some("") {
            return Ok(vec![]);
        }
        let tables = match table_filter {
            Some(pattern) if !contains_wildcards(pattern) => {
                self.get_table(catalog, db_schema, &unescape_like(pattern))?
            }
            _ => self.list_tables(catalog, db_schema, table_filter)?,
        };
        Ok(tables
            .into_iter()
            .filter(|table| table_types.accepts(table))
            .collect())
    }

    fn get_table(
        &self,
        catalog: &str,
        db_schema: &str,
        table_name: &str,
    ) -> Result<Vec<TableMetadata>, driverbase::error::Error<ErrorHelper>> {
        self.rt_handle.block_on(async {
            let result = self
                .client
                .get_table_metadata()
                .catalog_name(catalog)
                .database_name(db_schema)
                .table_name(table_name)
                .work_group(&self.work_group)
                .send()
                .await;
            match result {
                Ok(output) => Ok(output.table_metadata.into_iter().collect()),
                Err(e) => match e.as_service_error() {
                    Some(err) if is_table_not_found(err) => Ok(vec![]),
                    Some(GetTableMetadataError::MetadataException(err)) => {
                        tracing::warn!(
                            catalog,
                            db_schema,
                            "could not get table metadata, skipping database: {err}"
                        );
                        Ok(vec![])
                    }
                    _ => Err(ErrorHelper::from_aws(e).context("get table metadata")),
                },
            }
        })
    }

    fn list_tables(
        &self,
        catalog: &str,
        db_schema: &str,
        table_filter: Option<&str>,
    ) -> Result<Vec<TableMetadata>, driverbase::error::Error<ErrorHelper>> {
        let re = table_filter.map(like_to_regex).transpose()?;
        self.rt_handle.block_on(async {
            let result = self
                .client
                .list_table_metadata()
                .catalog_name(catalog)
                .database_name(db_schema)
                .work_group(&self.work_group)
                .set_expression(table_filter.and_then(like_to_expression))
                .into_paginator()
                .items()
                .send()
                .collect::<Result<Vec<_>, _>>()
                .await;
            let items = match result {
                Ok(items) => items,
                Err(e) => match e.as_service_error() {
                    Some(ListTableMetadataError::MetadataException(err)) => {
                        tracing::warn!(
                            catalog,
                            db_schema,
                            "could not list tables, skipping database: {err}"
                        );
                        return Ok(vec![]);
                    }
                    _ => return Err(ErrorHelper::from_aws(e).context("list table metadata")),
                },
            };

            Ok(items
                .into_iter()
                .filter(|table| re.as_ref().is_none_or(|re| re.is_match(table.name())))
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
        let table_types = TableTypeFilter::parse(table_type_filter)?;
        let tables = self.collect_tables(catalog, db_schema, table_filter, &table_types)?;
        Ok(tables
            .into_iter()
            .map(|t| TableInfo {
                table_type: table_type(&t).to_string(),
                table_name: t.name,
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
        let table_types = TableTypeFilter::parse(table_type_filter)?;
        let column_re = column_filter.map(like_to_regex).transpose()?;
        let tables = self.collect_tables(catalog, db_schema, table_filter, &table_types)?;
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
                        table_type: table_type(&t).to_string(),
                    },
                    columns,
                }
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::{Error, Status};
    use aws_sdk_athena::operation::get_table_metadata::GetTableMetadataOutput;
    use aws_sdk_athena::operation::list_data_catalogs::{
        ListDataCatalogsError, ListDataCatalogsOutput,
    };
    use aws_sdk_athena::operation::list_databases::ListDatabasesOutput;
    use aws_sdk_athena::operation::list_table_metadata::ListTableMetadataOutput;
    use aws_sdk_athena::types::error::{InvalidRequestException, MetadataException};
    use aws_sdk_athena::types::{Column, DataCatalogSummary, Database};
    use aws_smithy_mocks::{Rule, RuleMode, mock, mock_client};
    use aws_smithy_types::error::ErrorMetadata;
    use googletest::prelude::*;
    use rstest::rstest;
    use tokio::runtime::Runtime;

    fn offline_get_objects(rules: &[&Rule]) -> (Runtime, AthenaGetObjects) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let client = mock_client!(aws_sdk_athena, RuleMode::Sequential, rules);
        let get_objects =
            AthenaGetObjects::new(client, rt.handle().clone(), "my_work_group".to_string());
        (rt, get_objects)
    }

    fn catalogs_page(names: &[&str], next_token: Option<&str>) -> ListDataCatalogsOutput {
        let summaries = names
            .iter()
            .map(|name| DataCatalogSummary::builder().catalog_name(*name).build())
            .collect();
        ListDataCatalogsOutput::builder()
            .set_data_catalogs_summary(Some(summaries))
            .set_next_token(next_token.map(str::to_string))
            .build()
    }

    fn databases_page(names: &[&str], next_token: Option<&str>) -> ListDatabasesOutput {
        let databases = names
            .iter()
            .map(|name| Database::builder().name(*name).build().unwrap())
            .collect();
        ListDatabasesOutput::builder()
            .set_database_list(Some(databases))
            .set_next_token(next_token.map(str::to_string))
            .build()
    }

    fn table(name: &str, table_type: Option<&str>, columns: &[&str]) -> TableMetadata {
        let columns = columns
            .iter()
            .map(|column| Column::builder().name(*column).build().unwrap())
            .collect();
        TableMetadata::builder()
            .name(name)
            .set_table_type(table_type.map(str::to_string))
            .set_columns(Some(columns))
            .build()
            .unwrap()
    }

    fn tables_page(
        tables: Vec<TableMetadata>,
        next_token: Option<&str>,
    ) -> ListTableMetadataOutput {
        ListTableMetadataOutput::builder()
            .set_table_metadata_list(Some(tables))
            .set_next_token(next_token.map(str::to_string))
            .build()
    }

    fn list_catalogs(names: &'static [&'static str]) -> Rule {
        mock!(Client::list_data_catalogs).then_output(move || catalogs_page(names, None))
    }

    fn list_databases(names: &'static [&'static str]) -> Rule {
        mock!(Client::list_databases).then_output(move || databases_page(names, None))
    }

    fn list_tables(tables: Vec<TableMetadata>) -> Rule {
        mock!(Client::list_table_metadata).then_output(move || tables_page(tables.clone(), None))
    }

    fn get_table(table: TableMetadata) -> Rule {
        mock!(Client::get_table_metadata).then_output(move || {
            GetTableMetadataOutput::builder()
                .table_metadata(table.clone())
                .build()
        })
    }

    fn error_meta(code: &str, message: &str) -> ErrorMetadata {
        ErrorMetadata::builder().code(code).message(message).build()
    }

    fn metadata_exception() -> MetadataException {
        MetadataException::builder()
            .message("database not accessible")
            .meta(error_meta("MetadataException", "database not accessible"))
            .build()
    }

    /// Check that exactly one WARN line was logged containing all `parts`.
    fn one_warning_containing(lines: &[&str], parts: &[&str]) -> Result<(), String> {
        let count = lines
            .iter()
            .filter(|line| line.contains(" WARN ") && parts.iter().all(|p| line.contains(p)))
            .count();
        match count {
            1 => Ok(()),
            n => Err(format!(
                "expected one warning containing {parts:?}, found {n}"
            )),
        }
    }

    fn no_warnings(lines: &[&str]) -> Result<(), String> {
        match lines.iter().find(|line| line.contains(" WARN ")) {
            None => Ok(()),
            Some(line) => Err(format!("expected no warnings, found {line:?}")),
        }
    }

    fn invalid_request(message: &str) -> InvalidRequestException {
        InvalidRequestException::builder()
            .meta(error_meta("InvalidRequestException", message))
            .build()
    }

    mod get_catalogs {
        use super::*;

        #[test]
        fn test_returns_all_catalogs_without_a_filter() {
            let rule = list_catalogs(&["AwsDataCatalog", "other"]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let catalogs = get_objects.get_catalogs(None);

            assert_that!(
                catalogs,
                ok(elements_are![eq("AwsDataCatalog"), eq("other")])
            );
        }

        #[test]
        fn test_returns_catalogs_from_every_page() {
            let rule = mock!(Client::list_data_catalogs)
                .sequence()
                .output(|| catalogs_page(&["first"], Some("page-2")))
                .output(|| catalogs_page(&["second"], None))
                .build();
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let catalogs = get_objects.get_catalogs(None);

            assert_that!(catalogs, ok(elements_are![eq("first"), eq("second")]));
        }

        #[test]
        fn test_returns_the_status_of_a_failed_request() {
            let rule = mock!(Client::list_data_catalogs).then_error(|| {
                ListDataCatalogsError::InvalidRequestException(invalid_request("bad request"))
            });
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let result = get_objects.get_catalogs(None);

            assert_that!(
                result.map_err(|e| e.to_adbc()),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, contains_substring("list data catalogs")),
                ])
            );
        }

        mod when_a_filter_is_given {
            use super::*;

            const CATALOGS: &[&str] =
                &["AwsDataCatalog", "my_catalog", "myXcatalog", "100%", "a.b"];

            #[rstest]
            #[case("%", CATALOGS)]
            #[case("Aws%", &["AwsDataCatalog"])]
            #[case("%AwsDataCatalog%", &["AwsDataCatalog"])]
            #[case("%Data%", &["AwsDataCatalog"])]
            #[case("my_catalog", &["my_catalog", "myXcatalog"])]
            #[case("my\\_catalog", &["my_catalog"])]
            #[case("100\\%", &["100%"])]
            #[case("a.b", &["a.b"])]
            #[case("a_b", &["a.b"])]
            #[case("catalog", &[])]
            #[case("", &[])]
            fn test_returns_catalogs_matching_the_like_pattern(
                #[case] pattern: &str,
                #[case] expected: &[&str],
            ) {
                let rule = list_catalogs(CATALOGS);
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let catalogs = get_objects.get_catalogs(Some(pattern));

                assert_that!(catalogs, ok(eq(expected)));
            }
        }
    }

    mod get_db_schemas {
        use super::*;
        use tracing_test::traced_test;

        #[test]
        fn test_lists_databases_of_the_given_catalog() {
            let rule = mock!(Client::list_databases)
                .match_requests(|request| request.catalog_name() == Some("my_catalog"))
                .then_output(|| databases_page(&["db"], None));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            get_objects.get_db_schemas("my_catalog", None).unwrap();

            assert_that!(rule.num_calls(), eq(1));
        }

        #[test]
        fn test_returns_databases_from_every_page() {
            let rule = mock!(Client::list_databases)
                .sequence()
                .output(|| databases_page(&["first"], Some("page-2")))
                .output(|| databases_page(&["second"], None))
                .build();
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let databases = get_objects.get_db_schemas("AwsDataCatalog", None);

            assert_that!(databases, ok(elements_are![eq("first"), eq("second")]));
        }

        #[test]
        fn test_returns_databases_matching_the_filter() {
            let rule = list_databases(&["sales", "sales_archive", "default"]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let databases = get_objects.get_db_schemas("AwsDataCatalog", Some("sales%"));

            assert_that!(
                databases,
                ok(elements_are![eq("sales"), eq("sales_archive")])
            );
        }

        #[test]
        fn test_skips_catalogs_whose_databases_cannot_be_listed() {
            let rule = mock!(Client::list_databases)
                .then_error(|| ListDatabasesError::MetadataException(metadata_exception()));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let databases = get_objects.get_db_schemas("my_catalog", None);

            assert_that!(databases, ok(is_empty()));
        }

        #[test]
        #[traced_test]
        fn test_logs_a_warning_when_databases_cannot_be_listed() {
            let rule = mock!(Client::list_databases)
                .then_error(|| ListDatabasesError::MetadataException(metadata_exception()));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            get_objects.get_db_schemas("my_catalog", None).unwrap();

            logs_assert(|lines| {
                one_warning_containing(
                    lines,
                    &[
                        "could not list databases, skipping catalog",
                        "database not accessible",
                        r#"catalog="my_catalog""#,
                    ],
                )
            });
        }

        #[test]
        fn test_returns_the_status_of_a_failed_request() {
            let rule = mock!(Client::list_databases).then_error(|| {
                ListDatabasesError::InvalidRequestException(invalid_request("bad request"))
            });
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let result = get_objects.get_db_schemas("my_catalog", None);

            assert_that!(
                result.map_err(|e| e.to_adbc()),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, contains_substring("list databases")),
                ])
            );
        }
    }

    mod get_tables {
        use super::*;
        use aws_sdk_athena::operation::get_table_metadata::GetTableMetadataError;
        use aws_sdk_athena::operation::list_table_metadata::ListTableMetadataError;
        use tracing_test::traced_test;

        #[test]
        fn test_lists_tables_of_the_given_catalog_and_schema() {
            let rule = mock!(Client::list_table_metadata)
                .match_requests(|request| {
                    request.catalog_name() == Some("my_catalog")
                        && request.database_name() == Some("my_db")
                })
                .then_output(|| tables_page(vec![], None));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            get_objects
                .get_tables("my_catalog", "my_db", None, None)
                .unwrap();

            assert_that!(rule.num_calls(), eq(1));
        }

        #[test]
        fn test_lists_tables_in_the_work_group() {
            let rule = mock!(Client::list_table_metadata)
                .match_requests(|request| request.work_group() == Some("my_work_group"))
                .then_output(|| tables_page(vec![], None));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            get_objects
                .get_tables("AwsDataCatalog", "default", None, None)
                .unwrap();

            assert_that!(rule.num_calls(), eq(1));
        }

        #[test]
        fn test_lists_tables_without_an_expression_when_there_is_no_name_filter() {
            let rule = mock!(Client::list_table_metadata)
                .match_requests(|request| request.expression().is_none())
                .then_output(|| tables_page(vec![], None));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            get_objects
                .get_tables("AwsDataCatalog", "default", None, None)
                .unwrap();

            assert_that!(rule.num_calls(), eq(1));
        }

        #[test]
        fn test_returns_tables_from_every_page() {
            let rule = mock!(Client::list_table_metadata)
                .sequence()
                .output(|| tables_page(vec![table("first", None, &[])], Some("page-2")))
                .output(|| tables_page(vec![table("second", None, &[])], None))
                .build();
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let tables = get_objects.get_tables("AwsDataCatalog", "default", None, None);

            assert_that!(
                tables,
                ok(elements_are![
                    field!(TableInfo.table_name, eq("first")),
                    field!(TableInfo.table_name, eq("second"))
                ])
            );
        }

        #[test]
        fn test_reports_virtual_views_as_view() {
            let rule = list_tables(vec![table("v", Some("VIRTUAL_VIEW"), &[])]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let tables = get_objects.get_tables("AwsDataCatalog", "default", None, None);

            assert_that!(tables, ok(each(field!(TableInfo.table_type, eq("VIEW")))));
        }

        #[rstest]
        #[case(Some("EXTERNAL_TABLE"))]
        #[case(Some("MANAGED_TABLE"))]
        #[case(None)]
        fn test_reports_other_tables_as_table(#[case] glue_type: Option<&str>) {
            let rule = list_tables(vec![table("t", glue_type, &[])]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let tables = get_objects.get_tables("AwsDataCatalog", "default", None, None);

            assert_that!(tables, ok(each(field!(TableInfo.table_type, eq("TABLE")))));
        }

        #[test]
        fn test_skips_databases_whose_tables_cannot_be_listed() {
            let rule = mock!(Client::list_table_metadata)
                .then_error(|| ListTableMetadataError::MetadataException(metadata_exception()));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let tables = get_objects.get_tables("AwsDataCatalog", "default", None, None);

            assert_that!(tables, ok(is_empty()));
        }

        #[test]
        #[traced_test]
        fn test_logs_a_warning_when_tables_cannot_be_listed() {
            let rule = mock!(Client::list_table_metadata)
                .then_error(|| ListTableMetadataError::MetadataException(metadata_exception()));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            get_objects
                .get_tables("my_catalog", "my_db", None, None)
                .unwrap();

            logs_assert(|lines| {
                one_warning_containing(
                    lines,
                    &[
                        "could not list tables, skipping database",
                        "database not accessible",
                        r#"catalog="my_catalog""#,
                        r#"db_schema="my_db""#,
                    ],
                )
            });
        }

        #[test]
        fn test_returns_the_status_of_a_failed_list_request() {
            let rule = mock!(Client::list_table_metadata).then_error(|| {
                ListTableMetadataError::InvalidRequestException(invalid_request("bad request"))
            });
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let result = get_objects.get_tables("AwsDataCatalog", "default", None, None);

            assert_that!(
                result.map_err(|e| e.to_adbc()),
                err(all![
                    field!(&Error.status, eq(Status::InvalidArguments)),
                    field!(Error.message, contains_substring("list table metadata")),
                ])
            );
        }

        mod when_the_name_filter_has_wildcards {
            use super::*;

            #[test]
            fn test_lists_tables_with_the_filter_as_expression() {
                let rule = mock!(Client::list_table_metadata)
                    .match_requests(|request| request.expression() == Some("orders.{0,}"))
                    .then_output(|| tables_page(vec![], None));
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                get_objects
                    .get_tables("AwsDataCatalog", "default", Some("orders%"), None)
                    .unwrap();

                assert_that!(rule.num_calls(), eq(1));
            }

            #[test]
            fn test_lists_tables_without_an_expression_when_the_filter_has_an_asterisk() {
                let rule = mock!(Client::list_table_metadata)
                    .match_requests(|request| request.expression().is_none())
                    .then_output(|| tables_page(vec![], None));
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                get_objects
                    .get_tables("AwsDataCatalog", "default", Some("a*b%"), None)
                    .unwrap();

                assert_that!(rule.num_calls(), eq(1));
            }

            #[rstest]
            #[case("a".repeat(251) + "%")]
            #[case("é".repeat(251) + "%")]
            fn test_lists_tables_with_an_expression_of_the_maximum_length(#[case] filter: String) {
                let rule = mock!(Client::list_table_metadata)
                    .match_requests(|request| {
                        request
                            .expression()
                            .is_some_and(|e| e.chars().count() == MAX_EXPRESSION_LENGTH)
                    })
                    .then_output(|| tables_page(vec![], None));
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                get_objects
                    .get_tables("AwsDataCatalog", "default", Some(&filter), None)
                    .unwrap();

                assert_that!(rule.num_calls(), eq(1));
            }

            mod when_the_expression_would_be_too_long {
                use super::*;

                /// 6 + 51 * 5 = 261 characters as an expression.
                fn long_filter() -> String {
                    "orders".to_string() + &"%".repeat(51)
                }

                #[test]
                fn test_lists_tables_without_an_expression() {
                    let rule = mock!(Client::list_table_metadata)
                        .match_requests(|request| request.expression().is_none())
                        .then_output(|| tables_page(vec![], None));
                    let (_rt, get_objects) = offline_get_objects(&[&rule]);

                    get_objects
                        .get_tables("AwsDataCatalog", "default", Some(&long_filter()), None)
                        .unwrap();

                    assert_that!(rule.num_calls(), eq(1));
                }

                #[test]
                #[traced_test]
                fn test_logs_a_warning() {
                    let rule = list_tables(vec![]);
                    let (_rt, get_objects) = offline_get_objects(&[&rule]);

                    get_objects
                        .get_tables("AwsDataCatalog", "default", Some(&long_filter()), None)
                        .unwrap();

                    logs_assert(|lines| {
                        one_warning_containing(
                            lines,
                            &[
                                "table name filter is too long to send as an expression",
                                &format!("pattern={:?}", long_filter()),
                                "length=261",
                            ],
                        )
                    });
                }

                #[test]
                fn test_returns_tables_matching_the_filter() {
                    let rule = list_tables(vec![
                        table("orders", None, &[]),
                        table("orders_2025", None, &[]),
                        table("customers", None, &[]),
                    ]);
                    let (_rt, get_objects) = offline_get_objects(&[&rule]);

                    let tables = get_objects.get_tables(
                        "AwsDataCatalog",
                        "default",
                        Some(&long_filter()),
                        None,
                    );

                    assert_that!(
                        tables,
                        ok(elements_are![
                            field!(TableInfo.table_name, eq("orders")),
                            field!(TableInfo.table_name, eq("orders_2025"))
                        ])
                    );
                }
            }

            #[test]
            fn test_returns_tables_matching_the_filter() {
                let rule = list_tables(vec![
                    table("orders", None, &[]),
                    table("orders_2025", None, &[]),
                    table("customers", None, &[]),
                ]);
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let tables =
                    get_objects.get_tables("AwsDataCatalog", "default", Some("orders%"), None);

                assert_that!(
                    tables,
                    ok(elements_are![
                        field!(TableInfo.table_name, eq("orders")),
                        field!(TableInfo.table_name, eq("orders_2025"))
                    ])
                );
            }
        }

        mod when_the_name_filter_has_no_wildcards {
            use super::*;

            #[test]
            fn test_gets_the_metadata_of_the_named_table() {
                let rule = mock!(Client::get_table_metadata)
                    .match_requests(|request| {
                        request.catalog_name() == Some("my_catalog")
                            && request.database_name() == Some("my_db")
                            && request.table_name() == Some("orders")
                            && request.work_group() == Some("my_work_group")
                    })
                    .then_output(|| {
                        GetTableMetadataOutput::builder()
                            .table_metadata(table("orders", None, &[]))
                            .build()
                    });
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let tables = get_objects.get_tables("my_catalog", "my_db", Some("orders"), None);

                assert_that!(
                    tables,
                    ok(elements_are![field!(TableInfo.table_name, eq("orders"))])
                );
            }

            #[test]
            fn test_gets_the_table_named_by_the_unescaped_filter() {
                let rule = mock!(Client::get_table_metadata)
                    .match_requests(|request| request.table_name() == Some("my_table"))
                    .then_output(|| {
                        GetTableMetadataOutput::builder()
                            .table_metadata(table("my_table", None, &[]))
                            .build()
                    });
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                get_objects
                    .get_tables("AwsDataCatalog", "default", Some("my\\_table"), None)
                    .unwrap();

                assert_that!(rule.num_calls(), eq(1));
            }

            #[rstest]
            #[case("Entity Not Found")]
            #[case("No such table: default.orders")]
            fn test_returns_nothing_when_the_table_does_not_exist(#[case] message: &str) {
                let message = message.to_string();
                let rule = mock!(Client::get_table_metadata).then_error(move || {
                    GetTableMetadataError::InvalidRequestException(invalid_request(&message))
                });
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let tables =
                    get_objects.get_tables("AwsDataCatalog", "default", Some("orders"), None);

                assert_that!(tables, ok(is_empty()));
            }

            #[test]
            fn test_skips_databases_whose_tables_cannot_be_read() {
                let rule = mock!(Client::get_table_metadata)
                    .then_error(|| GetTableMetadataError::MetadataException(metadata_exception()));
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let tables =
                    get_objects.get_tables("AwsDataCatalog", "default", Some("orders"), None);

                assert_that!(tables, ok(is_empty()));
            }

            #[test]
            #[traced_test]
            fn test_logs_a_warning_when_the_table_cannot_be_read() {
                let rule = mock!(Client::get_table_metadata)
                    .then_error(|| GetTableMetadataError::MetadataException(metadata_exception()));
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                get_objects
                    .get_tables("my_catalog", "my_db", Some("orders"), None)
                    .unwrap();

                logs_assert(|lines| {
                    one_warning_containing(
                        lines,
                        &[
                            "could not get table metadata, skipping database",
                            "database not accessible",
                            r#"catalog="my_catalog""#,
                            r#"db_schema="my_db""#,
                        ],
                    )
                });
            }

            #[test]
            #[traced_test]
            fn test_does_not_log_a_warning_when_the_table_does_not_exist() {
                let rule = mock!(Client::get_table_metadata).then_error(|| {
                    GetTableMetadataError::InvalidRequestException(invalid_request(
                        "Entity Not Found",
                    ))
                });
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                get_objects
                    .get_tables("AwsDataCatalog", "default", Some("orders"), None)
                    .unwrap();

                logs_assert(no_warnings);
            }

            #[test]
            fn test_returns_the_status_of_a_failed_request() {
                let rule = mock!(Client::get_table_metadata).then_error(|| {
                    GetTableMetadataError::InvalidRequestException(invalid_request("bad request"))
                });
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let result =
                    get_objects.get_tables("AwsDataCatalog", "default", Some("orders"), None);

                assert_that!(
                    result.map_err(|e| e.to_adbc()),
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, contains_substring("get table metadata")),
                    ])
                );
            }

            #[test]
            fn test_filters_the_table_by_type() {
                let rule = get_table(table("v", Some("VIRTUAL_VIEW"), &[]));
                let (_rt, get_objects) = offline_get_objects(&[&rule]);
                let types = ["TABLE".to_string()];

                let tables =
                    get_objects.get_tables("AwsDataCatalog", "default", Some("v"), Some(&types));

                assert_that!(tables, ok(is_empty()));
            }
        }

        mod when_the_name_filter_is_empty {
            use super::*;

            #[test]
            fn test_returns_nothing() {
                let (_rt, get_objects) = offline_get_objects(&[]);

                let tables = get_objects.get_tables("AwsDataCatalog", "default", Some(""), None);

                assert_that!(tables, ok(is_empty()));
            }
        }

        mod when_a_table_type_filter_is_given {
            use super::*;

            #[rstest]
            #[case("VIEW", "v")]
            #[case("TABLE", "t")]
            fn test_returns_tables_of_the_given_type(#[case] table_type: &str, #[case] name: &str) {
                let rule = list_tables(vec![
                    table("t", Some("EXTERNAL_TABLE"), &[]),
                    table("v", Some("VIRTUAL_VIEW"), &[]),
                ]);
                let (_rt, get_objects) = offline_get_objects(&[&rule]);
                let types = [table_type.to_string()];

                let tables =
                    get_objects.get_tables("AwsDataCatalog", "default", None, Some(&types));

                assert_that!(
                    tables,
                    ok(elements_are![field!(TableInfo.table_name, eq(name))])
                );
            }

            #[test]
            fn test_returns_nothing_for_an_empty_list() {
                let (_rt, get_objects) = offline_get_objects(&[]);

                let tables = get_objects.get_tables("AwsDataCatalog", "default", None, Some(&[]));

                assert_that!(tables, ok(is_empty()));
            }

            #[rstest]
            #[case("EXTERNAL_TABLE")]
            #[case("view")]
            fn test_rejects_unrecognized_types(#[case] table_type: &str) {
                let (_rt, get_objects) = offline_get_objects(&[]);
                let types = [table_type.to_string()];

                let result =
                    get_objects.get_tables("AwsDataCatalog", "default", None, Some(&types));

                assert_that!(
                    result.map_err(|e| e.to_adbc()),
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, contains_substring("unrecognized table type")),
                    ])
                );
            }
        }
    }

    mod get_columns {
        use super::*;

        #[test]
        fn test_returns_the_columns_of_every_table() {
            let rule = list_tables(vec![
                table("a", None, &["id", "name"]),
                table("b", None, &["value"]),
            ]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let columns = get_objects.get_columns("AwsDataCatalog", "default", None, None, None);

            assert_that!(
                columns,
                ok(elements_are![
                    field!(
                        TableAndColumnInfo.columns,
                        elements_are![
                            field!(ColumnInfo.column_name, eq("id")),
                            field!(ColumnInfo.column_name, eq("name"))
                        ]
                    ),
                    field!(
                        TableAndColumnInfo.columns,
                        elements_are![field!(ColumnInfo.column_name, eq("value"))]
                    )
                ])
            );
        }

        #[test]
        fn test_returns_columns_matching_the_column_filter() {
            let rule = list_tables(vec![table("a", None, &["id", "user_id", "name"])]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let columns =
                get_objects.get_columns("AwsDataCatalog", "default", None, None, Some("%id"));

            assert_that!(
                columns,
                ok(elements_are![field!(
                    TableAndColumnInfo.columns,
                    elements_are![
                        field!(ColumnInfo.column_name, eq("id")),
                        field!(ColumnInfo.column_name, eq("user_id"))
                    ]
                )])
            );
        }

        #[test]
        fn test_keeps_tables_without_matching_columns() {
            let rule = list_tables(vec![table("a", None, &["name"])]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let columns =
                get_objects.get_columns("AwsDataCatalog", "default", None, None, Some("id"));

            assert_that!(
                columns,
                ok(elements_are!(field!(
                    TableAndColumnInfo.columns,
                    is_empty()
                )))
            );
        }

        #[test]
        fn test_returns_tables_matching_the_name_filter() {
            let rule = list_tables(vec![
                table("orders", None, &[]),
                table("customers", None, &[]),
            ]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let columns =
                get_objects.get_columns("AwsDataCatalog", "default", Some("ord%"), None, None);

            assert_that!(
                columns,
                ok(elements_are!(field!(
                    TableAndColumnInfo.table,
                    field!(TableInfo.table_name, eq("orders"))
                )))
            );
        }

        #[test]
        fn test_returns_tables_of_the_given_types() {
            let rule = list_tables(vec![
                table("t", Some("EXTERNAL_TABLE"), &[]),
                table("v", Some("VIRTUAL_VIEW"), &[]),
            ]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);
            let types = ["TABLE".to_string()];

            let columns =
                get_objects.get_columns("AwsDataCatalog", "default", None, Some(&types), None);

            assert_that!(
                columns,
                ok(elements_are!(field!(
                    TableAndColumnInfo.table,
                    field!(TableInfo.table_name, eq("t"))
                )))
            );
        }

        #[test]
        fn test_reports_tables_without_a_type_as_table() {
            let rule = list_tables(vec![table("t", None, &[])]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let columns = get_objects.get_columns("AwsDataCatalog", "default", None, None, None);

            assert_that!(
                columns,
                ok(each(field!(
                    TableAndColumnInfo.table,
                    field!(TableInfo.table_type, eq("TABLE"))
                )))
            );
        }
    }
}
