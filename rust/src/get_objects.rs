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

#[cfg(test)]
mod tests {
    use super::*;
    use adbc_core::error::{Error, Status};
    use aws_sdk_athena::operation::list_data_catalogs::{
        ListDataCatalogsError, ListDataCatalogsOutput,
    };
    use aws_sdk_athena::operation::list_databases::ListDatabasesOutput;
    use aws_sdk_athena::operation::list_table_metadata::ListTableMetadataOutput;
    use aws_sdk_athena::types::error::InvalidRequestException;
    use aws_sdk_athena::types::{Column, DataCatalogSummary, Database, TableMetadata};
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
        let get_objects = AthenaGetObjects::new(client, rt.handle().clone());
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
                ListDataCatalogsError::InvalidRequestException(
                    InvalidRequestException::builder()
                        .meta(
                            ErrorMetadata::builder()
                                .code("InvalidRequestException")
                                .message("bad request")
                                .build(),
                        )
                        .build(),
                )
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
    }

    mod get_tables {
        use super::*;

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
        fn test_returns_the_table_type_reported_by_athena() {
            let rule = list_tables(vec![
                table("t", Some("EXTERNAL_TABLE"), &[]),
                table("v", Some("VIRTUAL_VIEW"), &[]),
            ]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let tables = get_objects.get_tables("AwsDataCatalog", "default", None, None);

            assert_that!(
                tables,
                ok(elements_are![
                    field!(TableInfo.table_type, eq("EXTERNAL_TABLE")),
                    field!(TableInfo.table_type, eq("VIRTUAL_VIEW"))
                ])
            );
        }

        #[test]
        fn test_reports_tables_without_a_type_as_table() {
            let rule = list_tables(vec![table("t", None, &[])]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let tables = get_objects.get_tables("AwsDataCatalog", "default", None, None);

            assert_that!(tables, ok(each(field!(TableInfo.table_type, eq("TABLE")))));
        }

        #[test]
        fn test_returns_tables_matching_the_name_filter() {
            let rule = list_tables(vec![
                table("orders", None, &[]),
                table("orders_2025", None, &[]),
                table("customers", None, &[]),
            ]);
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            let tables = get_objects.get_tables("AwsDataCatalog", "default", Some("orders%"), None);

            assert_that!(
                tables,
                ok(elements_are![
                    field!(TableInfo.table_name, eq("orders")),
                    field!(TableInfo.table_name, eq("orders_2025"))
                ])
            );
        }

        mod when_a_table_type_filter_is_given {
            use super::*;

            #[test]
            fn test_returns_tables_of_the_given_types() {
                let rule = list_tables(vec![
                    table("t", Some("EXTERNAL_TABLE"), &[]),
                    table("v", Some("VIRTUAL_VIEW"), &[]),
                ]);
                let (_rt, get_objects) = offline_get_objects(&[&rule]);
                let types = ["VIRTUAL_VIEW".to_string()];

                let tables =
                    get_objects.get_tables("AwsDataCatalog", "default", None, Some(&types));

                assert_that!(
                    tables,
                    ok(elements_are![field!(TableInfo.table_name, eq("v"))])
                );
            }

            #[test]
            fn test_excludes_tables_without_a_type() {
                let rule = list_tables(vec![table("t", None, &[])]);
                let (_rt, get_objects) = offline_get_objects(&[&rule]);
                let types = ["TABLE".to_string()];

                let tables =
                    get_objects.get_tables("AwsDataCatalog", "default", None, Some(&types));

                assert_that!(tables, ok(is_empty()));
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
            let types = ["EXTERNAL_TABLE".to_string()];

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
