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
use aws_sdk_athena::operation::get_data_catalog::GetDataCatalogError;
use aws_sdk_athena::operation::get_database::GetDatabaseError;
use aws_sdk_athena::operation::get_table_metadata::GetTableMetadataError;
use aws_sdk_athena::operation::list_databases::ListDatabasesError;
use aws_sdk_athena::operation::list_table_metadata::ListTableMetadataError;
use aws_sdk_athena::types::{DataCatalogType, TableMetadata};
use aws_sdk_glue::operation::get_catalog::GetCatalogError;
use aws_sdk_glue::operation::get_catalogs::GetCatalogsError;
use driverbase::error::ErrorHelper as _;
use driverbase::get_objects::{ColumnInfo, GetObjectsImpl, TableAndColumnInfo, TableInfo};
use regex::{Regex, RegexBuilder};
use std::cell::RefCell;
use std::collections::HashSet;
use tokio::runtime::Handle;

pub(crate) const TABLE_TYPE: &str = "TABLE";
pub(crate) const VIEW_TYPE: &str = "VIEW";
const GLUE_VIEW_TYPE: &str = "VIRTUAL_VIEW";
/// The default catalog, which `ListDataCatalogs` returns but `GetDataCatalog`
/// reports as not found.
const DEFAULT_CATALOG: &str = "AwsDataCatalog";
/// Maximum length of the `ListTableMetadata` `Expression` parameter.
const MAX_EXPRESSION_LENGTH: usize = 256;
/// Maximum length of the catalog name both `GetDataCatalog` (256) and Glue's
/// `GetCatalog` (255) accept.
const MAX_CATALOG_LOOKUP_NAME_LENGTH: usize = 255;
/// Maximum length of the database and table names `GetDatabase`,
/// `GetTableMetadata` and `ListTableMetadata` accept. Glue allows longer names.
const MAX_LOOKUP_NAME_LENGTH: usize = 128;

fn longer_than(name: &str, limit: usize) -> bool {
    name.chars().count() > limit
}

/// Athena's implementation of driverbase's [`GetObjectsImpl`], which
/// `driverbase::get_objects::get_objects` drives to build the result of
/// `Connection::get_objects`.
///
/// One instance is created for each `get_objects` call. driverbase moves it
/// into the reader it returns and calls it, one method at a time, as that
/// reader is read, so state it gathers is only valid for that one result.
/// driverbase asks for the catalogs first and then for the schemas of each
/// catalog it was given, so the catalog types recorded by `get_catalogs` are
/// known when `get_db_schemas` runs.
pub(crate) struct AthenaGetObjects {
    client: Client,
    glue_client: aws_sdk_glue::Client,
    rt_handle: Handle,
    work_group: String,
    glue_backed_catalogs: RefCell<HashSet<String>>,
}

impl AthenaGetObjects {
    pub(crate) fn new(
        client: Client,
        glue_client: aws_sdk_glue::Client,
        rt_handle: Handle,
        work_group: String,
    ) -> Self {
        Self {
            client,
            glue_client,
            rt_handle,
            work_group,
            glue_backed_catalogs: RefCell::default(),
        }
    }

    fn record_glue_backed(&self, catalog: &str) {
        self.glue_backed_catalogs
            .borrow_mut()
            .insert(catalog.to_string());
    }

    fn is_glue_backed(&self, catalog: &str) -> bool {
        self.glue_backed_catalogs.borrow().contains(catalog)
    }
}

/// A catalog listed by Athena's `ListDataCatalogs`.
struct AthenaCatalog {
    name: String,
    glue_backed: bool,
}

/// The outcome of looking up a single catalog or database by name.
enum Lookup {
    Found(String),
    NotFound,
    /// The lookup cannot answer, because it was not allowed or cannot take the
    /// name, so the names have to be listed instead.
    ListInstead,
}

/// Convert a Glue catalog ID (`<account>:<name>`) into the catalog name Athena
/// accepts.
fn glue_catalog_name(catalog_id: &str) -> String {
    catalog_id
        .split_once(':')
        .map_or(catalog_id, |(_, name)| name)
        .to_string()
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
    build_like_regex(pattern, false)
}

fn build_like_regex(
    pattern: &str,
    case_insensitive: bool,
) -> Result<Regex, driverbase::error::Error<ErrorHelper>> {
    RegexBuilder::new(&format!("^{}$", like_to_pattern(pattern, ".*")))
        .case_insensitive(case_insensitive)
        .build()
        .map_err(|e| {
            ErrorHelper::invalid_argument()
                .context("convert LIKE pattern to regexp")
                .message(format!("{e}"))
        })
}

/// A catalog name filter. Catalog names are matched case-sensitively, except
/// `AwsDataCatalog`, whose case differs between APIs.
struct CatalogFilter {
    exact_case: Regex,
    any_case: Regex,
}

impl CatalogFilter {
    fn new(pattern: &str) -> Result<Self, driverbase::error::Error<ErrorHelper>> {
        Ok(Self {
            exact_case: build_like_regex(pattern, false)?,
            any_case: build_like_regex(pattern, true)?,
        })
    }

    fn matches(&self, name: &str) -> bool {
        if name == DEFAULT_CATALOG {
            self.any_case.is_match(name)
        } else {
            self.exact_case.is_match(name)
        }
    }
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

fn is_catalog_not_found(err: &impl ProvideErrorMetadata) -> bool {
    err.message().is_some_and(|m| m.contains("was not found"))
}

fn is_database_not_found(err: &impl ProvideErrorMetadata) -> bool {
    err.message()
        .is_some_and(|m| m.contains("EntityNotFoundException"))
}

/// Whether a `MetadataException` reports that Glue or Lake Formation refused
/// the call. Athena passes such a refusal on in the message, as
/// `Error Code: AccessDeniedException`, whether or not the object exists.
fn is_refused_by_glue(err: &impl ProvideErrorMetadata) -> bool {
    err.message()
        .is_some_and(|m| m.contains("Error Code: AccessDeniedException"))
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
        filter: Option<&str>,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        if let Some(pattern) = filter.filter(|pattern| !contains_wildcards(pattern)) {
            let name = unescape_like(pattern);
            if name.is_empty() {
                return Ok(vec![]);
            }
            return match self.rt_handle.block_on(self.find_catalog(&name))? {
                Lookup::Found(name) => Ok(vec![name]),
                Lookup::NotFound => Ok(vec![]),
                Lookup::ListInstead => self.rt_handle.block_on(self.find_listed_catalog(name)),
            };
        }
        let filter = filter.map(CatalogFilter::new).transpose()?;
        self.rt_handle.block_on(async {
            let athena_catalogs = self.list_athena_catalogs().await?;
            let glue_catalogs = self.list_glue_catalogs().await?;
            let mut seen = HashSet::new();
            let catalogs: Vec<AthenaCatalog> = athena_catalogs
                .into_iter()
                .chain(glue_catalogs.into_iter().map(|name| AthenaCatalog {
                    name,
                    glue_backed: true,
                }))
                .filter(|catalog| {
                    filter
                        .as_ref()
                        .is_none_or(|filter| filter.matches(&catalog.name))
                })
                .filter(|catalog| seen.insert(catalog.name.clone()))
                .collect();
            Ok(catalogs
                .into_iter()
                .map(|catalog| {
                    if catalog.glue_backed {
                        self.record_glue_backed(&catalog.name);
                    }
                    catalog.name
                })
                .collect())
        })
    }

    /// Look up a single catalog by name, first in Athena and then in Glue,
    /// without listing all catalogs. The name is returned as it is registered.
    async fn find_catalog(
        &self,
        name: &str,
    ) -> Result<Lookup, driverbase::error::Error<ErrorHelper>> {
        if name.eq_ignore_ascii_case(DEFAULT_CATALOG) {
            self.record_glue_backed(DEFAULT_CATALOG);
            return Ok(Lookup::Found(DEFAULT_CATALOG.to_string()));
        }
        if longer_than(name, MAX_CATALOG_LOOKUP_NAME_LENGTH) {
            return Ok(Lookup::ListInstead);
        }
        let athena_lookup = self
            .client
            .get_data_catalog()
            .name(name)
            .work_group(&self.work_group)
            .send()
            .await
            .map(|output| {
                let (registered, glue_backed) = output.data_catalog.map_or_else(
                    || (name.to_string(), false),
                    |catalog| (catalog.name, catalog.r#type == DataCatalogType::Glue),
                );
                if glue_backed {
                    self.record_glue_backed(&registered);
                }
                Some(Lookup::Found(registered))
            })
            .or_else(|e| match e.as_service_error() {
                Some(err @ GetDataCatalogError::InvalidRequestException(_))
                    if is_catalog_not_found(err) =>
                {
                    Ok(None)
                }
                Some(err) if err.code() == Some("AccessDeniedException") => {
                    tracing::warn!(
                        catalog = name,
                        "could not look up Athena catalog, listing catalogs instead: {}",
                        err.message().unwrap_or_default()
                    );
                    Ok(Some(Lookup::ListInstead))
                }
                _ => Err(ErrorHelper::from_aws(e).context("get data catalog")),
            })?;
        if let Some(lookup) = athena_lookup {
            return Ok(lookup);
        }
        self.glue_client
            .get_catalog()
            .catalog_id(name)
            .send()
            .await
            .map(|output| {
                let registered = output
                    .catalog()
                    .and_then(|catalog| catalog.catalog_id())
                    .map_or_else(|| name.to_string(), glue_catalog_name);
                self.record_glue_backed(&registered);
                Lookup::Found(registered)
            })
            .or_else(|e| match e.as_service_error() {
                Some(GetCatalogError::EntityNotFoundException(_)) => Ok(Lookup::NotFound),
                Some(err @ GetCatalogError::AccessDeniedException(_)) => {
                    tracing::warn!(
                        catalog = name,
                        "could not look up Glue catalog, listing catalogs instead: {err}"
                    );
                    Ok(Lookup::ListInstead)
                }
                _ => Err(ErrorHelper::from_aws(e).context("get Glue catalog")),
            })
    }

    /// Find a single catalog by listing, for when looking it up is not
    /// allowed. Glue catalogs are only listed if Athena does not have it.
    async fn find_listed_catalog(
        &self,
        name: String,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        if let Some(catalog) = self
            .list_athena_catalogs()
            .await?
            .into_iter()
            .find(|catalog| catalog.name == name)
        {
            if catalog.glue_backed {
                self.record_glue_backed(&name);
            }
            return Ok(vec![name]);
        }
        if !self.list_glue_catalogs().await?.contains(&name) {
            return Ok(vec![]);
        }
        self.record_glue_backed(&name);
        Ok(vec![name])
    }

    async fn list_athena_catalogs(
        &self,
    ) -> Result<Vec<AthenaCatalog>, driverbase::error::Error<ErrorHelper>> {
        let items = self
            .client
            .list_data_catalogs()
            .work_group(&self.work_group)
            .into_paginator()
            .items()
            .send()
            .collect::<Result<Vec<_>, _>>()
            .await
            .map_err(|e| ErrorHelper::from_aws(e).context("list data catalogs"))?;
        Ok(items
            .into_iter()
            .filter_map(|summary| {
                let glue_backed = summary.r#type == Some(DataCatalogType::Glue);
                summary
                    .catalog_name
                    .map(|name| AthenaCatalog { name, glue_backed })
            })
            .collect())
    }

    /// List the catalogs only Glue knows about, such as S3 Tables catalogs.
    ///
    /// Listing recursively reaches into federation sources, such as S3 Tables
    /// buckets, that the caller may not be allowed to read or that no longer
    /// exist. As in the Athena JDBC driver, such a page ends the listing with a
    /// warning and the catalogs listed so far are returned, since the failed
    /// page has no token to continue from.
    async fn list_glue_catalogs(
        &self,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        let mut names = Vec::new();
        let mut next_token = None;
        loop {
            let Some(output) = self
                .glue_client
                .get_catalogs()
                .recursive(true)
                .set_next_token(next_token)
                .send()
                .await
                .map(Some)
                .or_else(|e| match e.as_service_error() {
                    Some(
                        err @ (GetCatalogsError::AccessDeniedException(_)
                        | GetCatalogsError::EntityNotFoundException(_)),
                    ) => {
                        tracing::warn!(
                            "could not list all Glue catalogs, some catalogs may be missing: {err}"
                        );
                        Ok(None)
                    }
                    _ => Err(ErrorHelper::from_aws(e).context("list Glue catalogs")),
                })?
            else {
                return Ok(names);
            };
            names.extend(
                output
                    .catalog_list()
                    .iter()
                    .filter_map(|catalog| catalog.catalog_id())
                    .filter(|id| !id.is_empty())
                    .map(glue_catalog_name),
            );
            next_token = output.next_token.filter(|token| !token.is_empty());
            if next_token.is_none() {
                return Ok(names);
            }
        }
    }

    fn collect_databases(
        &self,
        catalog: &str,
        filter: Option<&str>,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        if let Some(pattern) = filter.filter(|pattern| !contains_wildcards(pattern)) {
            let name = unescape_like(pattern);
            if name.is_empty() {
                return Ok(vec![]);
            }
            if self.is_glue_backed(catalog) && !longer_than(&name, MAX_LOOKUP_NAME_LENGTH) {
                match self
                    .rt_handle
                    .block_on(self.find_database(catalog, &name))?
                {
                    Lookup::Found(name) => return Ok(vec![name]),
                    Lookup::NotFound => return Ok(vec![]),
                    Lookup::ListInstead => {}
                }
            }
            return Ok(self
                .list_databases(catalog)?
                .into_iter()
                .filter(|database| *database == name)
                .collect());
        }
        let re = filter.map(like_to_regex).transpose()?;
        Ok(self
            .list_databases(catalog)?
            .into_iter()
            .filter(|database| re.as_ref().is_none_or(|re| re.is_match(database)))
            .collect())
    }

    /// Look up a single database by name without listing the catalog's
    /// databases. The name is returned as it is registered.
    async fn find_database(
        &self,
        catalog: &str,
        name: &str,
    ) -> Result<Lookup, driverbase::error::Error<ErrorHelper>> {
        self.client
            .get_database()
            .catalog_name(catalog)
            .database_name(name)
            .work_group(&self.work_group)
            .send()
            .await
            .map(|output| {
                Lookup::Found(
                    output
                        .database
                        .map_or_else(|| name.to_string(), |database| database.name),
                )
            })
            .or_else(|e| match e.as_service_error() {
                Some(GetDatabaseError::MetadataException(err)) if is_database_not_found(err) => {
                    Ok(Lookup::NotFound)
                }
                Some(err @ GetDatabaseError::MetadataException(_)) if is_refused_by_glue(err) => {
                    tracing::warn!(
                        catalog,
                        database = name,
                        "could not look up database, listing databases instead: {}",
                        err.message().unwrap_or_default()
                    );
                    Ok(Lookup::ListInstead)
                }
                Some(GetDatabaseError::MetadataException(err)) => {
                    tracing::warn!(catalog, "could not get database, skipping catalog: {err}");
                    Ok(Lookup::NotFound)
                }
                Some(err) if err.code() == Some("AccessDeniedException") => {
                    tracing::warn!(
                        catalog,
                        database = name,
                        "could not look up database, listing databases instead: {}",
                        err.message().unwrap_or_default()
                    );
                    Ok(Lookup::ListInstead)
                }
                _ => Err(ErrorHelper::from_aws(e).context("get database")),
            })
    }

    fn list_databases(
        &self,
        catalog: &str,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        self.rt_handle.block_on(async {
            let items = self
                .client
                .list_databases()
                .catalog_name(catalog)
                .work_group(&self.work_group)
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
            Ok(items.into_iter().map(|database| database.name).collect())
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
        let tables = match table_filter.filter(|pattern| !contains_wildcards(pattern)) {
            Some(pattern)
                if !longer_than(db_schema, MAX_LOOKUP_NAME_LENGTH)
                    && !longer_than(&unescape_like(pattern), MAX_LOOKUP_NAME_LENGTH) =>
            {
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
                    Some(GetTableMetadataError::MetadataException(err))
                        if is_refused_by_glue(err) =>
                    {
                        tracing::warn!(
                            catalog,
                            db_schema,
                            table = table_name,
                            "could not get table metadata, leaving the table out: {err}"
                        );
                        Ok(vec![])
                    }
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
        self.collect_catalogs(filter)
    }

    fn get_db_schemas(
        &self,
        catalog: &str,
        filter: Option<&str>,
    ) -> Result<Vec<String>, driverbase::error::Error<ErrorHelper>> {
        self.collect_databases(catalog, filter)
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
    use aws_sdk_athena::types::{
        Column, DataCatalog, DataCatalogSummary, DataCatalogType, Database,
    };
    use aws_sdk_glue::operation::get_catalogs::GetCatalogsOutput;
    use aws_sdk_glue::types::Catalog;
    use aws_smithy_mocks::{Rule, RuleMode, mock, mock_client};
    use aws_smithy_types::error::ErrorMetadata;
    use googletest::prelude::*;
    use rstest::rstest;
    use tokio::runtime::Runtime;

    fn offline_get_objects(rules: &[&Rule]) -> (Runtime, AthenaGetObjects) {
        offline_get_objects_with_glue(rules, &[&list_glue_catalogs(&[])])
    }

    fn offline_get_objects_with_glue(
        athena_rules: &[&Rule],
        glue_rules: &[&Rule],
    ) -> (Runtime, AthenaGetObjects) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let client = mock_client!(aws_sdk_athena, RuleMode::Sequential, athena_rules);
        let glue_client = mock_client!(aws_sdk_glue, RuleMode::Sequential, glue_rules);
        let get_objects = AthenaGetObjects::new(
            client,
            glue_client,
            rt.handle().clone(),
            "my_work_group".to_string(),
        );
        (rt, get_objects)
    }

    fn glue_catalogs_page(catalog_ids: &[&str], next_token: Option<&str>) -> GetCatalogsOutput {
        let catalogs = catalog_ids
            .iter()
            .map(|id| {
                Catalog::builder()
                    .catalog_id(*id)
                    .name(glue_catalog_name(id))
                    .build()
                    .unwrap()
            })
            .collect();
        GetCatalogsOutput::builder()
            .set_catalog_list(Some(catalogs))
            .set_next_token(next_token.map(str::to_string))
            .build()
            .unwrap()
    }

    fn list_glue_catalogs(catalog_ids: &'static [&'static str]) -> Rule {
        mock!(aws_sdk_glue::Client::get_catalogs)
            .then_output(move || glue_catalogs_page(catalog_ids, None))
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

    fn name_of_length(length: usize) -> String {
        "a".repeat(length)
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
        use aws_sdk_glue::types::error::{
            AccessDeniedException, EntityNotFoundException, InvalidInputException,
        };
        use tracing_test::traced_test;

        #[test]
        fn test_lists_athena_catalogs_in_the_work_group() {
            let rule = mock!(Client::list_data_catalogs)
                .match_requests(|request| request.work_group() == Some("my_work_group"))
                .then_output(|| catalogs_page(&[], None));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            get_objects.get_catalogs(None).unwrap();

            assert_that!(rule.num_calls(), eq(1));
        }

        #[test]
        fn test_lists_glue_catalogs_recursively() {
            let athena = list_catalogs(&[]);
            let glue = mock!(aws_sdk_glue::Client::get_catalogs)
                .match_requests(|request| request.recursive() == Some(true))
                .then_output(|| glue_catalogs_page(&[], None));
            let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

            get_objects.get_catalogs(None).unwrap();

            assert_that!(glue.num_calls(), eq(1));
        }

        #[test]
        fn test_returns_glue_catalogs_after_athena_catalogs() {
            let athena = list_catalogs(&["AwsDataCatalog", "federated"]);
            let glue = list_glue_catalogs(&["123456789012:s3tablescatalog"]);
            let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

            let catalogs = get_objects.get_catalogs(None);

            assert_that!(
                catalogs,
                ok(elements_are![
                    eq("AwsDataCatalog"),
                    eq("federated"),
                    eq("s3tablescatalog")
                ])
            );
        }

        #[rstest]
        #[case("123456789012:s3tablescatalog/bucket", "s3tablescatalog/bucket")]
        #[case("s3tablescatalog", "s3tablescatalog")]
        fn test_names_glue_catalogs_without_the_account(
            #[case] catalog_id: &'static str,
            #[case] expected: &str,
        ) {
            let athena = list_catalogs(&[]);
            let glue = mock!(aws_sdk_glue::Client::get_catalogs)
                .then_output(move || glue_catalogs_page(&[catalog_id], None));
            let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

            let catalogs = get_objects.get_catalogs(None);

            assert_that!(catalogs, ok(elements_are![eq(expected)]));
        }

        #[test]
        fn test_returns_glue_catalogs_from_every_page() {
            let athena = list_catalogs(&[]);
            let glue = mock!(aws_sdk_glue::Client::get_catalogs)
                .sequence()
                .output(|| glue_catalogs_page(&["1:first"], Some("page-2")))
                .output(|| glue_catalogs_page(&["1:second"], None))
                .build();
            let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

            let catalogs = get_objects.get_catalogs(None);

            assert_that!(catalogs, ok(elements_are![eq("first"), eq("second")]));
        }

        #[test]
        fn test_skips_glue_catalogs_without_an_id() {
            let athena = list_catalogs(&[]);
            let glue = mock!(aws_sdk_glue::Client::get_catalogs).then_output(|| {
                let catalogs = vec![
                    Catalog::builder().name("no_id").build().unwrap(),
                    Catalog::builder()
                        .catalog_id("")
                        .name("empty_id")
                        .build()
                        .unwrap(),
                ];
                GetCatalogsOutput::builder()
                    .set_catalog_list(Some(catalogs))
                    .build()
                    .unwrap()
            });
            let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

            let catalogs = get_objects.get_catalogs(None);

            assert_that!(catalogs, ok(is_empty()));
        }

        #[test]
        fn test_athena_catalogs_shadow_glue_catalogs_with_the_same_name() {
            let athena = list_catalogs(&["AwsDataCatalog", "s3tablescatalog"]);
            let glue = list_glue_catalogs(&["123456789012:s3tablescatalog"]);
            let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

            let catalogs = get_objects.get_catalogs(None);

            assert_that!(
                catalogs,
                ok(elements_are![eq("AwsDataCatalog"), eq("s3tablescatalog")])
            );
        }

        #[test]
        fn test_returns_glue_catalogs_matching_the_filter() {
            let athena = list_catalogs(&["AwsDataCatalog"]);
            let glue =
                list_glue_catalogs(&["123456789012:s3tablescatalog/a", "123456789012:other"]);
            let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

            let catalogs = get_objects.get_catalogs(Some("s3tables%"));

            assert_that!(catalogs, ok(elements_are![eq("s3tablescatalog/a")]));
        }

        mod when_the_filter_has_no_wildcards {
            use super::*;
            use aws_sdk_athena::operation::get_data_catalog::{
                GetDataCatalogError, GetDataCatalogOutput,
            };
            use aws_sdk_glue::operation::get_catalog::{GetCatalogError, GetCatalogOutput};
            use aws_sdk_glue::types::error::{AccessDeniedException, EntityNotFoundException};

            /// Athena has a catalog registered as `registered`, which a lookup for
            /// `requested` finds.
            fn athena_has_catalog(requested: &'static str, registered: &'static str) -> Rule {
                mock!(Client::get_data_catalog)
                    .match_requests(move |request| {
                        request.name() == Some(requested)
                            && request.work_group() == Some("my_work_group")
                    })
                    .then_output(move || {
                        GetDataCatalogOutput::builder()
                            .data_catalog(
                                DataCatalog::builder()
                                    .name(registered)
                                    .r#type(DataCatalogType::Lambda)
                                    .build()
                                    .unwrap(),
                            )
                            .build()
                    })
            }

            fn athena_does_not_have_catalog() -> Rule {
                mock!(Client::get_data_catalog).then_error(|| {
                    GetDataCatalogError::InvalidRequestException(invalid_request(
                        "DataCatalog my_catalog was not found.",
                    ))
                })
            }

            /// Glue has a catalog with the ID `registered_id`, which a lookup for
            /// `requested` finds.
            fn glue_has_catalog(requested: &'static str, registered_id: &'static str) -> Rule {
                mock!(aws_sdk_glue::Client::get_catalog)
                    .match_requests(move |request| request.catalog_id() == Some(requested))
                    .then_output(move || {
                        GetCatalogOutput::builder()
                            .catalog(
                                Catalog::builder()
                                    .catalog_id(registered_id)
                                    .name(glue_catalog_name(registered_id))
                                    .build()
                                    .unwrap(),
                            )
                            .build()
                    })
            }

            fn glue_does_not_have_catalog() -> Rule {
                mock!(aws_sdk_glue::Client::get_catalog).then_error(|| {
                    GetCatalogError::EntityNotFoundException(
                        EntityNotFoundException::builder()
                            .message("Catalog not found.")
                            .meta(error_meta("EntityNotFoundException", "Catalog not found."))
                            .build(),
                    )
                })
            }

            fn glue_denies_access() -> Rule {
                mock!(aws_sdk_glue::Client::get_catalog).then_error(|| {
                    GetCatalogError::AccessDeniedException(
                        AccessDeniedException::builder()
                            .message("not authorized")
                            .meta(error_meta("AccessDeniedException", "not authorized"))
                            .build(),
                    )
                })
            }

            #[rstest]
            #[case("AwsDataCatalog")]
            #[case("awsdatacatalog")]
            #[case("AWSDATACATALOG")]
            fn test_returns_the_default_catalog_in_any_case(#[case] filter: &str) {
                let (_rt, get_objects) = offline_get_objects_with_glue(&[], &[]);

                let catalogs = get_objects.get_catalogs(Some(filter));

                assert_that!(catalogs, ok(elements_are![eq("AwsDataCatalog")]));
            }

            #[test]
            fn test_returns_nothing_for_an_empty_filter() {
                let (_rt, get_objects) = offline_get_objects_with_glue(&[], &[]);

                let catalogs = get_objects.get_catalogs(Some(""));

                assert_that!(catalogs, ok(is_empty()));
            }

            #[rstest]
            #[case::longer_than_glue_accepts(256)]
            #[case::longer_than_athena_accepts(257)]
            fn test_lists_catalogs_for_a_name_longer_than_a_lookup_accepts(#[case] length: usize) {
                let name = name_of_length(length);
                let listed = name.clone();
                let listing = mock!(Client::list_data_catalogs)
                    .then_output(move || catalogs_page(&[&listed], None));
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&listing], &[]);

                let catalogs = get_objects.get_catalogs(Some(&name));

                assert_that!(catalogs, ok(elements_are![eq(&name)]));
            }

            #[rstest]
            #[case::default_catalog("AwsDataCatalog")]
            #[case::default_catalog_in_lowercase("awsdatacatalog")]
            #[case::empty_filter("")]
            fn test_does_not_send_a_request(#[case] filter: &str) {
                let athena_lookup = mock!(Client::get_data_catalog)
                    .then_output(|| GetDataCatalogOutput::builder().build());
                let athena_listing = list_catalogs(&["AwsDataCatalog"]);
                let glue_lookup = mock!(aws_sdk_glue::Client::get_catalog)
                    .then_output(|| GetCatalogOutput::builder().build());
                let glue_listing = list_glue_catalogs(&[]);
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build()
                    .unwrap();
                let get_objects = AthenaGetObjects::new(
                    mock_client!(
                        aws_sdk_athena,
                        RuleMode::MatchAny,
                        &[&athena_lookup, &athena_listing]
                    ),
                    mock_client!(
                        aws_sdk_glue,
                        RuleMode::MatchAny,
                        &[&glue_lookup, &glue_listing]
                    ),
                    rt.handle().clone(),
                    "my_work_group".to_string(),
                );

                get_objects.get_catalogs(Some(filter)).unwrap();

                assert_that!(
                    [
                        athena_lookup.num_calls(),
                        athena_listing.num_calls(),
                        glue_lookup.num_calls(),
                        glue_listing.num_calls(),
                    ],
                    each(eq(0))
                );
            }

            #[rstest]
            #[case("my\\_catalog", "my_catalog")]
            #[case("100\\%", "100%")]
            fn test_returns_a_catalog_found_in_athena(
                #[case] filter: &str,
                #[case] name: &'static str,
            ) {
                let athena = athena_has_catalog(name, name);
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[]);

                let catalogs = get_objects.get_catalogs(Some(filter));

                assert_that!(catalogs, ok(elements_are![eq(name)]));
            }

            #[test]
            fn test_does_not_look_up_glue_when_athena_has_the_catalog() {
                let athena = athena_has_catalog("my_catalog", "my_catalog");
                let glue = glue_has_catalog("my_catalog", "123456789012:my_catalog");
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                get_objects.get_catalogs(Some("my\\_catalog")).unwrap();

                assert_that!(glue.num_calls(), eq(0));
            }

            #[test]
            fn test_returns_a_catalog_found_in_glue() {
                let athena = athena_does_not_have_catalog();
                let glue = glue_has_catalog(
                    "s3tablescatalog/bucket",
                    "123456789012:s3tablescatalog/bucket",
                );
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                let catalogs = get_objects.get_catalogs(Some("s3tablescatalog/bucket"));

                assert_that!(catalogs, ok(elements_are![eq("s3tablescatalog/bucket")]));
            }

            #[test]
            fn test_returns_the_name_registered_in_athena() {
                let athena = athena_has_catalog("mycat", "MyCat");
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[]);

                let catalogs = get_objects.get_catalogs(Some("mycat"));

                assert_that!(catalogs, ok(elements_are![eq("MyCat")]));
            }

            #[test]
            fn test_returns_the_name_registered_in_glue() {
                let athena = athena_does_not_have_catalog();
                let glue = glue_has_catalog("MyCat", "123456789012:mycat");
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                let catalogs = get_objects.get_catalogs(Some("MyCat"));

                assert_that!(catalogs, ok(elements_are![eq("mycat")]));
            }

            #[test]
            fn test_returns_nothing_when_no_api_has_the_catalog() {
                let athena = athena_does_not_have_catalog();
                let glue = glue_does_not_have_catalog();
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                let catalogs = get_objects.get_catalogs(Some("my\\_catalog"));

                assert_that!(catalogs, ok(is_empty()));
            }

            #[test]
            fn test_returns_the_status_of_other_athena_errors() {
                let athena = mock!(Client::get_data_catalog).then_error(|| {
                    GetDataCatalogError::InvalidRequestException(invalid_request("bad request"))
                });
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[]);

                let result = get_objects.get_catalogs(Some("my\\_catalog"));

                assert_that!(
                    result.map_err(|e| e.to_adbc()),
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, contains_substring("get data catalog")),
                    ])
                );
            }

            mod when_the_lookup_is_denied {
                use super::*;
                use aws_sdk_glue::operation::get_catalogs::GetCatalogsError;

                #[derive(Clone, Copy)]
                enum DeniedBy {
                    Athena,
                    Glue,
                }

                fn athena_denies_the_lookup() -> Rule {
                    mock!(Client::get_data_catalog).then_error(|| {
                        GetDataCatalogError::generic(error_meta(
                            "AccessDeniedException",
                            "You are not authorized to perform: athena:GetDataCatalog on the resource.",
                        ))
                    })
                }

                /// The Athena and Glue rules for a lookup that ends in a denial.
                fn denied_lookup(denied_by: DeniedBy) -> (Vec<Rule>, Vec<Rule>) {
                    match denied_by {
                        DeniedBy::Athena => (vec![athena_denies_the_lookup()], vec![]),
                        DeniedBy::Glue => (
                            vec![athena_does_not_have_catalog()],
                            vec![glue_denies_access()],
                        ),
                    }
                }

                /// Get objects whose lookup is denied, followed by the given
                /// listing rules.
                fn offline_get_objects_after_denial(
                    denied_by: DeniedBy,
                    athena_listing: &[&Rule],
                    glue_listing: &[&Rule],
                ) -> (Runtime, AthenaGetObjects) {
                    let (athena_lookup, glue_lookup) = denied_lookup(denied_by);
                    let athena: Vec<&Rule> = athena_lookup
                        .iter()
                        .chain(athena_listing.iter().copied())
                        .collect();
                    let glue: Vec<&Rule> = glue_lookup
                        .iter()
                        .chain(glue_listing.iter().copied())
                        .collect();
                    offline_get_objects_with_glue(&athena, &glue)
                }

                #[rstest]
                #[case::by_athena(DeniedBy::Athena)]
                #[case::by_glue(DeniedBy::Glue)]
                fn test_returns_the_catalog_from_the_athena_listing(#[case] denied_by: DeniedBy) {
                    let listing = list_catalogs(&["AwsDataCatalog", "cmdb"]);
                    let (_rt, get_objects) =
                        offline_get_objects_after_denial(denied_by, &[&listing], &[]);

                    let catalogs = get_objects.get_catalogs(Some("cmdb"));

                    assert_that!(catalogs, ok(elements_are![eq("cmdb")]));
                }

                #[rstest]
                #[case::by_athena(DeniedBy::Athena)]
                #[case::by_glue(DeniedBy::Glue)]
                fn test_does_not_list_glue_catalogs_when_athena_lists_the_catalog(
                    #[case] denied_by: DeniedBy,
                ) {
                    let athena_listing = list_catalogs(&["cmdb"]);
                    let glue_listing = list_glue_catalogs(&["123456789012:cmdb"]);
                    let (_rt, get_objects) = offline_get_objects_after_denial(
                        denied_by,
                        &[&athena_listing],
                        &[&glue_listing],
                    );

                    get_objects.get_catalogs(Some("cmdb")).unwrap();

                    assert_that!(glue_listing.num_calls(), eq(0));
                }

                #[rstest]
                #[case::by_athena(DeniedBy::Athena)]
                #[case::by_glue(DeniedBy::Glue)]
                fn test_returns_the_catalog_from_the_glue_listing(#[case] denied_by: DeniedBy) {
                    let athena_listing = list_catalogs(&["AwsDataCatalog"]);
                    let glue_listing = list_glue_catalogs(&["123456789012:s3tablescatalog"]);
                    let (_rt, get_objects) = offline_get_objects_after_denial(
                        denied_by,
                        &[&athena_listing],
                        &[&glue_listing],
                    );

                    let catalogs = get_objects.get_catalogs(Some("s3tablescatalog"));

                    assert_that!(catalogs, ok(elements_are![eq("s3tablescatalog")]));
                }

                #[rstest]
                #[case::by_athena(DeniedBy::Athena)]
                #[case::by_glue(DeniedBy::Glue)]
                fn test_returns_nothing_when_no_listing_has_the_catalog(
                    #[case] denied_by: DeniedBy,
                ) {
                    let athena_listing = list_catalogs(&["AwsDataCatalog"]);
                    let glue_listing = list_glue_catalogs(&["123456789012:s3tablescatalog"]);
                    let (_rt, get_objects) = offline_get_objects_after_denial(
                        denied_by,
                        &[&athena_listing],
                        &[&glue_listing],
                    );

                    let catalogs = get_objects.get_catalogs(Some("cmdb"));

                    assert_that!(catalogs, ok(is_empty()));
                }

                #[rstest]
                #[case::by_athena(DeniedBy::Athena)]
                #[case::by_glue(DeniedBy::Glue)]
                fn test_matches_the_listing_against_the_unescaped_name(
                    #[case] denied_by: DeniedBy,
                ) {
                    let listing = list_catalogs(&["myXcatalog", "my_catalog"]);
                    let (_rt, get_objects) =
                        offline_get_objects_after_denial(denied_by, &[&listing], &[]);

                    let catalogs = get_objects.get_catalogs(Some("my\\_catalog"));

                    assert_that!(catalogs, ok(elements_are![eq("my_catalog")]));
                }

                #[rstest]
                #[case::by_athena(DeniedBy::Athena)]
                #[case::by_glue(DeniedBy::Glue)]
                fn test_fails_when_the_athena_listing_fails(#[case] denied_by: DeniedBy) {
                    let listing = mock!(Client::list_data_catalogs).then_error(|| {
                        ListDataCatalogsError::InvalidRequestException(invalid_request(
                            "bad request",
                        ))
                    });
                    let (_rt, get_objects) =
                        offline_get_objects_after_denial(denied_by, &[&listing], &[]);

                    let result = get_objects.get_catalogs(Some("cmdb"));

                    assert_that!(
                        result.map_err(|e| e.to_adbc()),
                        err(all![
                            field!(&Error.status, eq(Status::InvalidArguments)),
                            field!(Error.message, contains_substring("list data catalogs")),
                        ])
                    );
                }

                #[rstest]
                #[case::by_athena(DeniedBy::Athena)]
                #[case::by_glue(DeniedBy::Glue)]
                fn test_fails_when_the_glue_listing_fails(#[case] denied_by: DeniedBy) {
                    let athena_listing = list_catalogs(&["AwsDataCatalog"]);
                    let glue_listing = mock!(aws_sdk_glue::Client::get_catalogs).then_error(|| {
                        GetCatalogsError::InvalidInputException(
                            InvalidInputException::builder()
                                .message("bad input")
                                .meta(error_meta("InvalidInputException", "bad input"))
                                .build(),
                        )
                    });
                    let (_rt, get_objects) = offline_get_objects_after_denial(
                        denied_by,
                        &[&athena_listing],
                        &[&glue_listing],
                    );

                    let result = get_objects.get_catalogs(Some("cmdb"));

                    assert_that!(
                        result.map_err(|e| e.to_adbc()),
                        err(field!(
                            Error.message,
                            all![
                                contains_substring("list Glue catalogs"),
                                contains_substring("bad input")
                            ]
                        ))
                    );
                }

                #[test]
                #[traced_test]
                fn test_logs_a_warning_when_athena_denies_the_lookup() {
                    let listing = list_catalogs(&["cmdb"]);
                    let (_rt, get_objects) =
                        offline_get_objects_after_denial(DeniedBy::Athena, &[&listing], &[]);

                    get_objects.get_catalogs(Some("cmdb")).unwrap();

                    logs_assert(|lines| {
                        one_warning_containing(
                            lines,
                            &[
                                "could not look up Athena catalog, listing catalogs instead",
                                "not authorized to perform: athena:GetDataCatalog",
                                r#"catalog="cmdb""#,
                            ],
                        )
                    });
                }

                #[test]
                #[traced_test]
                fn test_logs_a_warning_when_glue_denies_the_lookup() {
                    let listing = list_catalogs(&["cmdb"]);
                    let (_rt, get_objects) =
                        offline_get_objects_after_denial(DeniedBy::Glue, &[&listing], &[]);

                    get_objects.get_catalogs(Some("cmdb")).unwrap();

                    logs_assert(|lines| {
                        one_warning_containing(
                            lines,
                            &[
                                "could not look up Glue catalog, listing catalogs instead",
                                "not authorized",
                                r#"catalog="cmdb""#,
                            ],
                        )
                    });
                }
            }
        }

        mod when_glue_catalogs_cannot_be_listed {
            use super::*;
            use aws_sdk_glue::operation::get_catalogs::GetCatalogsError;

            fn invalid_input() -> GetCatalogsError {
                GetCatalogsError::InvalidInputException(
                    InvalidInputException::builder()
                        .message("bad input")
                        .meta(error_meta("InvalidInputException", "bad input"))
                        .build(),
                )
            }

            #[test]
            fn test_fails_when_the_first_page_fails() {
                let athena = list_catalogs(&["AwsDataCatalog"]);
                let glue = mock!(aws_sdk_glue::Client::get_catalogs).then_error(invalid_input);
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                let result = get_objects.get_catalogs(None);

                assert_that!(
                    result.map_err(|e| e.to_adbc()),
                    err(field!(
                        Error.message,
                        all![
                            contains_substring("list Glue catalogs"),
                            contains_substring("bad input")
                        ]
                    ))
                );
            }

            #[test]
            fn test_fails_when_a_later_page_fails() {
                let athena = list_catalogs(&[]);
                let glue = mock!(aws_sdk_glue::Client::get_catalogs)
                    .sequence()
                    .output(|| glue_catalogs_page(&["1:first"], Some("page-2")))
                    .error(invalid_input)
                    .build();
                let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                let result = get_objects.get_catalogs(None);

                assert_that!(
                    result.map_err(|e| e.to_adbc()),
                    err(field!(
                        Error.message,
                        all![
                            contains_substring("list Glue catalogs"),
                            contains_substring("bad input")
                        ]
                    ))
                );
            }

            mod when_a_federation_source_cannot_be_read {
                use super::*;

                /// The error Glue returns when listing recursively reaches an S3
                /// Tables bucket the caller cannot read.
                fn federation_source_denied() -> GetCatalogsError {
                    let message = "From federation source: User: arn:aws:sts::123456789012:assumed-role/my-role/session is not authorized to perform: s3tables:GetTableBucket on resource: arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket";
                    GetCatalogsError::AccessDeniedException(
                        AccessDeniedException::builder()
                            .message(message)
                            .meta(error_meta("AccessDeniedException", message))
                            .build(),
                    )
                }

                /// The error Glue returns when listing recursively reaches an S3
                /// Tables bucket that does not exist.
                fn federation_source_not_found() -> GetCatalogsError {
                    let message = "From federation source: The specified bucket does not exist.";
                    GetCatalogsError::EntityNotFoundException(
                        EntityNotFoundException::builder()
                            .message(message)
                            .meta(error_meta("EntityNotFoundException", message))
                            .build(),
                    )
                }

                #[rstest]
                #[case::denied(federation_source_denied as fn() -> GetCatalogsError)]
                #[case::not_found(federation_source_not_found as fn() -> GetCatalogsError)]
                fn test_returns_the_athena_catalogs(#[case] error: fn() -> GetCatalogsError) {
                    let athena = list_catalogs(&["AwsDataCatalog"]);
                    let glue = mock!(aws_sdk_glue::Client::get_catalogs).then_error(error);
                    let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                    let catalogs = get_objects.get_catalogs(None);

                    assert_that!(catalogs, ok(elements_are![eq("AwsDataCatalog")]));
                }

                #[rstest]
                #[case::denied(federation_source_denied as fn() -> GetCatalogsError)]
                #[case::not_found(federation_source_not_found as fn() -> GetCatalogsError)]
                fn test_returns_the_glue_catalogs_listed_before_the_failed_page(
                    #[case] error: fn() -> GetCatalogsError,
                ) {
                    let athena = list_catalogs(&[]);
                    let glue = mock!(aws_sdk_glue::Client::get_catalogs)
                        .sequence()
                        .output(|| glue_catalogs_page(&["1:first"], Some("page-2")))
                        .error(error)
                        .build();
                    let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                    let catalogs = get_objects.get_catalogs(None);

                    assert_that!(catalogs, ok(elements_are![eq("first")]));
                }

                fn list_catalogs_with_glue_failing(error: fn() -> GetCatalogsError) {
                    let athena = list_catalogs(&[]);
                    let glue = mock!(aws_sdk_glue::Client::get_catalogs).then_error(error);
                    let (_rt, get_objects) = offline_get_objects_with_glue(&[&athena], &[&glue]);

                    get_objects.get_catalogs(None).unwrap();
                }

                #[test]
                #[traced_test]
                fn test_logs_a_warning_when_access_is_denied() {
                    list_catalogs_with_glue_failing(federation_source_denied);

                    logs_assert(|lines| {
                        one_warning_containing(
                            lines,
                            &[
                                "could not list all Glue catalogs, some catalogs may be missing",
                                "not authorized to perform: s3tables:GetTableBucket",
                            ],
                        )
                    });
                }

                #[test]
                #[traced_test]
                fn test_logs_a_warning_when_the_source_does_not_exist() {
                    list_catalogs_with_glue_failing(federation_source_not_found);

                    logs_assert(|lines| {
                        one_warning_containing(
                            lines,
                            &[
                                "could not list all Glue catalogs, some catalogs may be missing",
                                "The specified bucket does not exist",
                            ],
                        )
                    });
                }
            }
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
            #[case("a_b", &["a.b"])]
            fn test_returns_catalogs_matching_the_like_pattern(
                #[case] pattern: &str,
                #[case] expected: &[&str],
            ) {
                let rule = list_catalogs(CATALOGS);
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let catalogs = get_objects.get_catalogs(Some(pattern));

                assert_that!(catalogs, ok(eq(expected)));
            }

            #[rstest]
            #[case("awsdata%")]
            #[case("AWS%")]
            #[case("%datacatalog")]
            fn test_matches_the_default_catalog_ignoring_case(#[case] pattern: &str) {
                let rule = list_catalogs(&["AwsDataCatalog", "other"]);
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let catalogs = get_objects.get_catalogs(Some(pattern));

                assert_that!(catalogs, ok(elements_are![eq("AwsDataCatalog")]));
            }

            #[test]
            fn test_matches_other_catalogs_case_sensitively() {
                let rule = list_catalogs(&["MyCatalog"]);
                let (_rt, get_objects) = offline_get_objects(&[&rule]);

                let catalogs = get_objects.get_catalogs(Some("my%"));

                assert_that!(catalogs, ok(is_empty()));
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
        fn test_lists_databases_in_the_work_group() {
            let rule = mock!(Client::list_databases)
                .match_requests(|request| request.work_group() == Some("my_work_group"))
                .then_output(|| databases_page(&[], None));
            let (_rt, get_objects) = offline_get_objects(&[&rule]);

            get_objects.get_db_schemas("AwsDataCatalog", None).unwrap();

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

        mod when_the_filter_has_no_wildcards {
            use super::*;
            use aws_sdk_athena::operation::get_data_catalog::GetDataCatalogOutput;
            use aws_sdk_athena::operation::get_database::{GetDatabaseError, GetDatabaseOutput};
            use aws_sdk_athena::types::{DataCatalog, DataCatalogType, Database};

            fn athena_resolves_catalog(name: &'static str, kind: DataCatalogType) -> Rule {
                mock!(Client::get_data_catalog).then_output(move || {
                    GetDataCatalogOutput::builder()
                        .data_catalog(
                            DataCatalog::builder()
                                .name(name)
                                .r#type(kind.clone())
                                .build()
                                .unwrap(),
                        )
                        .build()
                })
            }

            /// Offline get objects for a call that resolved `my_catalog` as a
            /// Glue catalog first.
            fn offline_get_objects_in_glue_catalog(rules: &[&Rule]) -> (Runtime, AthenaGetObjects) {
                let resolve = athena_resolves_catalog("my_catalog", DataCatalogType::Glue);
                let mut athena_rules = vec![&resolve];
                athena_rules.extend_from_slice(rules);
                let (rt, get_objects) = offline_get_objects(&athena_rules);
                get_objects.get_catalogs(Some("my\\_catalog")).unwrap();
                (rt, get_objects)
            }

            fn athena_has_database(registered: &'static str) -> Rule {
                mock!(Client::get_database).then_output(move || {
                    GetDatabaseOutput::builder()
                        .database(Database::builder().name(registered).build().unwrap())
                        .build()
                })
            }

            fn athena_fails_the_lookup(error: fn() -> GetDatabaseError) -> Rule {
                mock!(Client::get_database).then_error(error)
            }

            fn database_not_found() -> GetDatabaseError {
                let message = "Database sales not found. (Service: AmazonDataCatalog; \
                     Status Code: 400; Error Code: EntityNotFoundException)";
                GetDatabaseError::MetadataException(
                    MetadataException::builder()
                        .message(message)
                        .meta(error_meta("MetadataException", message))
                        .build(),
                )
            }

            fn access_denied() -> GetDatabaseError {
                GetDatabaseError::generic(error_meta(
                    "AccessDeniedException",
                    "You are not authorized to perform: athena:GetDatabase on the resource.",
                ))
            }

            fn refused_by_glue() -> GetDatabaseError {
                let message = "User: arn:aws:sts::123456789012:assumed-role/r/s is not \
                     authorized to perform: glue:GetDatabase on resource: \
                     arn:aws:glue:us-east-2:123456789012:catalog with an explicit deny in an \
                     identity-based policy (Service: AmazonDataCatalog; Status Code: 400; \
                     Error Code: AccessDeniedException; Request ID: r; Proxy: null)";
                GetDatabaseError::MetadataException(
                    MetadataException::builder()
                        .message(message)
                        .meta(error_meta("MetadataException", message))
                        .build(),
                )
            }

            #[test]
            fn test_looks_up_the_database_in_the_catalog() {
                let rule = mock!(Client::get_database)
                    .match_requests(|request| {
                        request.catalog_name() == Some("my_catalog")
                            && request.database_name() == Some("sales")
                            && request.work_group() == Some("my_work_group")
                    })
                    .then_output(|| GetDatabaseOutput::builder().build());
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                get_objects
                    .get_db_schemas("my_catalog", Some("sales"))
                    .unwrap();

                assert_that!(rule.num_calls(), eq(1));
            }

            #[test]
            fn test_does_not_list_databases() {
                let lookup = athena_has_database("sales");
                let listing = list_databases(&["sales"]);
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&lookup, &listing]);

                get_objects
                    .get_db_schemas("my_catalog", Some("sales"))
                    .unwrap();

                assert_that!(listing.num_calls(), eq(0));
            }

            #[test]
            fn test_returns_the_name_registered_in_athena() {
                let rule = athena_has_database("sales");
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                let databases = get_objects.get_db_schemas("my_catalog", Some("SALES"));

                assert_that!(databases, ok(elements_are![eq("sales")]));
            }

            #[test]
            fn test_looks_up_the_unescaped_name() {
                let rule = mock!(Client::get_database)
                    .match_requests(|request| request.database_name() == Some("my_db"))
                    .then_output(|| GetDatabaseOutput::builder().build());
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                get_objects
                    .get_db_schemas("my_catalog", Some("my\\_db"))
                    .unwrap();

                assert_that!(rule.num_calls(), eq(1));
            }

            #[test]
            fn test_returns_nothing_for_an_empty_filter() {
                let rule = athena_has_database("sales");
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                let databases = get_objects.get_db_schemas("my_catalog", Some(""));

                assert_that!(databases, ok(is_empty()));
                assert_that!(rule.num_calls(), eq(0));
            }

            #[test]
            fn test_returns_nothing_when_the_database_does_not_exist() {
                let rule = athena_fails_the_lookup(database_not_found);
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                let databases = get_objects.get_db_schemas("my_catalog", Some("sales"));

                assert_that!(databases, ok(is_empty()));
            }

            #[test]
            #[traced_test]
            fn test_does_not_log_a_warning_when_the_database_does_not_exist() {
                let rule = athena_fails_the_lookup(database_not_found);
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                get_objects
                    .get_db_schemas("my_catalog", Some("sales"))
                    .unwrap();

                logs_assert(no_warnings);
            }

            #[test]
            fn test_skips_catalogs_whose_database_cannot_be_read() {
                let rule = athena_fails_the_lookup(|| {
                    GetDatabaseError::MetadataException(metadata_exception())
                });
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                let databases = get_objects.get_db_schemas("my_catalog", Some("sales"));

                assert_that!(databases, ok(is_empty()));
            }

            #[test]
            #[traced_test]
            fn test_logs_a_warning_when_the_database_cannot_be_read() {
                let rule = athena_fails_the_lookup(|| {
                    GetDatabaseError::MetadataException(metadata_exception())
                });
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                get_objects
                    .get_db_schemas("my_catalog", Some("sales"))
                    .unwrap();

                logs_assert(|lines| {
                    one_warning_containing(
                        lines,
                        &[
                            "could not get database, skipping catalog",
                            "database not accessible",
                            r#"catalog="my_catalog""#,
                        ],
                    )
                });
            }

            #[test]
            fn test_returns_the_status_of_a_failed_request() {
                let rule = athena_fails_the_lookup(|| {
                    GetDatabaseError::InvalidRequestException(invalid_request(
                        "Cannot find catalog my_catalog.",
                    ))
                });
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&rule]);

                let result = get_objects.get_db_schemas("my_catalog", Some("sales"));

                assert_that!(
                    result.map_err(|e| e.to_adbc()),
                    err(all![
                        field!(&Error.status, eq(Status::InvalidArguments)),
                        field!(Error.message, contains_substring("get database")),
                    ])
                );
            }

            #[test]
            fn test_looks_up_a_name_as_long_as_get_database_accepts() {
                let name = name_of_length(128);
                let lookup = athena_has_database("registered");
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&lookup]);

                get_objects
                    .get_db_schemas("my_catalog", Some(&name))
                    .unwrap();

                assert_that!(lookup.num_calls(), eq(1));
            }

            #[test]
            fn test_lists_databases_for_a_name_longer_than_get_database_accepts() {
                let name = name_of_length(129);
                let listed = name.clone();
                let listing = mock!(Client::list_databases)
                    .then_output(move || databases_page(&[&listed], None));
                let (_rt, get_objects) = offline_get_objects_in_glue_catalog(&[&listing]);

                let databases = get_objects.get_db_schemas("my_catalog", Some(&name));

                assert_that!(databases, ok(elements_are![eq(&name)]));
            }

            mod when_the_lookup_is_denied {
                use super::*;

                fn offline_get_objects_after_denial(
                    denial: fn() -> GetDatabaseError,
                    listing: &Rule,
                ) -> (Runtime, AthenaGetObjects) {
                    let lookup = athena_fails_the_lookup(denial);
                    offline_get_objects_in_glue_catalog(&[&lookup, listing])
                }

                #[rstest]
                #[case::by_athena(access_denied)]
                #[case::by_glue(refused_by_glue)]
                fn test_returns_the_database_from_the_listing(
                    #[case] denial: fn() -> GetDatabaseError,
                ) {
                    let listing = list_databases(&["default", "sales"]);
                    let (_rt, get_objects) = offline_get_objects_after_denial(denial, &listing);

                    let databases = get_objects.get_db_schemas("my_catalog", Some("sales"));

                    assert_that!(databases, ok(elements_are![eq("sales")]));
                }

                #[rstest]
                #[case::by_athena(access_denied)]
                #[case::by_glue(refused_by_glue)]
                fn test_returns_nothing_when_the_listing_does_not_have_the_database(
                    #[case] denial: fn() -> GetDatabaseError,
                ) {
                    let listing = list_databases(&["default"]);
                    let (_rt, get_objects) = offline_get_objects_after_denial(denial, &listing);

                    let databases = get_objects.get_db_schemas("my_catalog", Some("sales"));

                    assert_that!(databases, ok(is_empty()));
                }

                #[rstest]
                #[case::by_athena(access_denied)]
                #[case::by_glue(refused_by_glue)]
                fn test_matches_the_listing_case_sensitively(
                    #[case] denial: fn() -> GetDatabaseError,
                ) {
                    let listing = list_databases(&["sales"]);
                    let (_rt, get_objects) = offline_get_objects_after_denial(denial, &listing);

                    let databases = get_objects.get_db_schemas("my_catalog", Some("SALES"));

                    assert_that!(databases, ok(is_empty()));
                }

                #[rstest]
                #[case::by_athena(access_denied)]
                #[case::by_glue(refused_by_glue)]
                fn test_matches_the_listing_against_the_unescaped_name(
                    #[case] denial: fn() -> GetDatabaseError,
                ) {
                    let listing = list_databases(&["my_db", "myxdb"]);
                    let (_rt, get_objects) = offline_get_objects_after_denial(denial, &listing);

                    let databases = get_objects.get_db_schemas("my_catalog", Some("my\\_db"));

                    assert_that!(databases, ok(elements_are![eq("my_db")]));
                }

                #[traced_test]
                #[rstest]
                #[case::by_athena(access_denied, "not authorized to perform: athena:GetDatabase")]
                #[case::by_glue(refused_by_glue, "not authorized to perform: glue:GetDatabase")]
                fn test_logs_a_warning(
                    #[case] denial: fn() -> GetDatabaseError,
                    #[case] reason: &str,
                ) {
                    let listing = list_databases(&["sales"]);
                    let (_rt, get_objects) = offline_get_objects_after_denial(denial, &listing);

                    get_objects
                        .get_db_schemas("my_catalog", Some("sales"))
                        .unwrap();

                    logs_assert(|lines| {
                        one_warning_containing(
                            lines,
                            &[
                                "could not look up database, listing databases instead",
                                reason,
                                r#"catalog="my_catalog""#,
                                r#"database="sales""#,
                            ],
                        )
                    });
                }
            }

            mod by_how_the_catalog_was_resolved {
                use super::*;

                #[derive(Debug)]
                enum Resolved {
                    ListedAs(DataCatalogType),
                    LookedUpAs(DataCatalogType),
                    ListedByGlue,
                    TheDefault,
                    NotResolved,
                }

                /// Offline get objects that resolved `catalog` as described,
                /// then serves `databases` for it.
                fn offline_get_objects_after(
                    resolved: &Resolved,
                    databases: &Rule,
                ) -> (Runtime, AthenaGetObjects, &'static str) {
                    let catalog = match resolved {
                        Resolved::ListedByGlue => "s3tablescatalog/bucket",
                        Resolved::TheDefault => "AwsDataCatalog",
                        _ => "cat",
                    };
                    let (athena, glue, filter): (Vec<Rule>, Vec<Rule>, Option<Option<&str>>) =
                        match resolved {
                            Resolved::ListedAs(kind) => {
                                let kind = kind.clone();
                                let listing =
                                    mock!(Client::list_data_catalogs).then_output(move || {
                                        ListDataCatalogsOutput::builder()
                                            .data_catalogs_summary(
                                                DataCatalogSummary::builder()
                                                    .catalog_name("cat")
                                                    .r#type(kind.clone())
                                                    .build(),
                                            )
                                            .build()
                                    });
                                (vec![listing], vec![list_glue_catalogs(&[])], Some(None))
                            }
                            Resolved::LookedUpAs(kind) => (
                                vec![athena_resolves_catalog("cat", kind.clone())],
                                vec![],
                                Some(Some("cat")),
                            ),
                            Resolved::ListedByGlue => (
                                vec![list_catalogs(&[])],
                                vec![list_glue_catalogs(&["123456789012:s3tablescatalog/bucket"])],
                                Some(None),
                            ),
                            Resolved::TheDefault => (vec![], vec![], Some(Some("AwsDataCatalog"))),
                            Resolved::NotResolved => (vec![], vec![], None),
                        };
                    let mut athena_rules: Vec<&Rule> = athena.iter().collect();
                    athena_rules.push(databases);
                    let glue_rules: Vec<&Rule> = glue.iter().collect();
                    let (rt, get_objects) =
                        offline_get_objects_with_glue(&athena_rules, &glue_rules);
                    if let Some(filter) = filter {
                        get_objects.get_catalogs(filter).unwrap();
                    }
                    (rt, get_objects, catalog)
                }

                #[rstest]
                #[case::listed_as_glue(Resolved::ListedAs(DataCatalogType::Glue))]
                #[case::looked_up_as_glue(Resolved::LookedUpAs(DataCatalogType::Glue))]
                #[case::listed_by_glue(Resolved::ListedByGlue)]
                #[case::the_default(Resolved::TheDefault)]
                fn test_looks_up_the_database_in_a_glue_backed_catalog(#[case] resolved: Resolved) {
                    let lookup = athena_has_database("sales");
                    let (_rt, get_objects, catalog) = offline_get_objects_after(&resolved, &lookup);

                    get_objects.get_db_schemas(catalog, Some("sales")).unwrap();

                    assert_that!(lookup.num_calls(), eq(1));
                }

                #[rstest]
                #[case::listed_as_lambda(Resolved::ListedAs(DataCatalogType::Lambda))]
                #[case::listed_as_hive(Resolved::ListedAs(DataCatalogType::Hive))]
                #[case::listed_as_federated(Resolved::ListedAs(DataCatalogType::Federated))]
                #[case::looked_up_as_lambda(Resolved::LookedUpAs(DataCatalogType::Lambda))]
                #[case::not_resolved(Resolved::NotResolved)]
                fn test_lists_the_databases_of_any_other_catalog(#[case] resolved: Resolved) {
                    let listing = list_databases(&["rds", "s3"]);
                    let (_rt, get_objects, catalog) =
                        offline_get_objects_after(&resolved, &listing);

                    let databases = get_objects.get_db_schemas(catalog, Some("rds"));

                    assert_that!(databases, ok(elements_are![eq("rds")]));
                }

                #[test]
                fn test_returns_nothing_for_a_database_a_lambda_backed_catalog_does_not_list() {
                    let listing = list_databases(&["rds", "s3"]);
                    let (_rt, get_objects, catalog) = offline_get_objects_after(
                        &Resolved::ListedAs(DataCatalogType::Lambda),
                        &listing,
                    );

                    let databases =
                        get_objects.get_db_schemas(catalog, Some("thiscatalogdoesnotexist"));

                    assert_that!(databases, ok(is_empty()));
                }
            }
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

        mod when_the_database_name_is_longer_than_athena_accepts {
            use super::*;

            #[test]
            fn test_lists_the_tables_for_a_name_filter() {
                let listing =
                    list_tables(vec![table("orders", None, &[]), table("other", None, &[])]);
                let (_rt, get_objects) = offline_get_objects(&[&listing]);

                let tables = get_objects.get_tables(
                    "AwsDataCatalog",
                    &name_of_length(129),
                    Some("orders"),
                    None,
                );

                assert_that!(
                    tables,
                    ok(elements_are![field!(TableInfo.table_name, eq("orders"))])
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
            fn test_gets_a_name_as_long_as_get_table_metadata_accepts() {
                let name = name_of_length(128);
                let lookup = get_table(table(&name, None, &[]));
                let (_rt, get_objects) = offline_get_objects(&[&lookup]);

                get_objects
                    .get_tables("AwsDataCatalog", "default", Some(&name), None)
                    .unwrap();

                assert_that!(lookup.num_calls(), eq(1));
            }

            #[test]
            fn test_lists_tables_for_a_name_longer_than_get_table_metadata_accepts() {
                let name = name_of_length(129);
                let listing = list_tables(vec![table(&name, None, &[]), table("other", None, &[])]);
                let (_rt, get_objects) = offline_get_objects(&[&listing]);

                let tables = get_objects.get_tables("AwsDataCatalog", "default", Some(&name), None);

                assert_that!(
                    tables,
                    ok(elements_are![field!(TableInfo.table_name, eq(&name))])
                );
            }

            fn refused_by_glue() -> GetTableMetadataError {
                let message = "User: arn:aws:sts::123456789012:assumed-role/r/s is not \
                     authorized to perform: glue:GetTable on resource: \
                     arn:aws:glue:us-east-2:123456789012:catalog with an explicit deny in an \
                     identity-based policy (Service: AmazonDataCatalog; Status Code: 400; \
                     Error Code: AccessDeniedException; Request ID: r; Proxy: null)";
                GetTableMetadataError::MetadataException(
                    MetadataException::builder()
                        .message(message)
                        .meta(error_meta("MetadataException", message))
                        .build(),
                )
            }

            #[test]
            fn test_returns_nothing_when_glue_refuses_the_lookup() {
                let lookup = mock!(Client::get_table_metadata).then_error(refused_by_glue);
                let (_rt, get_objects) = offline_get_objects(&[&lookup]);

                let tables =
                    get_objects.get_tables("AwsDataCatalog", "default", Some("orders"), None);

                assert_that!(tables, ok(is_empty()));
            }

            #[test]
            #[traced_test]
            fn test_logs_a_warning_when_glue_refuses_the_lookup() {
                let lookup = mock!(Client::get_table_metadata).then_error(refused_by_glue);
                let (_rt, get_objects) = offline_get_objects(&[&lookup]);

                get_objects
                    .get_tables("my_catalog", "my_db", Some("orders"), None)
                    .unwrap();

                logs_assert(|lines| {
                    one_warning_containing(
                        lines,
                        &[
                            "could not get table metadata, leaving the table out",
                            "not authorized to perform: glue:GetTable",
                            r#"catalog="my_catalog""#,
                            r#"db_schema="my_db""#,
                            r#"table="orders""#,
                        ],
                    )
                });
            }

            #[test]
            fn test_fails_instead_of_listing_when_athena_refuses_the_lookup() {
                let lookup = mock!(Client::get_table_metadata).then_error(|| {
                    GetTableMetadataError::generic(error_meta(
                        "AccessDeniedException",
                        "You are not authorized to perform: athena:GetTableMetadata on the resource.",
                    ))
                });
                let listing = list_tables(vec![table("orders", None, &[])]);
                let (_rt, get_objects) = offline_get_objects(&[&lookup, &listing]);

                let result =
                    get_objects.get_tables("AwsDataCatalog", "default", Some("orders"), None);

                assert_that!(
                    result.map_err(|e| e.to_adbc()),
                    err(all![
                        field!(&Error.status, eq(Status::Unauthorized)),
                        field!(Error.message, contains_substring("get table metadata")),
                    ])
                );
                assert_that!(listing.num_calls(), eq(0));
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
