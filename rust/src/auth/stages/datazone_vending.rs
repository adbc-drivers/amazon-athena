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

use crate::auth::pipeline::AuthStage;
use adbc_core::error::Result;
use aws_config::SdkConfig;
use aws_credential_types::Credentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{self, ProvideCredentials, SharedCredentialsProvider, future};
use aws_sdk_datazone::Client;
use aws_sdk_datazone::config::{IdentityCache, Region};
use aws_sdk_datazone::operation::get_connection::GetConnectionOutput;
use aws_sdk_datazone::types::{ConnectionSummary, ConnectionType};
use std::time::SystemTime;

/// Turns the caller's signing credentials into a provider of the credentials
/// of one of a SageMaker Unified Studio project's Athena connections.
pub(crate) struct DataZoneVending<'a> {
    pub(crate) base: &'a SdkConfig,
    pub(crate) domain_id: &'a str,
    pub(crate) project_id: &'a str,
    pub(crate) domain_region: Option<&'a str>,
    pub(crate) endpoint: Option<&'a str>,
    pub(crate) work_group: &'a str,
}

impl AuthStage<SharedCredentialsProvider> for DataZoneVending<'_> {
    type Out = SharedCredentialsProvider;

    fn run(&self, signing: SharedCredentialsProvider) -> Result<SharedCredentialsProvider> {
        Ok(SharedCredentialsProvider::new(
            self.connection_credentials(signing),
        ))
    }
}

impl DataZoneVending<'_> {
    fn connection_credentials(&self, signing: SharedCredentialsProvider) -> ConnectionCredentials {
        let mut datazone_config = aws_sdk_datazone::config::Builder::from(self.base)
            .identity_cache(IdentityCache::no_cache());
        if let Some(region) = self.domain_region {
            datazone_config = datazone_config.region(Region::new(region.to_string()));
        }
        if let Some(endpoint) = self.endpoint {
            datazone_config = datazone_config.endpoint_url(endpoint);
        }
        ConnectionCredentials {
            signing,
            datazone_config,
            domain_id: self.domain_id.to_string(),
            project_id: self.project_id.to_string(),
            work_group: self.work_group.to_string(),
        }
    }
}

#[derive(Debug)]
struct ConnectionCredentials {
    signing: SharedCredentialsProvider,
    datazone_config: aws_sdk_datazone::config::Builder,
    domain_id: String,
    project_id: String,
    work_group: String,
}

impl ProvideCredentials for ConnectionCredentials {
    fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        future::ProvideCredentials::new(self.load())
    }
}

impl ConnectionCredentials {
    async fn load(&self) -> provider::Result {
        let signing = self.signing.provide_credentials().await?;
        let client = Client::from_conf(
            self.datazone_config
                .clone()
                .credentials_provider(signing)
                .build(),
        );

        let connections = client
            .list_connections()
            .domain_identifier(&self.domain_id)
            .project_identifier(&self.project_id)
            .r#type(ConnectionType::Athena)
            .into_paginator()
            .items()
            .send()
            .try_collect()
            .await
            .map_err(CredentialsError::provider_error)?;

        let connection_id = self.select(&connections)?;

        let connection = client
            .get_connection()
            .domain_identifier(&self.domain_id)
            .identifier(connection_id)
            .with_secret(true)
            .send()
            .await
            .map_err(CredentialsError::provider_error)?;

        credentials(connection)
    }

    fn select<'c>(
        &self,
        connections: &'c [ConnectionSummary],
    ) -> std::result::Result<&'c str, CredentialsError> {
        match connections {
            [] => Err(CredentialsError::invalid_configuration(format!(
                "no Athena connections found in domain {:?}, project {:?}",
                self.domain_id, self.project_id
            ))),
            [only] => Ok(only.connection_id()),
            several => {
                let matching: Vec<&ConnectionSummary> = several
                    .iter()
                    .filter(|connection| {
                        work_group_of(connection) == Some(self.work_group.as_str())
                    })
                    .collect();
                match matching.as_slice() {
                    [] => Err(CredentialsError::invalid_configuration(format!(
                        "project {:?} has {} Athena connections and none uses work group {:?}",
                        self.project_id,
                        several.len(),
                        self.work_group
                    ))),
                    [one] => Ok(one.connection_id()),
                    _ => Err(CredentialsError::invalid_configuration(format!(
                        "project {:?} has {} Athena connections that use work group {:?}; \
                         athena.work_group must match the work group of exactly one connection",
                        self.project_id,
                        matching.len(),
                        self.work_group
                    ))),
                }
            }
        }
    }
}

fn work_group_of(connection: &ConnectionSummary) -> Option<&str> {
    connection
        .props()?
        .as_athena_properties()
        .ok()?
        .workgroup_name()
}

fn credentials(connection: GetConnectionOutput) -> provider::Result {
    let name = connection.name;
    if connection.r#type != ConnectionType::Athena {
        return Err(CredentialsError::provider_error(format!(
            "connection {name:?} is of type {:?}, not ATHENA",
            connection.r#type.as_str()
        )));
    }
    let Some(issued) = connection.connection_credentials else {
        return Err(CredentialsError::provider_error(format!(
            "connection {name:?} returned no credentials"
        )));
    };
    let (access_key_id, secret_access_key) = match (issued.access_key_id, issued.secret_access_key)
    {
        (Some(access_key_id), Some(secret_access_key))
            if !access_key_id.is_empty() && !secret_access_key.is_empty() =>
        {
            (access_key_id, secret_access_key)
        }
        _ => {
            return Err(CredentialsError::provider_error(format!(
                "connection {name:?} returned credentials without an access key"
            )));
        }
    };
    let expiry = issued
        .expiration
        .map(SystemTime::try_from)
        .transpose()
        .map_err(|e| {
            CredentialsError::provider_error(format!(
                "connection {name:?} returned an unusable expiration: {e}"
            ))
        })?;
    Ok(Credentials::new(
        access_key_id,
        secret_access_key,
        issued.session_token,
        expiry,
        "DataZoneConnection",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use aws_config::BehaviorVersion;
    use aws_credential_types::credential_fn::provide_credentials_fn;
    use aws_sdk_datazone::operation::list_connections::ListConnectionsOutput;
    use aws_sdk_datazone::types::{
        AthenaPropertiesOutput, ConnectionCredentials as Issued, ConnectionPropertiesOutput,
    };
    use aws_smithy_mocks::{
        MockResponseInterceptor, Rule, RuleMode, create_mock_http_client, mock,
    };
    use aws_smithy_runtime_api::http::Response as HttpResponse;
    use aws_smithy_types::DateTime;
    use aws_smithy_types::error::display::DisplayErrorContext;
    use googletest::prelude::*;
    use rstest::*;
    use std::error::Error as _;
    use std::time::{Duration, UNIX_EPOCH};

    #[derive(Clone, Copy)]
    struct Connection {
        id: &'static str,
        name: &'static str,
        work_group: Option<&'static str>,
    }

    const PRIMARY: Connection = Connection {
        id: "c-primary",
        name: "primary",
        work_group: Some("primary"),
    };
    const STUDIO_DEFAULT: Connection = Connection {
        id: "c-default",
        name: "default.sql",
        work_group: Some("sagemaker-studio-workgroup-prj_test"),
    };
    const ANALYTICS: Connection = Connection {
        id: "c-analytics",
        name: "analytics.sql",
        work_group: Some("analytics"),
    };
    const REPORTING: Connection = Connection {
        id: "c-reporting",
        name: "reporting.sql",
        work_group: Some("reporting"),
    };

    fn build_summary(connection: &Connection) -> ConnectionSummary {
        let mut summary = ConnectionSummary::builder()
            .connection_id(connection.id)
            .domain_id("dzd_test")
            .domain_unit_id("unit")
            .name(connection.name)
            .set_physical_endpoints(Some(vec![]))
            .r#type(ConnectionType::Athena);
        if let Some(work_group) = connection.work_group {
            summary = summary.props(ConnectionPropertiesOutput::AthenaProperties(
                AthenaPropertiesOutput::builder()
                    .workgroup_name(work_group)
                    .build(),
            ));
        }
        summary.build().expect("a connection summary")
    }

    fn build_page(connections: &[Connection], next_token: Option<&str>) -> ListConnectionsOutput {
        ListConnectionsOutput::builder()
            .set_items(Some(connections.iter().map(build_summary).collect()))
            .set_next_token(next_token.map(String::from))
            .build()
            .expect("a connections page")
    }

    /// Answers the project's ATHENA `ListConnections` with one page.
    fn list_rule(connections: &[Connection]) -> Rule {
        let page = build_page(connections, None);
        mock!(Client::list_connections)
            .match_requests(|request| {
                request.domain_identifier() == Some("dzd_test")
                    && request.project_identifier() == Some("prj_test")
                    && request.r#type() == Some(&ConnectionType::Athena)
            })
            .then_output(move || page.clone())
    }

    /// What every `GetConnection` answers.
    #[derive(Clone, Copy)]
    enum Answer {
        /// An ATHENA connection whose credentials have the access key id
        /// `AKIDPROJECT-<connection id>`.
        Credentials,
        WithoutCredentials,
        WithEmptyAccessKey,
        WithEmptySecret,
        OfType(&'static str),
    }

    fn get_rule(answer: Answer) -> Rule {
        mock!(Client::get_connection)
            .match_requests(|request| {
                request.domain_identifier() == Some("dzd_test")
                    && request.with_secret() == Some(true)
            })
            .then_compute_output(move |request| {
                let id = request.identifier().unwrap_or_default();
                let output = GetConnectionOutput::builder()
                    .connection_id(id)
                    .domain_id("dzd_test")
                    .domain_unit_id("unit")
                    .name("primary")
                    .set_physical_endpoints(Some(vec![]));
                let issued = Issued::builder()
                    .secret_access_key("project-secret")
                    .session_token("project-token")
                    .expiration(DateTime::from_secs(1_794_571_200));
                match answer {
                    Answer::Credentials => output
                        .r#type(ConnectionType::Athena)
                        .connection_credentials(
                            issued.access_key_id(format!("AKIDPROJECT-{id}")).build(),
                        ),
                    Answer::WithoutCredentials => output.r#type(ConnectionType::Athena),
                    Answer::WithEmptyAccessKey => output
                        .r#type(ConnectionType::Athena)
                        .connection_credentials(issued.access_key_id("").build()),
                    Answer::WithEmptySecret => output
                        .r#type(ConnectionType::Athena)
                        .connection_credentials(
                            issued
                                .access_key_id(format!("AKIDPROJECT-{id}"))
                                .secret_access_key("")
                                .build(),
                        ),
                    Answer::OfType(other) => output
                        .r#type(ConnectionType::from(other))
                        .connection_credentials(issued.access_key_id("AKIDOTHER").build()),
                }
                .build()
                .expect("a connection")
            })
    }

    fn build_caller() -> SharedCredentialsProvider {
        SharedCredentialsProvider::new(Credentials::new(
            "AKIDCALLER",
            "caller-secret",
            None,
            None,
            "test",
        ))
    }

    /// The provider `DataZoneVending` returns, with a DataZone client whose
    /// calls `rules` answer.
    fn build_mocked(
        signing: SharedCredentialsProvider,
        rules: &[&Rule],
        work_group: &str,
    ) -> ConnectionCredentials {
        let mut interceptor = MockResponseInterceptor::new().rule_mode(RuleMode::MatchAny);
        for rule in rules {
            interceptor = interceptor.with_rule(rule);
        }
        ConnectionCredentials {
            signing,
            datazone_config: aws_sdk_datazone::config::Builder::new()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .identity_cache(IdentityCache::no_cache())
                .http_client(create_mock_http_client())
                .interceptor(interceptor),
            domain_id: "dzd_test".to_string(),
            project_id: "prj_test".to_string(),
            work_group: work_group.to_string(),
        }
    }

    async fn provide(rules: &[&Rule], work_group: &str) -> provider::Result {
        build_mocked(build_caller(), rules, work_group)
            .provide_credentials()
            .await
    }

    async fn selected_key(rules: &[&Rule], work_group: &str) -> String {
        provide(rules, work_group)
            .await
            .unwrap_or_else(|e| panic!("provide_credentials failed: {}", DisplayErrorContext(e)))
            .access_key_id()
            .to_string()
    }

    fn message(error: &CredentialsError) -> String {
        error.source().map(ToString::to_string).unwrap_or_default()
    }

    fn kind_of(error: &CredentialsError) -> &'static str {
        match error {
            CredentialsError::InvalidConfiguration(_) => "invalid_configuration",
            CredentialsError::ProviderError(_) => "provider_error",
            _ => "other",
        }
    }

    mod selecting_a_connection {
        use super::*;

        const ANALYTICS_COPY: Connection = Connection {
            id: "c-analytics-2",
            name: "analytics-2.sql",
            work_group: Some("analytics"),
        };
        const NAMED_PRIMARY_WITHOUT_WORK_GROUP: Connection = Connection {
            id: "c-unscoped",
            name: "primary",
            work_group: None,
        };

        #[rstest]
        #[case::none(
            &[],
            "primary",
            Err("no Athena connections found in domain \"dzd_test\", project \"prj_test\"")
        )]
        #[case::only_whatever_its_work_group(&[ANALYTICS], "primary", Ok("AKIDPROJECT-c-analytics"))]
        #[case::only_without_a_work_group(
            &[NAMED_PRIMARY_WITHOUT_WORK_GROUP],
            "analytics",
            Ok("AKIDPROJECT-c-unscoped")
        )]
        #[case::the_studio_default(
            &[PRIMARY, STUDIO_DEFAULT, ANALYTICS],
            "sagemaker-studio-workgroup-prj_test",
            Ok("AKIDPROJECT-c-default")
        )]
        #[case::another_work_group(
            &[PRIMARY, STUDIO_DEFAULT, ANALYTICS],
            "analytics",
            Ok("AKIDPROJECT-c-analytics")
        )]
        #[case::no_match(
            &[ANALYTICS, REPORTING],
            "primary",
            Err("project \"prj_test\" has 2 Athena connections and none uses work group \
                 \"primary\"")
        )]
        #[case::case_sensitive(
            &[ANALYTICS, REPORTING],
            "Analytics",
            Err("project \"prj_test\" has 2 Athena connections and none uses work group \
                 \"Analytics\"")
        )]
        #[case::not_by_name(
            &[NAMED_PRIMARY_WITHOUT_WORK_GROUP, ANALYTICS],
            "primary",
            Err("project \"prj_test\" has 2 Athena connections and none uses work group \
                 \"primary\"")
        )]
        #[case::several_matches(
            &[ANALYTICS, REPORTING, ANALYTICS_COPY],
            "analytics",
            Err("project \"prj_test\" has 2 Athena connections that use work group \
                 \"analytics\"; athena.work_group must match the work group of exactly one \
                 connection")
        )]
        #[tokio::test]
        async fn test_selects_the_connection_by_work_group(
            #[case] connections: &[Connection],
            #[case] work_group: &str,
            #[case] expected: std::result::Result<&str, &str>,
        ) {
            let result = provide(
                &[&list_rule(connections), &get_rule(Answer::Credentials)],
                work_group,
            )
            .await;

            assert_that!(
                result
                    .map(|credentials| credentials.access_key_id().to_string())
                    .map_err(|e| (kind_of(&e), message(&e))),
                eq(&expected
                    .map(String::from)
                    .map_err(|message| ("invalid_configuration", message.to_string())))
            );
        }

        #[tokio::test]
        async fn test_reads_every_page() {
            let first = build_page(&[ANALYTICS], Some("page-2"));
            let second = build_page(&[PRIMARY], None);
            let first_page = mock!(Client::list_connections)
                .match_requests(|request| request.next_token().is_none())
                .then_output(move || first.clone());
            let second_page = mock!(Client::list_connections)
                .match_requests(|request| request.next_token() == Some("page-2"))
                .then_output(move || second.clone());

            let key = selected_key(
                &[&first_page, &second_page, &get_rule(Answer::Credentials)],
                "primary",
            )
            .await;

            assert_that!(key, eq("AKIDPROJECT-c-primary"));
        }

        #[tokio::test]
        async fn test_asks_for_the_secret_of_the_selected_connection() {
            let get = mock!(Client::get_connection)
                .match_requests(|request| {
                    request.domain_identifier() == Some("dzd_test")
                        && request.identifier() == Some("c-analytics")
                        && request.with_secret() == Some(true)
                })
                .then_output(|| {
                    GetConnectionOutput::builder()
                        .connection_id("c-analytics")
                        .domain_id("dzd_test")
                        .domain_unit_id("unit")
                        .name("analytics.sql")
                        .set_physical_endpoints(Some(vec![]))
                        .r#type(ConnectionType::Athena)
                        .connection_credentials(
                            Issued::builder()
                                .access_key_id("AKIDANALYTICS")
                                .secret_access_key("secret")
                                .build(),
                        )
                        .build()
                        .expect("a connection")
                });

            let key = selected_key(&[&list_rule(&[PRIMARY, ANALYTICS]), &get], "analytics").await;

            assert_that!(key, eq("AKIDANALYTICS"));
            assert_that!(get.num_calls(), eq(1));
        }
    }

    mod credentials_returned {
        use super::*;

        #[tokio::test]
        async fn test_returns_the_connection_credentials() {
            let creds = provide(
                &[&list_rule(&[PRIMARY]), &get_rule(Answer::Credentials)],
                "primary",
            )
            .await
            .expect("credentials");

            assert_that!(creds.access_key_id(), eq("AKIDPROJECT-c-primary"));
            assert_that!(creds.secret_access_key(), eq("project-secret"));
            assert_that!(creds.session_token(), some(eq("project-token")));
            assert_that!(
                creds.expiry(),
                some(eq(UNIX_EPOCH + Duration::from_secs(1_794_571_200)))
            );
        }

        #[rstest]
        #[case::without_credentials(
            Answer::WithoutCredentials,
            "connection \"primary\" returned no credentials"
        )]
        #[case::with_an_empty_access_key(
            Answer::WithEmptyAccessKey,
            "connection \"primary\" returned credentials without an access key"
        )]
        #[case::with_an_empty_secret(
            Answer::WithEmptySecret,
            "connection \"primary\" returned credentials without an access key"
        )]
        #[case::of_another_type(
            Answer::OfType("REDSHIFT"),
            "connection \"primary\" is of type \"REDSHIFT\", not ATHENA"
        )]
        #[tokio::test]
        async fn test_rejects_a_connection(#[case] answer: Answer, #[case] expected: &str) {
            let error = provide(&[&list_rule(&[PRIMARY]), &get_rule(answer)], "primary")
                .await
                .expect_err("unusable");

            assert_that!(kind_of(&error), eq("provider_error"));
            assert_that!(message(&error), eq(expected));
        }

        #[tokio::test]
        async fn test_fetches_again_on_every_call() {
            let list = list_rule(&[PRIMARY]);
            let get = get_rule(Answer::Credentials);
            let provider = build_mocked(build_caller(), &[&list, &get], "primary");

            provider.provide_credentials().await.expect("credentials");
            provider.provide_credentials().await.expect("credentials");

            assert_that!((list.num_calls(), get.num_calls()), eq((2, 2)));
        }
    }

    mod data_zone_errors {
        use super::*;
        use aws_credential_types::provider::error::ProviderTimedOut;
        use aws_sdk_datazone::error::SdkError;
        use aws_sdk_datazone::operation::list_connections::ListConnectionsError;
        use aws_sdk_datazone::types::error::AccessDeniedException;

        #[tokio::test]
        async fn test_keeps_the_data_zone_error_as_the_cause() {
            let list = mock!(Client::list_connections).then_error(|| {
                ListConnectionsError::AccessDeniedException(
                    AccessDeniedException::builder()
                        .message("denied")
                        .build()
                        .expect("an access denied error"),
                )
            });

            let error = provide(&[&list], "primary").await.expect_err("list fails");

            assert_that!(kind_of(&error), eq("provider_error"));
            assert_that!(
                std::error::Error::source(&error)
                    .and_then(|cause| cause
                        .downcast_ref::<SdkError<ListConnectionsError, HttpResponse>>())
                    .and_then(|cause| cause.as_service_error())
                    .map(|service| service.is_access_denied_exception()),
                some(eq(true))
            );
        }

        #[tokio::test]
        async fn test_returns_a_signing_failure_without_calling_data_zone() {
            let signing = SharedCredentialsProvider::new(provide_credentials_fn(|| async {
                Err::<Credentials, _>(CredentialsError::provider_timed_out(Duration::from_secs(5)))
            }));
            let list = list_rule(&[PRIMARY]);

            let error = build_mocked(signing, &[&list], "primary")
                .provide_credentials()
                .await
                .expect_err("the signing source fails");

            assert_that!(
                error,
                pat!(CredentialsError::ProviderTimedOut(property!(
                    &ProviderTimedOut.timeout_duration(),
                    eq(Duration::from_secs(5))
                )))
            );
            assert_that!(list.num_calls(), eq(0));
        }
    }

    mod connection_credentials_test {
        use super::*;

        fn build_vending<'a>(
            base: &'a SdkConfig,
            domain_region: Option<&'a str>,
        ) -> DataZoneVending<'a> {
            DataZoneVending {
                base,
                domain_id: "dzd_test",
                project_id: "prj_test",
                domain_region,
                endpoint: None,
                work_group: "analytics",
            }
        }

        #[rstest]
        #[case::the_base_region(None, "us-east-1")]
        #[case::the_domain_region(Some("eu-west-3"), "eu-west-3")]
        fn test_sets_the_data_zone_region(
            #[case] domain_region: Option<&str>,
            #[case] expected: &str,
        ) {
            let base = SdkConfig::builder()
                .region(Region::new("us-east-1"))
                .build();

            let credentials =
                build_vending(&base, domain_region).connection_credentials(build_caller());

            assert_that!(
                credentials
                    .datazone_config
                    .build()
                    .region()
                    .map(ToString::to_string),
                some(eq(expected))
            );
        }

        #[tokio::test]
        async fn test_keeps_the_signing_provider_and_the_ids() {
            let base = SdkConfig::builder().build();

            let credentials = build_vending(&base, None).connection_credentials(build_caller());

            let signing = credentials
                .signing
                .provide_credentials()
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            assert_that!(
                (
                    signing.access_key_id(),
                    credentials.domain_id.as_str(),
                    credentials.project_id.as_str(),
                    credentials.work_group.as_str(),
                ),
                eq(("AKIDCALLER", "dzd_test", "prj_test", "analytics"))
            );
        }
    }
}
