// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::connection::AthenaConnection;
use crate::error::ErrorHelper;
use crate::state::{AthenaState, validate_output_location};
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Database, Optionable};
use driverbase::error::ErrorHelper as _;
use std::sync::Arc;
use tokio::runtime::Runtime;

#[derive(Default)]
pub struct AthenaDatabase {
    output_location: Option<String>,
    aws_region: Option<String>,
    aws_profile: Option<String>,
    aws_access_key_id: Option<String>,
    aws_secret_access_key: Option<String>,
    aws_session_token: Option<String>,
}

impl Database for AthenaDatabase {
    type ConnectionType = AthenaConnection;

    fn new_connection(&self) -> Result<Self::ConnectionType> {
        self.new_connection_with_opts(vec![])
    }

    fn new_connection_with_opts(
        &self,
        _opts: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
    ) -> Result<Self::ConnectionType> {
        let rt = Runtime::new().map_err(|e| {
            ErrorHelper::internal(driverbase::location!())
                .context("create tokio runtime")
                .message(format!("{e}"))
                .to_adbc()
        })?;

        let aws_region = self.aws_region.clone();
        let aws_profile = self.aws_profile.clone();
        let aws_access_key_id = self.aws_access_key_id.clone();
        let aws_secret_access_key = self.aws_secret_access_key.clone();
        let aws_session_token = self.aws_session_token.clone();
        let output_location = self.output_location.clone();

        let (athena_client, s3_client) = rt.block_on(async {
            let mut builder = aws_config::defaults(aws_config::BehaviorVersion::latest());
            if let Some(region) = aws_region {
                builder = builder.region(aws_sdk_athena::config::Region::new(region));
            }
            if let Some(profile) = aws_profile {
                builder = builder.profile_name(profile);
            }
            if let Some(key_id) = aws_access_key_id {
                let secret = aws_secret_access_key.unwrap_or_default();
                let creds = aws_sdk_athena::config::Credentials::new(
                    key_id,
                    secret,
                    aws_session_token,
                    None,
                    "explicit",
                );
                builder = builder.credentials_provider(creds);
            }
            let config = builder.load().await;
            let athena_client = aws_sdk_athena::Client::new(&config);
            let s3_client = aws_sdk_s3::Client::new(&config);

            athena_client
                .list_data_catalogs()
                .max_results(2)
                .send()
                .await
                .map_err(|e| {
                    ErrorHelper::unauthenticated()
                        .context("validate credentials")
                        .message(format!("{e:?}"))
                        .to_adbc()
                })?;

            Ok::<_, Error>((athena_client, s3_client))
        })?;

        let state = AthenaState {
            rt: Arc::new(rt),
            client: athena_client,
            s3_client,
            output_location,
        };
        Ok(AthenaConnection::new(state))
    }
}

impl Optionable for AthenaDatabase {
    type Option = OptionDatabase;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        match (&key, &value) {
            (OptionDatabase::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.output_location" =>
            {
                validate_output_location(v)?;
                self.output_location = Some(v.clone());
                Ok(())
            }
            (OptionDatabase::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.aws.region" =>
            {
                self.aws_region = Some(v.clone());
                Ok(())
            }
            (OptionDatabase::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.aws.profile" =>
            {
                self.aws_profile = Some(v.clone());
                Ok(())
            }
            (OptionDatabase::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.aws.access_key_id" =>
            {
                self.aws_access_key_id = Some(v.clone());
                Ok(())
            }
            (OptionDatabase::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.aws.secret_access_key" =>
            {
                self.aws_secret_access_key = Some(v.clone());
                Ok(())
            }
            (OptionDatabase::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.aws.session_token" =>
            {
                self.aws_session_token = Some(v.clone());
                Ok(())
            }
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        match &key {
            OptionDatabase::Other(k) if k.as_str() == "athena.output_location" => self
                .output_location
                .clone()
                .ok_or_else(|| ErrorHelper::get_unknown_option(&key).to_adbc()),
            _ => Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_bytes(&self, key: Self::Option) -> Result<Vec<u8>> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_int(&self, key: Self::Option) -> Result<i64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_double(&self, key: Self::Option) -> Result<f64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }
}
