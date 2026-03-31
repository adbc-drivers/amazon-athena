// Copyright (c) 2026 Columnar Technologies Inc.  All rights reserved.

use crate::connection::AdbcConnection;
use crate::error::ErrorHelper;
use adbc_core::error::{Error, Result};
use adbc_core::options::{OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Database, Optionable};
use driverbase::error::ErrorHelper as _;
use std::sync::Arc;
use tokio::runtime::Runtime;

pub struct AdbcDatabase {
    pub(crate) output_location: Option<String>,
}

impl Database for AdbcDatabase {
    type ConnectionType = AdbcConnection;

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

        let (athena_client, s3_client) = rt.block_on(async {
            let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
            let athena_client = aws_sdk_athena::Client::new(&config);
            let s3_client = aws_sdk_s3::Client::new(&config);

            athena_client
                .list_data_catalogs()
                .max_results(2)
                .send()
                .await
                .map_err(|e| {
                    ErrorHelper::internal(driverbase::location!())
                        .context("validate credentials")
                        .message(format!("{e:?}"))
                        .to_adbc()
                })?;

            Ok::<_, Error>((athena_client, s3_client))
        })?;

        Ok(AdbcConnection {
            rt: Arc::new(rt),
            client: athena_client,
            s3_client,
            output_location: self.output_location.clone(),
        })
    }
}

impl Optionable for AdbcDatabase {
    type Option = OptionDatabase;

    fn set_option(&mut self, key: Self::Option, value: OptionValue) -> Result<()> {
        match (&key, &value) {
            (OptionDatabase::Other(k), OptionValue::String(v))
                if k.as_str() == "athena.output_location" =>
            {
                self.output_location = Some(v.clone());
                Ok(())
            }
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_string(&self, key: Self::Option) -> Result<String> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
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
