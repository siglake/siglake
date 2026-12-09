// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use iceberg::io::{
    CLIENT_REGION, S3_ACCESS_KEY_ID, S3_ALLOW_ANONYMOUS, S3_ASSUME_ROLE_ARN,
    S3_ASSUME_ROLE_EXTERNAL_ID, S3_ASSUME_ROLE_SESSION_NAME, S3_DISABLE_CONFIG_LOAD,
    S3_DISABLE_EC2_METADATA, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION, S3_SECRET_ACCESS_KEY,
    S3_SESSION_TOKEN, S3_SSE_KEY, S3_SSE_MD5, S3_SSE_TYPE,
};
use iceberg::{Error, ErrorKind, Result};
use opendal::services::S3Config;
use opendal::{Configurator, Operator};
/// AWS credentials: access key ID, secret access key, and optional session token.
pub use reqsign_aws_v4::Credential as AwsCredential;
/// Trait for types that can asynchronously supply [`AwsCredential`] to a [`CustomAwsCredentialLoader`].
pub use reqsign_core::ProvideCredential;
use reqsign_core::{ProvideCredentialChain, ProvideCredentialDyn};
use url::Url;

use crate::utils::{from_opendal_error, is_truthy};

/// Parse iceberg props to s3 config.
pub(crate) fn s3_config_parse(mut m: HashMap<String, String>) -> Result<S3Config> {
    let mut cfg = S3Config::default();
    // Match Iceberg `S3FileIOProperties.PATH_STYLE_ACCESS_DEFAULT = false`:
    // virtual-host-style addressing is the spec default. opendal's own
    // default is path-style, which disagrees with the Java SDK and breaks
    // S3-compatible stores that only accept virtual-hosted-style URLs.
    // Any explicit `s3.path-style-access` property below overrides this.
    cfg.enable_virtual_host_style = true;
    if let Some(endpoint) = m.remove(S3_ENDPOINT) {
        cfg.endpoint = Some(endpoint);
    };
    if let Some(access_key_id) = m.remove(S3_ACCESS_KEY_ID) {
        cfg.access_key_id = Some(access_key_id);
    };
    if let Some(secret_access_key) = m.remove(S3_SECRET_ACCESS_KEY) {
        cfg.secret_access_key = Some(secret_access_key);
    };
    if let Some(session_token) = m.remove(S3_SESSION_TOKEN) {
        cfg.session_token = Some(session_token);
    };
    if let Some(region) = m.remove(S3_REGION) {
        cfg.region = Some(region);
    };
    if let Some(region) = m.remove(CLIENT_REGION) {
        cfg.region = Some(region);
    };
    if let Some(path_style_access) = m.remove(S3_PATH_STYLE_ACCESS) {
        cfg.enable_virtual_host_style = !is_truthy(path_style_access.to_lowercase().as_str());
    };
    if let Some(arn) = m.remove(S3_ASSUME_ROLE_ARN) {
        cfg.role_arn = Some(arn);
    }
    if let Some(external_id) = m.remove(S3_ASSUME_ROLE_EXTERNAL_ID) {
        cfg.external_id = Some(external_id);
    };
    if let Some(session_name) = m.remove(S3_ASSUME_ROLE_SESSION_NAME) {
        cfg.role_session_name = Some(session_name);
    };
    let s3_sse_key = m.remove(S3_SSE_KEY);
    if let Some(sse_type) = m.remove(S3_SSE_TYPE) {
        match sse_type.to_lowercase().as_str() {
            // No Server Side Encryption
            "none" => {}
            // S3 SSE-S3 encryption (S3 managed keys). https://docs.aws.amazon.com/AmazonS3/latest/dev/UsingServerSideEncryption.html
            "s3" => {
                cfg.server_side_encryption = Some("AES256".to_string());
            }
            // S3 SSE KMS, either using default or custom KMS key. https://docs.aws.amazon.com/AmazonS3/latest/dev/UsingKMSEncryption.html
            "kms" => {
                cfg.server_side_encryption = Some("aws:kms".to_string());
                cfg.server_side_encryption_aws_kms_key_id = s3_sse_key;
            }
            // S3 SSE-C, using customer managed keys. https://docs.aws.amazon.com/AmazonS3/latest/dev/ServerSideEncryptionCustomerKeys.html
            "custom" => {
                cfg.server_side_encryption_customer_algorithm = Some("AES256".to_string());
                cfg.server_side_encryption_customer_key = s3_sse_key;
                cfg.server_side_encryption_customer_key_md5 = m.remove(S3_SSE_MD5);
            }
            _ => {
                return Err(Error::new(
                    ErrorKind::DataInvalid,
                    format!(
                        "Invalid {S3_SSE_TYPE}: {sse_type}. Expected one of (custom, kms, s3, none)"
                    ),
                ));
            }
        }
    };

    if let Some(allow_anonymous) = m.remove(S3_ALLOW_ANONYMOUS)
        && is_truthy(allow_anonymous.to_lowercase().as_str())
    {
        cfg.skip_signature = true;
    }
    if let Some(disable_ec2_metadata) = m.remove(S3_DISABLE_EC2_METADATA)
        && is_truthy(disable_ec2_metadata.to_lowercase().as_str())
    {
        cfg.disable_ec2_metadata = true;
    };
    if let Some(disable_config_load) = m.remove(S3_DISABLE_CONFIG_LOAD)
        && is_truthy(disable_config_load.to_lowercase().as_str())
    {
        cfg.disable_config_load = true;
    };

    Ok(cfg)
}

pub(crate) fn s3_bucket_key(path: &str) -> Result<(String, &str)> {
    let url = Url::parse(path)?;
    let bucket = url.host_str().ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid s3 url: {path}, missing bucket"),
        )
    })?;
    let prefix = format!("{}://{bucket}/", url.scheme());
    let key = path.strip_prefix(&prefix).ok_or_else(|| {
        Error::new(
            ErrorKind::DataInvalid,
            format!("Invalid s3 url: {path}, should start with {prefix}"),
        )
    })?;
    Ok((bucket.to_owned(), key))
}

const MAX_BUCKET_OPERATORS: usize = 16;

/// Reuse each bucket's HTTP connections and refreshable signer for this configuration.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct S3BucketStorage {
    config: S3Config,
    #[serde(skip)]
    customized_credential_load: Option<CustomAwsCredentialLoader>,
    #[serde(skip)]
    operators: Mutex<VecDeque<(String, Operator)>>,
}

impl S3BucketStorage {
    pub(crate) fn new(config: S3Config, loader: Option<CustomAwsCredentialLoader>) -> Self {
        Self {
            config,
            customized_credential_load: loader,
            operators: Mutex::default(),
        }
    }

    pub(crate) fn operator(&self, bucket: &str) -> Result<Operator> {
        let mut operators = self.operators.lock().map_err(|_| {
            Error::new(
                ErrorKind::Unexpected,
                "S3 bucket operator cache lock poisoned",
            )
        })?;
        if let Some((_, op)) = operators.iter().find(|(name, _)| name == bucket) {
            return Ok(op.clone());
        }
        // Construction is synchronous. Credential lookup and object I/O occur after this lock is released.
        let op = crate::with_io_layers(s3_config_build(
            &self.config,
            &self.customized_credential_load,
            bucket,
        )?);
        if operators.len() == MAX_BUCKET_OPERATORS {
            operators.pop_front();
        }
        operators.push_back((bucket.to_owned(), op.clone()));
        Ok(op)
    }
}

fn s3_config_build(
    cfg: &S3Config,
    customized_credential_load: &Option<CustomAwsCredentialLoader>,
    bucket: &str,
) -> Result<Operator> {
    let mut builder = cfg
        .clone()
        .into_builder()
        // Set bucket name.
        .bucket(bucket);

    if let Some(loader) = customized_credential_load {
        let chain = ProvideCredentialChain::new().push(Arc::clone(&loader.0));
        builder = builder.credential_provider_chain(chain);
    }

    let operator = Operator::new(builder).map_err(from_opendal_error)?.finish();
    if std::env::var("SIGLAKE_S3_HTTP_METRICS").is_ok_and(|value| is_truthy(&value)) {
        return Ok(crate::s3_observability::observe(operator));
    }
    Ok(operator)
}

/// Custom AWS credential loader.
///
/// Wraps any [`ProvideCredential`] implementation for use with the S3 storage backend.
/// Use [`CustomAwsCredentialLoader::new`] to create one, then pass it to
/// [`OpenDalStorageFactory::S3`](crate::OpenDalStorageFactory).
pub struct CustomAwsCredentialLoader(Arc<dyn ProvideCredentialDyn<Credential = AwsCredential>>);

impl Clone for CustomAwsCredentialLoader {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl std::fmt::Debug for CustomAwsCredentialLoader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CustomAwsCredentialLoader")
            .finish_non_exhaustive()
    }
}

impl CustomAwsCredentialLoader {
    /// Create a new custom AWS credential loader from any [`ProvideCredential`] implementation.
    pub fn new(provider: impl ProvideCredential<Credential = AwsCredential> + 'static) -> Self {
        Self(Arc::new(provider) as Arc<dyn ProvideCredentialDyn<Credential = AwsCredential>>)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use iceberg::io::S3_PATH_STYLE_ACCESS;

    use super::*;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    fn parse_with(prop: Option<&str>) -> bool {
        let mut props = HashMap::new();
        if let Some(v) = prop {
            props.insert(S3_PATH_STYLE_ACCESS.to_string(), v.to_string());
        }
        s3_config_parse(props).unwrap().enable_virtual_host_style
    }

    #[test]
    fn s3_config_parse_path_style_access() {
        // Match Iceberg S3FileIOProperties.PATH_STYLE_ACCESS_DEFAULT = false.
        assert!(parse_with(None));
        assert!(parse_with(Some("false")));
        assert!(!parse_with(Some("true")));
    }

    #[derive(Debug)]
    struct RotatingProvider(Arc<std::sync::atomic::AtomicUsize>);

    impl ProvideCredential for RotatingProvider {
        type Credential = AwsCredential;

        async fn provide_credential(
            &self,
            _: &reqsign_core::Context,
        ) -> reqsign_core::Result<Option<AwsCredential>> {
            let call = self.0.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                return Err(reqsign_core::Error::credential_invalid(
                    "provider unavailable",
                ));
            }
            Ok(Some(AwsCredential {
                access_key_id: format!("testkey{call}"),
                secret_access_key: "testsecret".into(),
                session_token: None,
                expires_in: (call == 1)
                    .then(|| reqsign_core::time::Timestamp::now() + Duration::from_secs(60)),
            }))
        }
    }

    fn test_storage(calls: Arc<std::sync::atomic::AtomicUsize>) -> crate::OpenDalStorage {
        let mut cfg = S3Config::default();
        cfg.region = Some("us-east-1".into());
        cfg.endpoint = Some("http://127.0.0.1:9".into());
        crate::OpenDalStorage::S3(Arc::new(S3BucketStorage::new(
            cfg,
            Some(CustomAwsCredentialLoader::new(RotatingProvider(calls))),
        )))
    }

    #[tokio::test]
    async fn signer_recovers_rotates_then_shares_fresh_credentials() {
        let calls = Arc::default();
        let storage = test_storage(Arc::clone(&calls));
        let sign = |path| {
            let (op, key) = storage.create_operator(path).unwrap();
            async move { op.presign_stat(key, Duration::from_secs(1)).await }
        };
        assert!(sign(&"s3://logs/first").await.is_err());
        assert!(
            sign(&"s3://logs/second")
                .await
                .unwrap()
                .uri()
                .to_string()
                .contains("testkey1")
        );
        let responses =
            futures::future::join_all((0..32).map(|_| sign(&"s3a://logs/data/file"))).await;
        for response in responses {
            assert!(response.unwrap().uri().to_string().contains("testkey2"));
        }
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn bucket_cache_is_bounded_and_isolated_by_storage_configuration() {
        let first = test_storage(Arc::default());
        let other = test_storage(Arc::default());
        let (op, key) = first.create_operator(&"s3://logs/a%20b").unwrap();
        assert_eq!(key, "a%20b");
        let alias = first
            .clone()
            .create_operator(&"s3n://logs/another")
            .unwrap()
            .0;
        assert!(Arc::ptr_eq(op.inner(), alias.inner()));
        let isolated = other.create_operator(&"s3://logs/a").unwrap().0;
        assert!(!Arc::ptr_eq(op.inner(), isolated.inner()));
        assert!(first.create_operator(&"s3://user@logs/a").is_err());
        for i in 0..MAX_BUCKET_OPERATORS {
            let next = first
                .create_operator(&format!("s3://bucket-{i}/file"))
                .unwrap()
                .0;
            assert!(!Arc::ptr_eq(op.inner(), next.inner()));
        }
        let fresh = first.create_operator(&"s3://logs/a").unwrap().0;
        assert!(!Arc::ptr_eq(op.inner(), fresh.inner()));
    }
}
