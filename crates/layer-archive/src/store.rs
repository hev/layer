//! The archive's object storage: one prefix, addressed two ways.
//!
//! Layer reads and writes objects by key through its object-store client
//! (`s3://` or `az://`). Iceberg metadata needs
//! absolute paths a lakehouse reader can open, so the store also knows its
//! own absolute URI: `s3://bucket/prefix/` on S3, and on Azure the form
//! Spark and Snowflake expect,
//! `abfss://<container>@<account>.dfs.core.windows.net/prefix/`.
use std::sync::Arc;

use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, S3ConditionalPut};
use object_store::ClientConfigKey;
use vectorstore_core::blob_store::{Backend, ObjectStoreClient, ObjectStoreUrl, S3Settings};
use vectorstore_core::s3::{S3Client, S3Error, WitnessObjectStore};

/// Plain object access plus single-key compare-and-swap.
pub trait ArchiveObjects: S3Client + WitnessObjectStore {}
impl<T: S3Client + WitnessObjectStore + ?Sized> ArchiveObjects for T {}

#[derive(Debug, thiserror::Error)]
pub enum ArchiveError {
    /// The request or the data is wrong (HTTP 400).
    #[error("{0}")]
    Invalid(String),
    #[error("{0}")]
    NotFound(String),
    /// The state the caller acted on has changed (HTTP 409).
    #[error("{0}")]
    Conflict(String),
    /// The archive was written by a newer Layer.
    #[error(
        "archive manifest formatVersion {found} is newer than this Layer supports ({supported})"
    )]
    UnsupportedFormat { found: u32, supported: u32 },
    /// Object storage failed or answered ambiguously. Never treated as
    /// success, and never as proof that nothing was written.
    #[error("archive object store: {0}")]
    Store(String),
    /// The engine refused or failed an operation.
    #[error("engine: {0}")]
    Engine(String),
    /// The archive's own files are malformed.
    #[error("archive is corrupt: {0}")]
    Corrupt(String),
}

impl From<S3Error> for ArchiveError {
    fn from(error: S3Error) -> Self {
        Self::Store(error.0)
    }
}

impl From<crate::schema::SchemaError> for ArchiveError {
    fn from(error: crate::schema::SchemaError) -> Self {
        Self::Invalid(error.to_string())
    }
}

pub type Result<T> = std::result::Result<T, ArchiveError>;

/// The archive root: `<archive-url>/`.
#[derive(Clone)]
pub struct ArchiveStore {
    objects: Arc<dyn ArchiveObjects>,
    /// Absolute URI of the root, ending in `/`.
    uri: String,
}

/// The absolute URI of an `az://` location for lakehouse readers.
pub fn abfss_uri(container: &str, account: &str, prefix: &str) -> String {
    format!("abfss://{container}@{account}.dfs.core.windows.net/{prefix}")
}

/// A single Parquet PUT can carry hundreds of MiB during compaction.
const DEFAULT_S3_TIMEOUT: &str = "300s";

// Match the gateway client's region fallback for regional AWS endpoints.
fn endpoint_region(endpoint: &str) -> Option<String> {
    let url = reqwest::Url::parse(endpoint).ok()?;
    let host = url.host_str()?;
    let host = host
        .strip_suffix(".amazonaws.com.cn")
        .or_else(|| host.strip_suffix(".amazonaws.com"))?;
    let mut labels = host.rsplit('.');
    let last = labels.next()?;
    let region = if let Some(region) = last.strip_prefix("s3-") {
        region
    } else {
        let service = match labels.next()? {
            "dualstack" => labels.next()?,
            service => service,
        };
        if service != "s3" {
            return None;
        }
        last
    };
    let (prefix, suffix) = region.rsplit_once('-')?;
    (prefix.contains('-') && !suffix.is_empty() && suffix.bytes().all(|byte| byte.is_ascii_digit()))
        .then(|| region.to_string())
}

fn s3_builder(
    location: &ObjectStoreUrl,
    settings: &S3Settings,
    builder: AmazonS3Builder,
    timeout: Option<&str>,
) -> AmazonS3Builder {
    let region = settings
        .region
        .clone()
        .or_else(|| builder.get_config_value(&AmazonS3ConfigKey::Region))
        .or_else(|| {
            builder
                .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
                .or_else(|| settings.endpoint.clone())
                .or_else(|| builder.get_config_value(&AmazonS3ConfigKey::Endpoint))
                .as_deref()
                .and_then(endpoint_region)
        })
        .unwrap_or_else(|| "us-east-1".to_owned());
    let mut builder = builder
        .with_config(
            AmazonS3ConfigKey::Client(ClientConfigKey::Timeout),
            timeout.unwrap_or(DEFAULT_S3_TIMEOUT),
        )
        .with_bucket_name(&location.bucket)
        .with_region(region)
        .with_conditional_put(S3ConditionalPut::ETagMatch);
    if let Some(endpoint) = &settings.endpoint {
        builder = builder
            .with_endpoint(endpoint)
            .with_virtual_hosted_style_request(false)
            .with_allow_http(endpoint.starts_with("http://"));
    }
    builder
}

impl ArchiveStore {
    /// `uri` is the absolute URI of the root; a trailing `/` is added.
    pub fn new(objects: Arc<dyn ArchiveObjects>, uri: &str) -> Self {
        let uri = format!("{}/", uri.trim_end_matches('/'));
        Self { objects, uri }
    }

    /// Open the archive using its own S3 timeout policy.
    pub fn open(
        location: ObjectStoreUrl,
        settings: &S3Settings,
        azure_account: Option<&str>,
    ) -> Result<Self> {
        let client = match location.backend {
            Backend::S3 => {
                let timeout = std::env::var("AWS_TIMEOUT").ok();
                let store = s3_builder(
                    &location,
                    settings,
                    AmazonS3Builder::from_env(),
                    timeout.as_deref(),
                )
                .build()
                .map_err(|error| ArchiveError::Store(error.to_string()))?;
                ObjectStoreClient::from_store(Arc::new(store), location)
            }
            Backend::Azure | Backend::Gcs => ObjectStoreClient::new(location, settings)?,
        };
        Self::from_client(client, azure_account)
    }

    /// Wrap a configured object-store client. On Azure the storage account
    /// name is required: it is part of every absolute path in the table.
    pub fn from_client(client: ObjectStoreClient, azure_account: Option<&str>) -> Result<Self> {
        let location = client.location().clone();
        let uri = match location.backend {
            Backend::S3 => format!("s3://{}/{}", location.bucket, location.prefix),
            Backend::Gcs => format!("gs://{}/{}", location.bucket, location.prefix),
            Backend::Azure => {
                let account = azure_account
                    .map(str::trim)
                    .filter(|account| !account.is_empty())
                    .ok_or_else(|| {
                        ArchiveError::Invalid(
                            "an az:// archive needs the storage account name (AZURE_STORAGE_ACCOUNT_NAME) for its abfss:// table paths".into(),
                        )
                    })?;
                abfss_uri(&location.bucket, account, &location.prefix)
            }
        };
        Ok(Self::new(Arc::new(client), &uri))
    }

    pub fn objects(&self) -> &dyn ArchiveObjects {
        self.objects.as_ref()
    }

    /// Absolute URI of the root, ending in `/`.
    pub fn uri(&self) -> &str {
        &self.uri
    }

    pub fn uri_of(&self, key: &str) -> String {
        format!("{}{key}", self.uri)
    }

    /// The key of an absolute URI under this root.
    pub fn key_of(&self, uri: &str) -> Option<String> {
        uri.strip_prefix(self.uri.as_str()).map(str::to_string)
    }

    pub async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.objects.get(key).await?)
    }

    /// The bytes `[range.start, range.end)` of an object, by HTTP `Range` GET.
    pub async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<Option<Vec<u8>>> {
        Ok(self.objects.get_range(key, range).await?)
    }

    pub async fn require(&self, key: &str) -> Result<Vec<u8>> {
        self.get(key)
            .await?
            .ok_or_else(|| ArchiveError::Corrupt(format!("missing object {key}")))
    }

    /// Create-only put. `Ok(false)` is proof the key already existed.
    pub async fn create(&self, key: &str, body: Vec<u8>) -> Result<bool> {
        Ok(self.objects.put_if_not_exists(key, body).await?)
    }

    pub async fn put(&self, key: &str, body: Vec<u8>) -> Result<()> {
        Ok(self.objects.put(key, body).await?)
    }

    pub async fn list(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self.objects.list_keys(prefix).await?)
    }
}

/// A namespace name usable as one path segment of the archive.
pub fn check_namespace(namespace: &str) -> Result<()> {
    let ok = !namespace.is_empty()
        && namespace.len() <= 255
        && namespace != "."
        && namespace != ".."
        && namespace
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if ok {
        Ok(())
    } else {
        Err(ArchiveError::Invalid(format!(
            "namespace {namespace:?} cannot be archived: names are 1-255 characters of [A-Za-z0-9-_.]"
        )))
    }
}

pub fn now_rfc3339() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use vectorstore_core::s3::MockS3Client;

    #[test]
    fn archive_s3_timeout_defaults_to_300_seconds_and_preserves_aws_timeout() {
        let location = ObjectStoreUrl::parse("s3://bucket").unwrap();
        let settings = S3Settings::default();
        let key = AmazonS3ConfigKey::Client(ClientConfigKey::Timeout);
        for (override_value, expected) in [(None, "300s"), (Some("120s"), "120s")] {
            let builder = s3_builder(&location, &settings, AmazonS3Builder::new(), override_value);
            assert_eq!(builder.get_config_value(&key).as_deref(), Some(expected));
        }
    }

    #[test]
    fn archive_s3_keeps_regional_endpoint_fallback() {
        let location = ObjectStoreUrl::parse("s3://bucket").unwrap();
        let key = AmazonS3ConfigKey::Region;
        let settings = S3Settings {
            endpoint: Some("https://s3.dualstack.us-west-2.amazonaws.com".into()),
            region: None,
        };
        let builder = s3_builder(&location, &settings, AmazonS3Builder::new(), None);
        assert_eq!(builder.get_config_value(&key).as_deref(), Some("us-west-2"));
    }

    #[tokio::test]
    async fn archive_s3_upload_preserves_the_compaction_put_condition() {
        use axum::body::Bytes;
        use axum::http::{HeaderMap, StatusCode};
        use axum::response::IntoResponse;
        use axum::routing::put;
        use std::sync::atomic::{AtomicBool, Ordering};

        const SIZE: usize = 32 * 1024 * 1024;
        let stored = Arc::new(AtomicBool::new(false));
        let app = axum::Router::new()
            .route(
                "/bucket/archive/ns/table/data/file.parquet",
                put(move |headers: HeaderMap, body: Bytes| {
                    let already_stored = stored.swap(true, Ordering::Relaxed);
                    async move {
                        assert_eq!(headers["if-none-match"], "*");
                        assert_eq!(body.len(), SIZE);
                        assert_eq!(&body[..4], b"PAR1");
                        if already_stored {
                            return StatusCode::PRECONDITION_FAILED.into_response();
                        }
                        ([("etag", "\"v1\"")], "").into_response()
                    }
                }),
            )
            .layer(axum::extract::DefaultBodyLimit::max(SIZE));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let settings = S3Settings {
            region: None,
            endpoint: Some(format!("http://{}", listener.local_addr().unwrap())),
        };
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let location = ObjectStoreUrl::parse("s3://bucket/archive").unwrap();
        let builder = AmazonS3Builder::new()
            .with_access_key_id("test")
            .with_secret_access_key("test");
        let s3 = s3_builder(&location, &settings, builder, None)
            .build()
            .unwrap();
        let client = ObjectStoreClient::from_store(Arc::new(s3), location);
        let store = ArchiveStore::from_client(client, None).unwrap();
        let mut bytes = vec![0; SIZE];
        bytes[..4].copy_from_slice(b"PAR1");
        let key = "ns/table/data/file.parquet";
        assert!(store.create(key, bytes.clone()).await.unwrap());
        assert!(!store.create(key, bytes).await.unwrap());
        task.abort();
    }

    #[test]
    fn uris_and_keys_round_trip() {
        let store = ArchiveStore::new(Arc::new(MockS3Client::new()), "s3://bucket/layer");
        assert_eq!(store.uri(), "s3://bucket/layer/");
        assert_eq!(
            store.uri_of("ns/_layer.json"),
            "s3://bucket/layer/ns/_layer.json"
        );
        assert_eq!(
            store.key_of("s3://bucket/layer/ns/a").as_deref(),
            Some("ns/a")
        );
        assert_eq!(store.key_of("s3://other/layer/ns/a"), None);
        assert_eq!(
            abfss_uri("archive", "acct", "layer/"),
            "abfss://archive@acct.dfs.core.windows.net/layer/"
        );
    }

    #[test]
    fn namespaces_are_one_safe_path_segment() {
        for ok in ["contracts", "a.b-c_d", "A1"] {
            check_namespace(ok).unwrap();
        }
        for bad in ["", ".", "..", "a/b", "a b", "ü"] {
            assert!(check_namespace(bad).is_err(), "{bad:?}");
        }
    }
}
