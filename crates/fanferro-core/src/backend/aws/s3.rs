//! S3 adapter used for large payloads.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_runtime::auth::PayloadSigningOverride;
use aws_sdk_s3::config::ResponseChecksumValidation;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{BucketLocationConstraint, CreateBucketConfiguration, ServerSideEncryption, StorageClass};
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::Intercept;
use aws_smithy_runtime_api::client::interceptors::context::{
    BeforeDeserializationInterceptorContextRef, BeforeTransmitInterceptorContextMut,
};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_runtime_api::http::Response;
use aws_smithy_types::DateTime;
use aws_smithy_types::config_bag::ConfigBag;
use aws_smithy_types::date_time::Format;
use bytes::Bytes;

use super::answers::has_request_id;
use super::errors::{describe, map_sdk_error};
use super::{PayloadBuffer, UPLOAD_BYTES_PER_SECOND, upload_timeouts};
use crate::backend::{ObjectEncryption, ObjectStoreApi, PutOptions};
use crate::error::{AwsError, AwsErrorKind, Error, Result};

/// How long a payload object may take to arrive, for a server or a network that delivers a little at a time, besides
/// the time that its size needs. As by URL (see `fetch`).
const DOWNLOAD: Duration = Duration::from_secs(300);

/// S3 backed by the AWS SDK.
#[derive(Clone, Debug)]
pub struct AwsObjectStore {
    client: aws_sdk_s3::Client,
    clock: StoreClock,
}

impl AwsObjectStore {
    /// An SDK client with this configuration.
    pub fn new(config: aws_sdk_s3::config::Builder) -> Self {
        let clock = StoreClock::default();
        Self { client: aws_sdk_s3::Client::from_conf(config.interceptor(clock.clone()).build()), clock }
    }
}

/// How far S3's clock is ahead of this host's, in seconds, by its last answer. The SDK signs calls by what it learns
/// of it, but presigned URLs by this host's clock: with a wrong one S3 takes them for expired, or for not valid yet.
#[derive(Clone, Debug, Default)]
struct StoreClock(Arc<AtomicI64>);

impl StoreClock {
    /// A difference that may come from the way of the answer.
    const SMALL: u64 = 60;

    fn now(&self) -> SystemTime {
        let (now, ahead) = (SystemTime::now(), self.0.load(Ordering::Relaxed));
        let by = Duration::from_secs(ahead.unsigned_abs());
        if ahead < 0 { now.checked_sub(by) } else { now.checked_add(by) }.unwrap_or(now)
    }

    fn read(&self, response: &Response, now: SystemTime) {
        // One from a cache is as old as its time; the page of a proxy has the proxy's.
        if response.headers().contains_key("age") || !(response.status().is_success() || has_request_id(response)) {
            return;
        }
        let date = response.headers().get("date").and_then(|date| DateTime::from_str(date, Format::HttpDate).ok());
        if let Some(date) = date {
            let ahead = date.secs() - DateTime::from(now).secs();
            self.0.store(if ahead.unsigned_abs() < Self::SMALL { 0 } else { ahead }, Ordering::Relaxed);
        }
    }
}

impl Intercept for StoreClock {
    fn name(&self) -> &'static str {
        "fanferro::StoreClock"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> std::result::Result<(), BoxError> {
        self.read(context.response(), SystemTime::now());
        Ok(())
    }
}

/// Reads a payload object that is `length` bytes long, or less.
async fn read_object(mut body: ByteStream, mut buffer: PayloadBuffer, length: u64) -> Result<Bytes> {
    // The connection broke off (or the SDK cut off a stalled transfer), or the payload arrives too slowly: like a
    // request that failed, retrying may succeed.
    let failed = |kind, why: String| {
        Error::from(AwsError::new("s3", "GetObject", kind, format!("failed to read the payload object: {why}")))
    };
    let limit = DOWNLOAD + Duration::from_secs(length / UPLOAD_BYTES_PER_SECOND as u64);
    let reading = async {
        while let Some(chunk) = body.try_next().await.map_err(|err| failed(AwsErrorKind::Network, describe(&err)))? {
            buffer.push(&chunk)?;
        }
        Ok(buffer.finish())
    };
    let late = |_| failed(AwsErrorKind::Timeout, format!("only a part of it arrived within {} s", limit.as_secs()));
    tokio::time::timeout(limit, reading).await.map_err(late)?
}

impl AwsObjectStore {
    /// Whether a bucket whose `HeadBucket` S3 answered with 403 exists. The answer to a `HEAD` has
    /// no body, so it is the same for a bucket of another account and for credentials S3 does not
    /// know (docs/parity P1); the error of a `GET` names its reason.
    ///
    /// With an `expected_owner`, S3 answers 403 for a bucket of another account too, which cannot be
    /// told apart from missing permissions: that is an error, since the owner was not confirmed.
    async fn denied_bucket_exists(&self, bucket: &str, expected_owner: Option<&str>) -> Result<bool> {
        let Err(err) = self
            .client
            .get_bucket_location()
            .bucket(bucket)
            .set_expected_bucket_owner(expected_owner.map(str::to_string))
            .send()
            .await
        else {
            return Ok(true);
        };
        let error = map_sdk_error("s3", "GetBucketLocation", err);
        let code = error.aws().and_then(|aws| aws.code.as_deref());
        if matches!(
            code,
            Some(
                "InvalidAccessKeyId"
                    | "SignatureDoesNotMatch"
                    | "ExpiredToken"
                    | "InvalidToken"
                    | "TokenRefreshRequired"
            )
        ) {
            return Err(error);
        }
        if error.is_not_found() {
            return Ok(false);
        }
        // Access denied: another account's bucket, or no s3:GetBucketLocation. It exists, but with
        // an owner to check it may not be the one expected.
        if expected_owner.is_some() { Err(error) } else { Ok(true) }
    }
}

/// Signs a request with the payload hash the caller computed (`x-amz-content-sha256`), instead of
/// the one the SDK computes by reading the whole body.
#[derive(Debug)]
struct PrecomputedPayloadHash(String);

impl Intercept for PrecomputedPayloadHash {
    fn name(&self) -> &'static str {
        "PrecomputedPayloadHash"
    }

    fn modify_before_signing(
        &self,
        _context: &mut BeforeTransmitInterceptorContextMut<'_>,
        _components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> std::result::Result<(), BoxError> {
        cfg.interceptor_state().store_put(PayloadSigningOverride::Precomputed(self.0.clone()));
        Ok(())
    }
}

/// A hex SHA-256 as S3's `x-amz-checksum-sha256` takes it (base64 of the digest).
fn base64_digest(hex_digest: &str) -> Option<String> {
    use base64::Engine as _;
    let digest = hex::decode(hex_digest).ok().filter(|digest| digest.len() == 32)?;
    Some(base64::engine::general_purpose::STANDARD.encode(digest))
}

#[async_trait]
impl ObjectStoreApi for AwsObjectStore {
    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        data: Bytes,
        options: &PutOptions,
        expected_owner: Option<&str>,
    ) -> Result<()> {
        let timeouts = upload_timeouts(self.client.config().timeout_config(), data.len());
        let mut call = self
            .client
            .put_object()
            .bucket(bucket)
            .key(key)
            .set_expected_bucket_owner(expected_owner.map(str::to_string))
            .content_length(i64::try_from(data.len()).unwrap_or(i64::MAX))
            .body(ByteStream::from(data))
            .set_content_type(options.content_type.clone())
            .set_storage_class(options.storage_class.as_deref().map(StorageClass::from))
            .set_metadata((!options.metadata.is_empty()).then(|| options.metadata.clone().into_iter().collect()))
            .set_checksum_sha256(options.sha256.as_deref().and_then(base64_digest));
        call = match &options.encryption {
            ObjectEncryption::BucketDefault => call,
            ObjectEncryption::S3Managed => call.server_side_encryption(ServerSideEncryption::Aes256),
            ObjectEncryption::Kms { key_id, bucket_key } => call
                .server_side_encryption(ServerSideEncryption::AwsKms)
                .set_ssekms_key_id(key_id.clone())
                .bucket_key_enabled(*bucket_key),
        };
        let mut call = call.customize();
        if let Some(timeouts) = timeouts {
            call = call.config_override(aws_sdk_s3::config::Builder::default().timeout_config(timeouts));
        }
        // The SHA-256 the claim check computed signs the request: the SDK would hash the payload
        // again for SigV4 (and a checksum given by the caller spares it the CRC32 of its own).
        if let Some(sha256) = &options.sha256 {
            call = call.interceptor(PrecomputedPayloadHash(sha256.clone()));
        }
        call.send().await.map_err(|err| map_sdk_error("s3", "PutObject", err))?;
        Ok(())
    }

    async fn get_object(
        &self,
        bucket: &str,
        key: &str,
        max_bytes: usize,
        expected_owner: Option<&str>,
        verify_checksum: bool,
    ) -> Result<Bytes> {
        let mut call = self
            .client
            .get_object()
            .bucket(bucket)
            .key(key)
            .set_expected_bucket_owner(expected_owner.map(str::to_string))
            .customize();
        if !verify_checksum {
            // By default the SDK asks S3 for the object's checksum and hashes what it downloads, on the
            // worker thread: about 0.4 ms per MB for the SHA-256 that `put_object` stores.
            call = call.config_override(
                aws_sdk_s3::config::Builder::default()
                    .response_checksum_validation(ResponseChecksumValidation::WhenRequired),
            );
        }
        let output = call.send().await.map_err(|err| map_sdk_error("s3", "GetObject", err))?;
        let length = output.content_length().and_then(|length| u64::try_from(length).ok());
        read_object(output.body, PayloadBuffer::new(length, max_bytes)?, length.unwrap_or(max_bytes as u64)).await
    }

    async fn delete_object(&self, bucket: &str, key: &str, expected_owner: Option<&str>) -> Result<()> {
        self.client
            .delete_object()
            .bucket(bucket)
            .key(key)
            .set_expected_bucket_owner(expected_owner.map(str::to_string))
            .send()
            .await
            .map_err(|err| map_sdk_error("s3", "DeleteObject", err))?;
        Ok(())
    }

    async fn presign_get(&self, bucket: &str, key: &str, ttl: Duration) -> Result<String> {
        let config = PresigningConfig::builder()
            .start_time(self.clock.now())
            .expires_in(ttl)
            .build()
            .map_err(|err| Error::config(format!("invalid presigned URL lifetime {ttl:?}: {err}")))?;
        let request = self
            .client
            .get_object()
            .bucket(bucket)
            .key(key)
            .presigned(config)
            .await
            .map_err(|err| map_sdk_error("s3", "PresignGetObject", err))?;
        Ok(request.uri().to_string())
    }

    async fn bucket_exists(&self, bucket: &str, expected_owner: Option<&str>) -> Result<bool> {
        let call =
            self.client.head_bucket().bucket(bucket).set_expected_bucket_owner(expected_owner.map(str::to_string));
        match call.send().await {
            Ok(_) => Ok(true),
            Err(err) => {
                let error = map_sdk_error("s3", "HeadBucket", err);
                match error.aws().map(|aws| (aws.kind, aws.status)) {
                    Some((AwsErrorKind::NotFound, _)) => Ok(false),
                    // S3 answered 403: the bucket exists but belongs to someone else / we lack
                    // ListBucket, or S3 does not know the credentials. Credentials that could not
                    // be loaded are access denied without an answer: nothing was checked.
                    Some((AwsErrorKind::AccessDenied, Some(_))) => {
                        self.denied_bucket_exists(bucket, expected_owner).await
                    }
                    _ => Err(error),
                }
            }
        }
    }

    async fn create_bucket(&self, bucket: &str) -> Result<()> {
        let region = self.client.config().region().map(ToString::to_string).unwrap_or_default();
        let mut call = self.client.create_bucket().bucket(bucket);
        if !region.is_empty() && region != "us-east-1" {
            call = call.create_bucket_configuration(
                CreateBucketConfiguration::builder()
                    .location_constraint(BucketLocationConstraint::from(region.as_str()))
                    .build(),
            );
        }
        match call.send().await {
            Ok(_) => Ok(()),
            Err(err) => {
                let error = map_sdk_error("s3", "CreateBucket", err);
                // Creating a bucket we already own is not an error for provisioning purposes.
                if error.aws().and_then(|aws| aws.code.as_deref()) == Some("BucketAlreadyOwnedByYou") {
                    Ok(())
                } else {
                    Err(error)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use aws_smithy_types::body::SdkBody;
    use time::macros::format_description;
    use time::{OffsetDateTime, PrimitiveDateTime};

    use super::*;
    use crate::backend::aws::answers::tests::{answering, connect};

    #[tokio::test]
    async fn payload_urls_are_signed_by_the_clock_of_s3() {
        for ahead in [7200, -7200] {
            let date = DateTime::from_secs(OffsetDateTime::now_utc().unix_timestamp() + ahead);
            let date = date.fmt(Format::HttpDate).unwrap();
            let (endpoint, _) = answering(&format!("200 OK\r\ndate: {date}\r\netag: \"1\""), "").await;
            let store = connect(endpoint).await.objects;
            store.put_object("b", "k", Bytes::from_static(b"x"), &PutOptions::default(), None).await.unwrap();
            let url = store.presign_get("b", "k", Duration::from_secs(60)).await.unwrap();
            let (_, signed_at) = url.split_once("X-Amz-Date=").unwrap();
            let format = format_description!("[year][month][day]T[hour][minute][second]Z");
            let signed_at = PrimitiveDateTime::parse(&signed_at[..16], format).unwrap().assume_utc();
            let off = (signed_at - OffsetDateTime::now_utc()).whole_seconds() - ahead;
            assert!(off.abs() < 30, "{off} s off");
        }
    }

    #[test]
    fn only_an_answer_of_s3_tells_its_clock() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let ahead = |status: u16, header: Option<&'static str>, by: i64| {
            let mut response = Response::new(status.try_into().unwrap(), SdkBody::empty());
            let date = DateTime::from_secs(1_800_000_000 + by).fmt(Format::HttpDate).unwrap();
            response.headers_mut().insert("date", date);
            if let Some(header) = header {
                response.headers_mut().insert(header, "1");
            }
            let clock = StoreClock(Arc::new(AtomicI64::new(7)));
            clock.read(&response, now);
            clock.0.load(Ordering::Relaxed)
        };
        assert_eq!(ahead(200, None, 60), 60);
        assert_eq!(ahead(200, None, -3600), -3600);
        assert_eq!(ahead(403, Some("x-amz-request-id"), 3600), 3600);
        assert_eq!(ahead(200, None, 59), 0, "small");
        assert_eq!(ahead(403, None, 3600), 7, "a proxy's");
        assert_eq!(ahead(200, Some("age"), 3600), 7, "from a cache");
    }
}
