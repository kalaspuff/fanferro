//! Mapping AWS SDK errors to [`AwsError`] with a retry-relevant classification.

use aws_smithy_runtime_api::client::result::SdkError;
use aws_smithy_runtime_api::http::Response as HttpResponse;
use aws_smithy_types::error::metadata::{ErrorMetadata, ProvideErrorMetadata};
use aws_types::request_id::RequestId;

use super::answers::{Incomplete, has_request_id, is_foreign};
use super::credentials::{Refused, error_chain, load_failure};
use crate::error::{AwsError, AwsErrorKind, Error, is_time_refusal};

/// Converts an SDK error into a classified [`Error::Aws`].
pub(crate) fn map_sdk_error<E>(service: &'static str, operation: &'static str, err: SdkError<E, HttpResponse>) -> Error
where
    E: ProvideErrorMetadata + std::error::Error + Send + Sync + 'static,
{
    let request_id = err.request_id().map(str::to_string);
    let status = err.raw_response().map(|response| response.status().as_u16());
    if let Some(failure) = load_failure(&err) {
        let message = Some(failure.to_string());
        return Error::from(AwsError {
            service,
            operation,
            kind: failure.kind,
            code: None,
            message,
            request_id,
            status,
        });
    }
    let (kind, code, message) = match &err {
        SdkError::ConstructionFailure(_) => (AwsErrorKind::InvalidRequest, None, Some(describe(&err))),
        SdkError::TimeoutError(_) => (AwsErrorKind::Timeout, None, Some(describe(&err))),
        SdkError::DispatchFailure(failure) => {
            let kind = if failure.is_timeout() { AwsErrorKind::Timeout } else { AwsErrorKind::Network };
            (kind, None, Some(describe(&err)))
        }
        SdkError::ResponseError(_) => {
            let message = error_chain(&err).find_map(|error| error.downcast_ref::<Incomplete>()).map_or_else(
                || format!("{} (HTTP {})", describe(&err), status.unwrap_or_default()),
                ToString::to_string,
            );
            (AwsErrorKind::Transient, None, Some(message))
        }
        SdkError::ServiceError(context) => {
            let service_error = context.err();
            let head = operation == "HeadBucket";
            let foreign = err.raw_response().is_some_and(|response| is_foreign(response, head));
            let code = service_error.code().filter(|_| !foreign).map(str::to_string);
            let mut message = service_error.message().map(str::to_string);
            let empty = service_error.source().is_some_and(|source| source.is::<ErrorMetadata>());
            // An answer without a body (S3's to `HeadBucket`) says nothing more: its cause is a struct of ids.
            if code.is_none() && (message.is_none() || foreign) {
                message = err.raw_response().and_then(|response| foreign_answer(response, service_error, empty, head));
            }
            let refused = err.raw_response().and_then(|response| response.extension::<Refused>());
            let kind = match refused {
                // Credentials that are loaded again: the next call gets others.
                Some(Refused { passes: true }) => AwsErrorKind::Transient,
                _ if foreign => AwsErrorKind::Transient,
                _ => classify(code.as_deref(), message.as_deref(), status),
            };
            (kind, code, message)
        }
        _ => (AwsErrorKind::Service, None, Some(describe(&err))),
    };
    Error::from(AwsError { service, operation, kind, code, message, request_id, status })
}

/// What to say of an answer without an error of AWS's, such as a proxy's page: its status, what it is, and what
/// the SDK could not make of it (`unread`: nothing). `None` for AWS's own answers without a body.
fn foreign_answer(
    response: &HttpResponse,
    error: &(dyn std::error::Error + 'static),
    unread: bool,
    head: bool,
) -> Option<String> {
    let status = response.status().as_u16();
    let blank = response.body().bytes().is_none_or(<[u8]>::is_empty);
    if blank && (has_request_id(response) || head && (400..500).contains(&status) && !is_foreign(response, head)) {
        return None;
    }
    let kind = response.headers().get("content-type").map(|kind| format!(" ({kind})")).unwrap_or_default();
    // The SDK reads a `404` to a `HEAD` as `NotFound`, which is what it is not.
    let cause = if unread || head { String::new() } else { format!(": {}", describe(error)) };
    Some(format!("HTTP {status}{kind} without an error of AWS's, perhaps from a proxy on the way to it{cause}"))
}

/// An error and what caused it, from the outside in. The SDK's `DisplayErrorContext` adds the debug
/// output of every struct in between, hundreds of characters that say the same again.
pub(super) fn describe(error: &(dyn std::error::Error + 'static)) -> String {
    let mut parts = Vec::new();
    let mut source = Some(error);
    while let Some(error) = source {
        let part = error.to_string();
        if parts.last() != Some(&part) {
            parts.push(part);
        }
        source = error.source();
    }
    parts.join(": ")
}

/// Classifies a service error code (and message/status as fallbacks).
pub(crate) fn classify(code: Option<&str>, message: Option<&str>, status: Option<u16>) -> AwsErrorKind {
    let full = code.unwrap_or_default();
    // SQS query-protocol codes look like "AWS.SimpleQueueService.NonExistentQueue".
    let short = full.rsplit('.').next().unwrap_or(full);
    let message_lower = message.unwrap_or_default().to_ascii_lowercase();
    // Signed too long ago, or in the future: the process was frozen, or its clock is wrong. The next request is
    // signed anew, by the time that the SDK learns from AWS's answers.
    if is_time_refusal(Some(short), &message_lower) {
        return AwsErrorKind::Transient;
    }
    match short {
        "QueueDoesNotExist"
        | "NonExistentQueue"
        | "NotFound"
        | "NotFoundException"
        | "ResourceNotFoundException"
        | "NoSuchKey"
        | "NoSuchBucket"
        | "NoSuchEntity" => AwsErrorKind::NotFound,
        "ReceiptHandleIsInvalid" | "InvalidReceiptHandle" | "MessageNotInflight" => AwsErrorKind::ReceiptHandleInvalid,
        "AccessDenied"
        | "AccessDeniedException"
        | "AuthorizationError"
        | "InvalidClientTokenId"
        | "UnrecognizedClientException"
        | "SignatureDoesNotMatch"
        | "ExpiredToken"
        | "ExpiredTokenException"
        | "InvalidSecurity"
        | "MissingAuthenticationToken"
        | "IncompleteSignature"
        | "OptInRequired"
        | "AuthFailure" => AwsErrorKind::AccessDenied,
        c if (c.starts_with("Kms") || c.starts_with("KMS")) && c.contains("Throttl") => AwsErrorKind::Throttling,
        c if c.starts_with("Kms") || c.starts_with("KMS") => AwsErrorKind::Kms,
        // SQS's codes for the queue's key; its "KMS.AccessDeniedException" is an access error, above.
        "DisabledException" | "InvalidStateException" | "InvalidKeyUsageException" if full.starts_with("KMS.") => {
            AwsErrorKind::Kms
        }
        "Throttling"
        | "ThrottlingException"
        | "ThrottledException"
        | "Throttled"
        | "RequestThrottled"
        | "RequestThrottledException"
        | "TooManyRequestsException"
        | "RequestLimitExceeded"
        | "SlowDown"
        | "PriorRequestNotComplete"
        | "BandwidthLimitExceeded"
        | "OverLimit"
        // SQS refuses these for 60 seconds after a queue was deleted, or purged: retry later.
        | "QueueDeletedRecently"
        | "PurgeQueueInProgress" => AwsErrorKind::Throttling,
        "RequestTimeout" | "RequestTimeoutException" => AwsErrorKind::Timeout,
        "InternalError"
        | "InternalFailure"
        | "ServiceUnavailable"
        | "InternalErrorException"
        | "ServiceUnavailableException"
        | "InternalServerError" => AwsErrorKind::Transient,
        "InvalidParameterValue" | "InvalidParameter" | "InvalidParameterException"
            if message_lower.contains("receipt handle") || message_lower.contains("receipthandle") =>
        {
            AwsErrorKind::ReceiptHandleInvalid
        }
        "InvalidParameter"
        | "InvalidParameterValue"
        | "InvalidParameterException"
        // SNS, for message attributes (docs/parity M12); batch entries carry no status to go by.
        | "ParameterValueInvalid"
        | "InvalidAttributeName"
        | "InvalidAttributeValue"
        | "InvalidMessageContents"
        | "ValidationError"
        | "ValidationException"
        | "MissingParameter"
        | "InvalidBatchEntryId"
        | "TooManyEntriesInBatchRequest"
        | "BatchRequestTooLong"
        | "BatchEntryIdsNotDistinct"
        | "EmptyBatchRequest"
        | "UnsupportedOperation"
        | "QueueAlreadyExists"
        | "QueueNameExists"
        | "InvalidAddress"
        | "InvalidAction"
        | "MalformedQueryString" => AwsErrorKind::InvalidRequest,
        _ => match status {
            Some(404) => AwsErrorKind::NotFound,
            Some(403 | 401) => AwsErrorKind::AccessDenied,
            Some(429) => AwsErrorKind::Throttling,
            Some(500..=599) => AwsErrorKind::Transient,
            Some(400) if full.starts_with("KMS.") => AwsErrorKind::Kms,
            Some(400..=499) => AwsErrorKind::InvalidRequest,
            _ => AwsErrorKind::Service,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use aws_config::BehaviorVersion;
    use aws_config::retry::RetryConfig;
    use aws_credential_types::Credentials;
    use aws_types::region::Region;

    use super::super::credential_source::Exchange;
    use super::super::credentials::{Cache, LoadFailure, Refusals, Source};
    use super::*;
    use crate::events::EventBus;

    /// A source without credentials, and how long it takes to say so.
    #[derive(Debug)]
    struct Failing(LoadFailure, Duration);

    #[async_trait::async_trait]
    impl Source for Failing {
        async fn load(&self, _: &Exchange, _: bool) -> Result<Credentials, LoadFailure> {
            tokio::time::sleep(self.1).await;
            Err(self.0.clone())
        }
    }

    fn failing(failure: LoadFailure, after: Duration) -> Cache {
        Cache::new(Failing(failure, after), Arc::new(EventBus::new(8)))
    }

    /// The error of a call whose source fails `after` a while, and how long it tried.
    async fn call_with(failure: LoadFailure, after: Duration, attempts: u32) -> (Error, Duration) {
        let credentials = failing(failure, after);
        let config = aws_sdk_sqs::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .endpoint_url("http://127.0.0.1:9") // never reached: the request is not signed
            .credentials_provider(Credentials::new("", "", None, None, "chain"))
            .identity_cache(credentials.clone())
            .retry_classifier(Refusals(Some(credentials.clone())))
            .interceptor(Refusals(Some(credentials)))
            .retry_config(RetryConfig::standard().with_max_attempts(attempts))
            .build();
        let started = tokio::time::Instant::now();
        let error = aws_sdk_sqs::Client::from_conf(config).get_queue_url().queue_name("q").send().await.unwrap_err();
        (map_sdk_error("sqs", "GetQueueUrl", error), started.elapsed())
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_without_credentials_says_whether_retrying_helps() {
        for (failure, retries) in [
            (LoadFailure::lasting("run `aws sso login`"), false),
            (LoadFailure::passing("the container credentials endpoint answered 500"), true),
            // It took half a minute already.
            (LoadFailure::timed_out("AWS STS did not answer in time"), false),
        ] {
            let (error, took) = call_with(failure.clone(), Duration::ZERO, 3).await;
            let aws = error.aws().unwrap();
            assert_eq!((aws.kind, aws.status), (failure.kind, None), "{error:?}");
            assert_eq!(aws.message.as_deref(), Some(&*format!("cannot load AWS credentials: {}", failure.message)));
            assert_eq!(!took.is_zero(), retries, "{error}: {took:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_call_does_not_wait_for_ever_for_a_source_that_fails_slowly() {
        let failure = LoadFailure::passing("the container credentials endpoint answered 500");
        let (_, took) = call_with(failure, Duration::from_secs(12), 10).await;
        assert!((24..30).contains(&took.as_secs()), "{took:?}");
    }

    /// Messages reach people through logs and `str(error)`: they held the debug output of the SDK's structs.
    #[tokio::test]
    async fn messages_say_what_went_wrong_without_dumps() {
        let message = |error: &Error| error.aws().and_then(|aws| aws.message.clone()).unwrap_or_default();

        // An address that refuses connections, and a server whose answer is not one of AWS's.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let answering = listener.local_addr().unwrap();
        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            while let Ok((mut stream, _)) = listener.accept().await {
                let _ = stream.read(&mut [0; 4096]).await;
                let page = b"HTTP/1.1 502 Bad Gateway\r\ncontent-length: 6\r\nconnection: close\r\n\r\n<html>";
                let _ = stream.write_all(page).await;
            }
        });
        for (address, expected) in
            [("127.0.0.1:9".to_string(), "refused"), (answering.to_string(), "HTTP 502 without an error of AWS's")]
        {
            let config = aws_sdk_sqs::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .endpoint_url(format!("http://{address}"))
                .credentials_provider(aws_credential_types::Credentials::new("a", "b", None, None, "test"))
                .retry_config(RetryConfig::disabled())
                .build();
            let error =
                aws_sdk_sqs::Client::from_conf(config).get_queue_url().queue_name("q").send().await.unwrap_err();
            let message = message(&map_sdk_error("sqs", "GetQueueUrl", error));
            assert!(message.contains(expected), "{message}");
            assert!(!message.contains(" { ") && !message.contains("DispatchFailure("), "{message}");
        }
    }

    /// S3 answers `HeadBucket` without a body: what the SDK makes of it is a struct of request ids.
    #[tokio::test]
    async fn an_empty_answer_adds_no_message() {
        // 301: the bucket is in another region.
        for (status, kind) in [(403, AwsErrorKind::AccessDenied), (301, AwsErrorKind::Service)] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                while let Ok((mut stream, _)) = listener.accept().await {
                    let _ = stream.read(&mut [0; 4096]).await;
                    let answer = format!(
                        "HTTP/1.1 {status} Nothing\r\nx-amz-request-id: R1\r\nx-amz-id-2: I2\r\n\
                    content-length: 0\r\nconnection: close\r\n\r\n"
                    );
                    let _ = stream.write_all(answer.as_bytes()).await;
                }
            });
            let config = aws_sdk_s3::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .endpoint_url(format!("http://{address}"))
                .force_path_style(true)
                .credentials_provider(aws_credential_types::Credentials::new("a", "b", None, None, "test"))
                .retry_config(RetryConfig::disabled())
                .build();
            let error = aws_sdk_s3::Client::from_conf(config).head_bucket().bucket("b").send().await.unwrap_err();
            let error = map_sdk_error("s3", "HeadBucket", error);
            let aws = error.aws().unwrap();
            assert_eq!((aws.kind, aws.status, aws.message.as_deref()), (kind, Some(status), None));
            assert_eq!(aws.request_id.as_deref(), Some("R1"));
        }
    }

    #[tokio::test]
    async fn a_bucket_is_not_found_without_credentials() {
        use crate::backend::ObjectStoreApi;

        // S3 answers 403 for a bucket of another account: it exists. Without credentials nothing
        // was asked, so provisioning must not report the bucket as found.
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .endpoint_url("http://127.0.0.1:9")
            .force_path_style(true)
            .credentials_provider(Credentials::new("", "", None, None, "chain"))
            .identity_cache(failing(LoadFailure::lasting("no credentials"), Duration::ZERO))
            .retry_config(RetryConfig::disabled());
        let store = super::super::AwsObjectStore::new(config);
        let error = store.bucket_exists("payloads", None).await.unwrap_err();
        assert_eq!(error.aws().map(|aws| aws.kind), Some(AwsErrorKind::AccessDenied), "{error:?}");
    }

    #[test]
    fn a_refusal_for_the_time_of_the_signature_passes() {
        let expired =
            "Signature expired: 20260101T000000Z is now earlier than 20260101T000500Z (20260101T001000Z - 5 min.)";
        let ahead = "Signature not yet current: 20260101T001000Z is still later than 20260101T000500Z (20260101T000000Z + 5 min.)";
        for code in ["InvalidSignatureException", "SignatureDoesNotMatch"] {
            for (message, kind) in [
                (expired, AwsErrorKind::Transient),
                (ahead, AwsErrorKind::Transient),
                ("The request signature we calculated does not match", AwsErrorKind::AccessDenied),
            ] {
                assert_eq!(classify(Some(code), Some(message), Some(403)), kind, "{code}: {message}");
            }
        }
        assert_eq!(classify(Some("RequestTimeTooSkewed"), None, Some(403)), AwsErrorKind::Transient);
    }

    #[test]
    fn classifies_common_codes() {
        assert_eq!(classify(Some("AWS.SimpleQueueService.NonExistentQueue"), None, Some(400)), AwsErrorKind::NotFound);
        assert_eq!(classify(Some("QueueDoesNotExist"), None, None), AwsErrorKind::NotFound);
        assert_eq!(classify(Some("NotFound"), None, Some(404)), AwsErrorKind::NotFound);
        assert_eq!(classify(Some("ThrottlingException"), None, Some(400)), AwsErrorKind::Throttling);
        assert_eq!(classify(Some("KMSThrottlingException"), None, None), AwsErrorKind::Throttling);
        for code in
            ["KmsDisabled", "KMS.DisabledException", "KMS.InvalidStateException", "KMS.InvalidKeyUsageException"]
        {
            assert_eq!(classify(Some(code), None, Some(400)), AwsErrorKind::Kms, "{code}");
        }
        // Applications catch AccessDeniedError and ResourceNotFoundError for these.
        assert_eq!(classify(Some("KMS.UnavailableException"), None, Some(400)), AwsErrorKind::Kms);
        assert_eq!(classify(Some("KMS.AccessDeniedException"), None, Some(400)), AwsErrorKind::AccessDenied);
        assert_eq!(classify(Some("KMS.OptInRequired"), None, Some(403)), AwsErrorKind::AccessDenied);
        assert_eq!(classify(Some("KMS.NotFoundException"), None, Some(400)), AwsErrorKind::NotFound);
        assert_eq!(classify(Some("KMS.ThrottlingException"), None, None), AwsErrorKind::Throttling);
        assert_eq!(classify(Some("AuthorizationError"), None, Some(403)), AwsErrorKind::AccessDenied);
        // A clock that was wrong: nothing about the message, although AWS answers 400.
        assert_eq!(classify(Some("RequestExpired"), None, Some(400)), AwsErrorKind::Transient);
        assert_eq!(classify(Some("ReceiptHandleIsInvalid"), None, None), AwsErrorKind::ReceiptHandleInvalid);
        assert_eq!(
            classify(
                Some("InvalidParameterValue"),
                Some("Value x for parameter ReceiptHandle is invalid. Reason: The receipt handle has expired."),
                Some(400)
            ),
            AwsErrorKind::ReceiptHandleInvalid
        );
        assert_eq!(classify(Some("InvalidParameterValue"), Some("bad"), Some(400)), AwsErrorKind::InvalidRequest);
        assert_eq!(
            classify(
                Some("ParameterValueInvalid"),
                Some("Message attribute 'n' number value [1E+126] scale must be 10^-128 and 10^126."),
                None
            ),
            AwsErrorKind::InvalidRequest
        );
        // Refused for 60 seconds after a delete or a purge (docs/parity Q7, Q8): retrying later helps.
        assert_eq!(
            classify(Some("AWS.SimpleQueueService.QueueDeletedRecently"), None, Some(400)),
            AwsErrorKind::Throttling
        );
        assert_eq!(
            classify(Some("AWS.SimpleQueueService.PurgeQueueInProgress"), None, Some(403)),
            AwsErrorKind::Throttling
        );
        assert_eq!(classify(Some("Weird"), None, Some(503)), AwsErrorKind::Transient);
        assert_eq!(classify(None, None, Some(429)), AwsErrorKind::Throttling);
        assert_eq!(classify(None, None, None), AwsErrorKind::Service);
    }
}
