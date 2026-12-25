//! Tells answers that AWS did not give from those it did.
//!
//! A proxy, a load balancer or a captive portal between fanferro and AWS may answer in AWS's place: with
//! nothing at all, or with a page of its own. An error status is an error to the SDK whatever comes with it.
//! With `200 OK` it fills in what it finds, which for some operations is an output without
//! anything in it: a message that was never stored would count as sent, and the original of one that was to be
//! dead-lettered be deleted. The SDK also takes an XML answer that it cannot parse for an error of the
//! service, which it does not try again.
//!
//! [`Answers`] looks for what AWS always puts in the answer of an operation. A call without it fails like one whose
//! connection broke off: it is tried again, and nobody knows whether AWS got it.

use std::fmt;

use aws_sdk_s3::operation::create_bucket::CreateBucketOutput;
use aws_sdk_s3::operation::delete_object::DeleteObjectOutput;
use aws_sdk_s3::operation::get_object::GetObjectOutput;
use aws_sdk_s3::operation::head_bucket::{HeadBucketError, HeadBucketOutput};
use aws_sdk_s3::operation::put_object::PutObjectOutput;
use aws_sdk_sns::operation::create_topic::CreateTopicOutput;
use aws_sdk_sns::operation::get_topic_attributes::GetTopicAttributesOutput;
use aws_sdk_sns::operation::publish::PublishOutput;
use aws_sdk_sns::operation::publish_batch::PublishBatchOutput;
use aws_sdk_sns::operation::subscribe::SubscribeOutput;
use aws_sdk_sqs::operation::change_message_visibility_batch::ChangeMessageVisibilityBatchOutput;
use aws_sdk_sqs::operation::create_queue::CreateQueueOutput;
use aws_sdk_sqs::operation::delete_message_batch::DeleteMessageBatchOutput;
use aws_sdk_sqs::operation::get_queue_attributes::GetQueueAttributesOutput;
use aws_sdk_sqs::operation::get_queue_url::GetQueueUrlOutput;
use aws_sdk_sqs::operation::send_message::SendMessageOutput;
use aws_sdk_sqs::operation::send_message_batch::SendMessageBatchOutput;
use aws_sdk_sts::operation::get_caller_identity::GetCallerIdentityOutput;
use aws_smithy_runtime_api::box_error::BoxError;
use aws_smithy_runtime_api::client::interceptors::Intercept;
use aws_smithy_runtime_api::client::interceptors::context::{
    AfterDeserializationInterceptorContextRef, InterceptorContext, Output,
};
use aws_smithy_runtime_api::client::retries::classifiers::{ClassifyRetry, RetryAction, RetryClassifierPriority};
use aws_smithy_runtime_api::client::runtime_components::RuntimeComponents;
use aws_smithy_runtime_api::http::Response;
use aws_smithy_types::config_bag::ConfigBag;
use aws_smithy_types::error::metadata::{ErrorMetadata, ProvideErrorMetadata};

use super::credentials::error_chain;
use crate::error::is_time_refusal;

/// An answer without what AWS always says.
#[derive(Debug)]
pub(super) struct Incomplete {
    status: u16,
    missing: &'static str,
}

impl fmt::Display for Incomplete {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { status, missing } = self;
        write!(f, "HTTP {status} without {missing}: not an answer of AWS's, but perhaps of a proxy on the way to it")
    }
}

impl std::error::Error for Incomplete {}

/// Refuses answers that are not AWS's, and has their calls tried again.
#[derive(Clone, Copy, Debug)]
pub(super) struct Answers;

/// What an output lacks that AWS always says. Outputs that may be empty are left alone.
fn missing(output: &Output, response: &Response) -> Option<&'static str> {
    fn text(value: Option<&str>) -> bool {
        value.is_none_or(str::is_empty)
    }
    macro_rules! check {
        ($($kind:ty: |$output:ident| $lacks:expr => $missing:literal,)*) => {
            $(if let Some($output) = output.downcast_ref::<$kind>() {
                return $lacks.then_some($missing);
            })*
        };
    }
    check! {
        SendMessageOutput: |it| text(it.message_id()) => "the message's id",
        SendMessageBatchOutput: |it| it.successful.is_empty() && it.failed.is_empty() => "a result",
        DeleteMessageBatchOutput: |it| it.successful.is_empty() && it.failed.is_empty() => "a result",
        ChangeMessageVisibilityBatchOutput: |it| it.successful.is_empty() && it.failed.is_empty() => "a result",
        GetQueueUrlOutput: |it| text(it.queue_url()) => "the queue's URL",
        CreateQueueOutput: |it| text(it.queue_url()) => "the queue's URL",
        // fanferro always asks for all of them.
        GetQueueAttributesOutput: |it| it.attributes().is_none_or(|all| all.is_empty()) => "the queue's attributes",
        PublishOutput: |it| text(it.message_id()) => "the message's id",
        PublishBatchOutput: |it| it.successful().is_empty() && it.failed().is_empty() => "a result",
        CreateTopicOutput: |it| text(it.topic_arn()) => "the topic's ARN",
        SubscribeOutput: |it| text(it.subscription_arn()) => "the subscription's ARN",
        GetTopicAttributesOutput: |it| it.attributes().is_none_or(|all| all.is_empty()) => "the topic's attributes",
        // Web servers have ETags too, but S3 says nothing else.
        PutObjectOutput: |it| text(it.e_tag()) || is_page(response) => "the object's ETag",
        GetObjectOutput: |it| text(it.e_tag()) => "the object's ETag",
        GetCallerIdentityOutput: |it| text(it.account()) => "the account",
        // Without a body, and other stores than AWS's give no request id: only of a page it is certain that it is
        // not theirs.
        // (`HeadBucket` never has one. A bucket that is not there is found out by the first upload.)
        HeadBucketOutput: |_it| false => "",
        CreateBucketOutput: |_it| is_page(response) => "a request id",
        DeleteObjectOutput: |_it| is_page(response) => "a request id",
    }
    // Of the others some say nothing (`{}` for a queue without messages, or for one whose attributes were set),
    // but always for which request.
    (!has_request_id(response) && (is_blank(response) || is_page(response))).then_some("a request id")
}

fn is_blank(response: &Response) -> bool {
    response.body().bytes().is_some_and(|body| body.trim_ascii().is_empty())
}

/// Whether AWS says for which request an answer is.
pub(super) fn has_request_id(response: &Response) -> bool {
    ["x-amzn-requestid", "x-amz-request-id"].iter().any(|name| response.headers().contains_key(*name))
}

fn is_page(response: &Response) -> bool {
    let body = response.body().bytes().unwrap_or_default().trim_ascii_start();
    let starts = |tag: &[u8]| body.get(..tag.len()).is_some_and(|start| start.eq_ignore_ascii_case(tag));
    starts(b"<html") || starts(b"<!doctype")
}

/// Whether a refusal is no word of AWS's about the call: a status of success with something that the SDK cannot
/// read, `408`, with which load balancers end a request that came too slowly, a redirection to a page, or a refusal
/// that names neither a request nor an error. A proxy's `404` says nothing about a queue, nor its `403` about
/// permissions.
///
/// It goes by the answer, not by the error that the SDK made of it, which has a code for S3's `404` without a body, and
/// for whatever a gateway calls `code` in its own JSON.
///
/// `head`: the call was a `HEAD`, whose answers have no body to say more in (and other stores than AWS's give no
/// request id).
pub(super) fn is_foreign(response: &Response, head: bool) -> bool {
    match response.status().as_u16() {
        200..300 | 408 => !has_error(response),
        // Whoever says so means this request, and will again: it is too large. `429` passes as it is.
        413 | 414 | 429 | 431 => false,
        400..500 if head => !has_request_id(response) && has_page_type(response),
        400..500 => !has_request_id(response) && !has_error(response),
        300..400 => !has_request_id(response) && !has_error(response),
        _ => false,
    }
}

/// Whether an answer has an error as SQS, SNS, S3 and STS (and services that speak like them) word it.
fn has_error(response: &Response) -> bool {
    let body = response.body().bytes().unwrap_or_default();
    let says = |text: &[u8]| body.windows(text.len()).any(|part| part == text);
    ["x-amzn-errortype", "x-amzn-query-error"].iter().any(|name| response.headers().contains_key(*name))
        || says(b"\"__type\"")
        || (says(b"<Error") && says(b"<Code>"))
}

fn has_page_type(response: &Response) -> bool {
    response.headers().get("content-type").is_some_and(|kind| kind.starts_with("text/html"))
}

impl Intercept for Answers {
    fn name(&self) -> &'static str {
        "fanferro::Answers"
    }

    fn read_after_deserialization(
        &self,
        context: &AfterDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        if let Ok(output) = context.output_or_error()
            && let Some(missing) = missing(output, context.response())
        {
            return Err(Incomplete { status: context.response().status().as_u16(), missing }.into());
        }
        Ok(())
    }
}

impl ClassifyRetry for Answers {
    fn name(&self) -> &'static str {
        "fanferro::Answers"
    }

    fn priority(&self) -> RetryClassifierPriority {
        RetryClassifierPriority::run_after(RetryClassifierPriority::transient_error_classifier())
    }

    fn classify_retry(&self, context: &InterceptorContext) -> RetryAction {
        let Some(Err(error)) = context.output_or_error() else { return RetryAction::NoActionIndicated };
        let Some(response) = context.response() else { return RetryAction::NoActionIndicated };
        let status = response.status().as_u16();
        let foreign = if error.is_operation_error() {
            let metadata = error_chain(error).find_map(|error| error.downcast_ref::<ErrorMetadata>());
            let code = metadata.and_then(ProvideErrorMetadata::code);
            let message = metadata.and_then(ProvideErrorMetadata::message).unwrap_or_default();
            // The SDK tries again when this host's clock is wrong, but not once it is right again: it signs by what
            // it learned before, and takes the refusal for one of the keys.
            let head =
                error.as_operation_error().is_some_and(|error| error.downcast_ref::<HeadBucketError>().is_some());
            is_foreign(response, head) || is_time_refusal(code, &message.to_ascii_lowercase())
        } else {
            // It lacks something, or the SDK could not read it.
            !error.is_timeout_error() && !error.is_connector_error() && (200..300).contains(&status)
        };
        if foreign { RetryAction::transient_error() } else { RetryAction::NoActionIndicated }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use bytes::Bytes;
    use futures::future::{BoxFuture, FutureExt};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    use crate::backend::aws::{AwsConfig, RetrySettings, StaticCredentials, connect_for_test};
    use crate::backend::{Backend, PublishRequest, PutOptions, ReceiveRequest, SendRequest, VisibilityChange};
    use crate::error::{AwsErrorKind, Error};

    /// A server that gives every request the same answer, and counts them.
    pub(in crate::backend::aws) async fn answering(status: &str, body: &'static str) -> (String, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        let answer = format!("HTTP/1.1 {status}\r\ncontent-length: {}\r\n\r\n{body}", body.len());
        tokio::spawn(async move {
            while let Ok((connection, _)) = listener.accept().await {
                let (requests, answer) = (counted.clone(), answer.clone());
                tokio::spawn(async move {
                    let mut connection = BufReader::new(connection);
                    loop {
                        let mut length = 0;
                        loop {
                            let mut line = String::new();
                            if connection.read_line(&mut line).await.unwrap_or(0) == 0 {
                                return;
                            }
                            if line.trim_end().is_empty() {
                                break;
                            }
                            if let Some((name, value)) = line.split_once(':')
                                && name.eq_ignore_ascii_case("content-length")
                            {
                                length = value.trim().parse().unwrap();
                            }
                        }
                        connection.read_exact(&mut vec![0; length]).await.unwrap();
                        requests.fetch_add(1, Ordering::SeqCst);
                        connection.get_mut().write_all(answer.as_bytes()).await.unwrap();
                    }
                });
            }
        });
        (format!("http://{address}"), requests)
    }

    pub(in crate::backend::aws) async fn connect(endpoint: String) -> Backend {
        let config = AwsConfig {
            region: Some("us-east-1".into()),
            endpoint_url: Some(endpoint),
            credentials: Some(StaticCredentials {
                access_key_id: "test".into(),
                secret_access_key: "test".into(),
                session_token: None,
            }),
            retry: RetrySettings {
                max_attempts: 3,
                initial_backoff: 0.001,
                max_backoff: 0.001,
                ..RetrySettings::default()
            },
            ..AwsConfig::default()
        };
        connect_for_test(&config).await.unwrap()
    }

    type Call<'a> = (&'static str, BoxFuture<'a, Result<(), Error>>);

    /// Every operation whose answer always says something, if only for which request it is.
    fn calls(backend: &Backend) -> Vec<Call<'_>> {
        fn receive() -> ReceiveRequest {
            ReceiveRequest {
                queue_url: "http://sqs/1/q".into(),
                max_messages: 10,
                wait_time: Duration::ZERO,
                visibility_timeout: None,
                attempt_id: None,
                repeats: false,
                unanswered: None,
            }
        }
        let sqs = &backend.sqs;
        let sns = &backend.sns;
        let s3 = &backend.objects;
        let url = "http://sqs/1/q";
        let arn = "arn:aws:sns:us-east-1:1:t";
        let message = || SendRequest { body: "x".into(), ..SendRequest::default() };
        let notice = || PublishRequest { message: "x".into(), ..PublishRequest::default() };
        let hidden = || VisibilityChange { receipt_handle: "h".into(), timeout: Duration::ZERO };
        vec![
            ("SendMessage", async move { sqs.send_message(url, message()).await.map(drop) }.boxed()),
            ("SendMessageBatch", async move { sqs.send_message_batch(url, vec![message()]).await.map(drop) }.boxed()),
            ("ReceiveMessage", async move { sqs.receive_messages(receive()).await.map(drop) }.boxed()),
            ("DeleteMessageBatch", async { sqs.delete_message_batch(url, vec!["h".into()]).await.map(drop) }.boxed()),
            (
                "ChangeMessageVisibilityBatch",
                async move { sqs.change_visibility_batch(url, vec![hidden()]).await.map(drop) }.boxed(),
            ),
            ("GetQueueUrl", async { sqs.get_queue_url("q", None).await.map(drop) }.boxed()),
            (
                "CreateQueue",
                async { sqs.create_queue("q", &Default::default(), &Default::default()).await.map(drop) }.boxed(),
            ),
            (
                "CreateTopic",
                async { sns.create_topic("t", &Default::default(), &Default::default()).await.map(drop) }.boxed(),
            ),
            ("Subscribe", async { sns.subscribe(arn, "sqs", arn, &Default::default()).await.map(drop) }.boxed()),
            ("GetQueueAttributes", async { sqs.get_queue_attributes(url).await.map(drop) }.boxed()),
            (
                "SetQueueAttributes",
                async { sqs.set_queue_attributes(url, &[("Policy".to_string(), String::new())].into()).await }.boxed(),
            ),
            ("PurgeQueue", async { sqs.purge_queue(url).await }.boxed()),
            ("DeleteQueue", async { sqs.delete_queue(url).await }.boxed()),
            ("Unsubscribe", async { sns.unsubscribe(arn).await }.boxed()),
            ("DeleteTopic", async { sns.delete_topic(arn).await }.boxed()),
            ("Publish", async move { sns.publish(arn, notice()).await.map(drop) }.boxed()),
            ("PublishBatch", async move { sns.publish_batch(arn, vec![notice()]).await.map(drop) }.boxed()),
            ("GetTopicAttributes", async { sns.get_topic_attributes(arn).await.map(drop) }.boxed()),
            (
                "PutObject",
                async { s3.put_object("b", "k", Bytes::from_static(b"x"), &PutOptions::default(), None).await }.boxed(),
            ),
            ("GetObject", async { s3.get_object("b", "k", 100, None, false).await.map(drop) }.boxed()),
            ("GetCallerIdentity", async { backend.identity.account_id().await.map(drop) }.boxed()),
        ]
    }

    /// Asserts that every call fails with an error that says so and may pass, after three attempts.
    async fn assert_none_counts(status: &str, body: &'static str) {
        let (endpoint, requests) = answering(status, body).await;
        let backend = connect(endpoint).await;
        for (operation, call) in calls(&backend) {
            requests.store(0, Ordering::SeqCst);
            let error = call.await.expect_err(operation);
            let aws = error.aws().unwrap_or_else(|| panic!("{operation}: {error:?}"));
            assert_eq!((aws.operation, aws.kind), (operation, AwsErrorKind::Transient), "{error}");
            assert!(error.to_string().contains("HTTP 200"), "{operation}: {error}");
            // A visibility change is never sent again by the SDK.
            let attempts = if operation == "ChangeMessageVisibilityBatch" { 1 } else { 3 };
            assert_eq!(requests.load(Ordering::SeqCst), attempts, "{operation}");
        }
    }

    #[tokio::test]
    async fn a_blank_answer_is_not_taken_for_success() {
        assert_none_counts("200 OK", "").await;
        assert_none_counts("200 OK", "\r\n").await;
    }

    #[tokio::test]
    async fn an_answer_without_what_aws_says_is_not_taken_for_success() {
        let (endpoint, _) = answering("200 OK", "{}").await;
        // A queue without messages.
        let backend = connect(endpoint).await;
        // What says nothing else is not refused: other services that speak SQS may give no request id.
        let silent =
            ["ReceiveMessage", "SetQueueAttributes", "PurgeQueue", "DeleteQueue", "Unsubscribe", "DeleteTopic"];
        for (operation, call) in calls(&backend) {
            assert_eq!(call.await.is_ok(), silent.contains(&operation), "{operation}");
        }
    }

    #[tokio::test]
    async fn a_page_is_not_taken_for_success() {
        assert_none_counts("200 OK", "<html><body>Please log in</body></html>").await;
    }

    #[tokio::test]
    async fn a_page_is_no_answer_of_a_store() {
        // Web servers have ETags too.
        let (endpoint, _) = answering("200 OK\r\netag: \"1\"", "<!DOCTYPE html><html>").await;
        let page = connect(endpoint).await.objects;
        // Stores other than S3 may answer without a body or a request id.
        let (endpoint, _) = answering("200 OK\r\netag: \"1\"", "").await;
        let store = connect(endpoint).await.objects;
        for (objects, stored) in [(page, false), (store, true)] {
            for result in [
                objects.put_object("b", "k", Bytes::new(), &PutOptions::default(), None).await,
                objects.create_bucket("b").await,
                objects.delete_object("b", "k", None).await,
            ] {
                assert_eq!(result.is_ok(), stored, "{result:?}");
                assert!(result.err().is_none_or(|error| error.is_retryable()));
            }
        }
    }

    #[tokio::test]
    async fn a_redirection_to_a_portal_is_tried_again_and_one_of_aws_is_not() {
        for (headers, attempts) in [("", 3), ("\r\nx-amz-request-id: 1", 1)] {
            let (endpoint, requests) = answering(&format!("302 Found\r\nlocation: /login{headers}"), "").await;
            let error = connect(endpoint).await.sqs.get_queue_url("q", None).await.unwrap_err();
            assert_eq!(error.is_retryable(), attempts > 1, "{error}");
            assert_eq!(requests.load(Ordering::SeqCst), attempts, "{headers}");
        }
    }

    #[tokio::test]
    async fn a_request_that_a_load_balancer_gave_up_on_is_sent_again() {
        let (endpoint, requests) = answering("408 Request Timeout", "<html>").await;
        let error = connect(endpoint).await.sqs.get_queue_url("q", None).await.unwrap_err();
        assert!(error.is_retryable(), "{error}");
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    /// A proxy that says so for a minute must not end a consumer, or have a message dead-lettered.
    #[tokio::test]
    async fn a_refusal_that_is_not_of_aws_says_nothing_about_the_call() {
        for status in ["400 Bad Request", "401 Unauthorized", "403 Forbidden", "404 Not Found", "407 Proxy"] {
            for body in ["<html><body>No such host</body></html>", "{\"code\": \"no_route\"}", ""] {
                let (endpoint, requests) = answering(status, body).await;
                let backend = connect(endpoint).await;
                for (operation, call) in calls(&backend) {
                    requests.store(0, Ordering::SeqCst);
                    let error = call.await.expect_err(operation);
                    let kind = error.aws().map(|aws| aws.kind);
                    assert_eq!(kind, Some(AwsErrorKind::Transient), "{operation}, {status} {body:?}: {error}");
                    assert!(error.to_string().contains("without an error of AWS's"), "{operation}: {error}");
                    // A visibility change is never sent again by the SDK.
                    let attempts = if operation == "ChangeMessageVisibilityBatch" { 1 } else { 3 };
                    assert_eq!(requests.load(Ordering::SeqCst), attempts, "{operation}, {status} {body:?}");
                }
            }
        }
    }

    #[tokio::test]
    async fn a_refusal_of_aws_is_believed_at_once() {
        const DENIED: &str =
            "<ErrorResponse><Error><Code>AccessDenied</Code><Message>no</Message></Error></ErrorResponse>";
        const MISSING: &str =
            "<ErrorResponse><Error><Code>NotFound</Code><Message>no</Message></Error></ErrorResponse>";
        for (status, body, kind) in [
            // Only a request id says that it is AWS's.
            ("404 Not Found\r\nx-amzn-requestid: 1", "", AwsErrorKind::NotFound),
            ("403 Forbidden\r\nx-amz-request-id: 1", "<Oops/>", AwsErrorKind::AccessDenied),
            // Only a code does: other services that speak SNS and S3 may give no request id.
            ("403 Forbidden", DENIED, AwsErrorKind::AccessDenied),
            // One that the SDK has a type for.
            ("404 Not Found", MISSING, AwsErrorKind::NotFound),
            // Too large for whoever says so, and it stays that.
            ("413 Content Too Large", "<html>", AwsErrorKind::InvalidRequest),
        ] {
            let (endpoint, requests) = answering(status, body).await;
            let error =
                connect(endpoint).await.sns.get_topic_attributes("arn:aws:sns:us-east-1:1:t").await.unwrap_err();
            assert_eq!(error.aws().map(|aws| aws.kind), Some(kind), "{status}: {error}");
            assert_eq!(requests.load(Ordering::SeqCst), 1, "{status}");
        }
    }

    #[tokio::test]
    async fn an_error_that_the_sdk_knows_is_believed_at_once_without_a_request_id() {
        let queue = r#"{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no"}"#;
        let (endpoint, requests) = answering("400 Bad Request", queue).await;
        let error = connect(endpoint).await.sqs.get_queue_url("q", None).await.unwrap_err();
        assert!(error.is_not_found(), "{error}");
        let (endpoint, more) = answering("404 Not Found", "<Error><Code>NoSuchKey</Code></Error>").await;
        let error = connect(endpoint).await.objects.get_object("b", "k", 9, None, false).await.unwrap_err();
        assert!(error.is_not_found(), "{error}");
        assert_eq!((requests.load(Ordering::SeqCst), more.load(Ordering::SeqCst)), (1, 1));
    }

    #[tokio::test]
    async fn a_bucket_of_a_store_that_gives_no_request_ids_is_not_there() {
        let (endpoint, requests) = answering("404 Not Found", "").await;
        assert!(!connect(endpoint).await.objects.bucket_exists("b", None).await.unwrap());
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        for status in ["404 Not Found", "403 Forbidden"] {
            let (endpoint, _) = answering(&format!("{status}\r\ncontent-type: text/html"), "").await;
            let error = connect(endpoint).await.objects.bucket_exists("b", None).await.unwrap_err();
            assert!(error.is_retryable(), "{error}");
            let said = format!("HTTP {} (text/html) without an error of AWS's, perhaps from a proxy", &status[..3]);
            assert!(error.to_string().contains(&said), "{error}");
            eprintln!("{error}");
        }
    }
}
