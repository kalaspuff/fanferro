use super::*;
use crate::backend::memory::MemoryBroker;
use crate::backend::memory::faults::Fault;
use crate::client::ClientConfig;

fn client() -> Client {
    Client::with_backend(MemoryBroker::new("us-east-1", "000000000000").backend(), ClientConfig::default()).unwrap()
}

fn create() -> ProvisionPolicy {
    ProvisionPolicy { create: true, ..ProvisionPolicy::default() }
}

fn ensure() -> ProvisionPolicy {
    ProvisionPolicy { create: true, update: true, ..ProvisionPolicy::default() }
}

fn attrs(pairs: &[(&str, &str)]) -> StringMap {
    pairs.iter().map(|(k, v)| ((*k).to_string(), (*v).to_string())).collect()
}

#[tokio::test]
async fn queue_lookup_create_and_drift() {
    let client = client();
    let mut spec = QueueSpec {
        name: Some("orders".into()),
        attributes: attrs(&[("VisibilityTimeout", "60")]),
        ..QueueSpec::default()
    };
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Missing);
    assert!(report.resource.is_none());

    spec.policy = create();
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Created);
    let queue = report.resource.unwrap();
    assert_eq!(queue.arn, "arn:aws:sqs:us-east-1:000000000000:orders");
    assert_eq!(queue.visibility_timeout(), Some(60));

    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Found);
    assert!(report.drift.is_empty());

    spec.attributes = attrs(&[("VisibilityTimeout", "90")]);
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Found);
    assert_eq!(report.drift.len(), 1);
    assert_eq!(report.drift[0].actual.as_deref(), Some("60"));

    spec.policy = ensure();
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Updated);
    assert!(report.drift.is_empty());
    assert_eq!(report.resource.unwrap().visibility_timeout(), Some(90));
}

#[tokio::test]
async fn queue_with_dead_letter_queue() {
    let client = client();
    let spec = QueueSpec {
        name: Some("work".into()),
        dead_letter: Some(Box::new(DeadLetterSpec {
            queue: QueueSpec { name: Some("work-dlq".into()), policy: create(), ..QueueSpec::default() },
            max_receive_count: 3,
        })),
        policy: create(),
        ..QueueSpec::default()
    };
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Created);
    assert_eq!(report.dead_letter.as_ref().unwrap().status, ProvisionStatus::Created);
    let queue = report.resource.unwrap();
    let redrive: serde_json::Value = serde_json::from_str(&queue.attributes["RedrivePolicy"]).unwrap();
    assert_eq!(redrive["maxReceiveCount"], 3);
    assert_eq!(redrive["deadLetterTargetArn"], "arn:aws:sqs:us-east-1:000000000000:work-dlq");
    // Second run: no drift (maxReceiveCount number vs string normalized).
    let report = client.ensure_queue(&spec).await.unwrap();
    assert!(report.drift.is_empty(), "{:?}", report.drift);
}

#[tokio::test]
async fn missing_dead_letter_queue_is_reported_as_drift() {
    let client = client();
    let spec = QueueSpec {
        name: Some("work".into()),
        dead_letter: Some(Box::new(DeadLetterSpec {
            queue: QueueSpec { name: Some("absent-dlq".into()), ..QueueSpec::default() },
            max_receive_count: 3,
        })),
        policy: create(),
        ..QueueSpec::default()
    };
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Created);
    assert_eq!(report.dead_letter.as_ref().unwrap().status, ProvisionStatus::Missing);
    assert_eq!(report.drift[0].attribute, "RedrivePolicy");
}

#[tokio::test]
async fn fifo_queues() {
    let client = client();
    let spec = QueueSpec { name: Some("events.fifo".into()), policy: create(), ..QueueSpec::default() };
    let queue = client.ensure_queue(&spec).await.unwrap().resource.unwrap();
    assert!(queue.fifo);
    assert_eq!(queue.attributes["FifoQueue"], "true");
    let bad = QueueSpec {
        name: Some("events".into()),
        attributes: attrs(&[("FifoQueue", "true")]),
        policy: create(),
        ..QueueSpec::default()
    };
    assert!(client.ensure_queue(&bad).await.is_err());
    let mismatched = QueueSpec {
        name: Some("events.fifo".into()),
        dead_letter: Some(Box::new(DeadLetterSpec {
            queue: QueueSpec { name: Some("standard-dlq".into()), policy: create(), ..QueueSpec::default() },
            max_receive_count: 2,
        })),
        policy: create(),
        ..QueueSpec::default()
    };
    assert!(client.ensure_queue(&mismatched).await.is_err());
}

#[tokio::test]
async fn assumed_queues_make_no_calls() {
    let client = client();
    let spec = QueueSpec {
        name: Some("ghost".into()),
        policy: ProvisionPolicy { lookup: false, ..ProvisionPolicy::default() },
        ..QueueSpec::default()
    };
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Assumed);
    let queue = report.resource.unwrap();
    assert_eq!(queue.url, "memory://us-east-1/000000000000/ghost");
    assert_eq!(queue.arn, "arn:aws:sqs:us-east-1:000000000000:ghost");
}

#[tokio::test]
async fn assumed_subscriptions_make_no_calls() {
    // Neither the topic nor the queue exists: any call would fail.
    let client = client();
    let spec = SubscriptionSpec {
        topic_arn: "arn:aws:sns:us-east-1:000000000000:ghost".into(),
        queue_arn: "arn:aws:sqs:us-east-1:000000000000:ghost".into(),
        queue_url: "memory://us-east-1/000000000000/ghost".into(),
        attributes: attrs(&[("RawMessageDelivery", "true")]),
        manage_queue_policy: true,
        dead_letter_queue_url: None,
        dead_letter_queue_arn: None,
        policy: ProvisionPolicy { lookup: false, ..ProvisionPolicy::default() },
    };
    let report = client.ensure_subscription(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Assumed);
    assert!(report.error.is_none() && report.actions.is_empty() && report.drift.is_empty());
    let subscription = report.resource.unwrap();
    assert_eq!(subscription.topic_arn, spec.topic_arn);
    assert_eq!(subscription.attributes, spec.attributes);
}

#[tokio::test]
async fn fifo_queues_cannot_be_subscribed_to_standard_topics() {
    // SNS refuses the subscription; it failed only when provisioning reached AWS.
    let client = client();
    let spec = |topic: &str, queue: &str| SubscriptionSpec {
        topic_arn: format!("arn:aws:sns:us-east-1:000000000000:{topic}"),
        queue_arn: format!("arn:aws:sqs:us-east-1:000000000000:{queue}"),
        queue_url: format!("memory://us-east-1/000000000000/{queue}"),
        attributes: StringMap::new(),
        manage_queue_policy: true,
        dead_letter_queue_url: None,
        dead_letter_queue_arn: None,
        policy: ProvisionPolicy { lookup: false, ..ProvisionPolicy::default() },
    };
    let err = client.ensure_subscription(&spec("events", "worker.fifo")).await.unwrap_err();
    assert!(matches!(err, Error::Validation(_)), "{err:?}");
    assert!(err.to_string().contains("a FIFO queue cannot be subscribed to a standard topic"), "{err}");
    // FIFO topics deliver to FIFO and standard queues.
    for queue in ["worker.fifo", "worker"] {
        let report = client.ensure_subscription(&spec("events.fifo", queue)).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Assumed);
    }
}

#[tokio::test]
async fn assumed_queue_urls_use_the_partition_of_the_region() {
    for (region, url) in [
        ("eu-west-1", "https://sqs.eu-west-1.amazonaws.com/000000000000/ghost"),
        ("cn-north-1", "https://sqs.cn-north-1.amazonaws.com.cn/000000000000/ghost"),
        ("eusc-de-east-1", "https://sqs.eusc-de-east-1.amazonaws.eu/000000000000/ghost"),
    ] {
        let mut backend = MemoryBroker::new(region, "000000000000").backend();
        backend.kind = crate::backend::BackendKind::Aws;
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        let spec = QueueSpec {
            name: Some("ghost".into()),
            policy: ProvisionPolicy { lookup: false, ..ProvisionPolicy::default() },
            ..QueueSpec::default()
        };
        let queue = client.ensure_queue(&spec).await.unwrap().resource.unwrap();
        assert_eq!(queue.url, url);
        assert_eq!(queue.arn, crate::types::arn::queue_arn(region, "000000000000", "ghost"));
    }
}

#[tokio::test]
async fn queues_declared_with_a_url_and_another_name_have_the_arn_of_the_url() {
    // Subscriptions and queue policies go by the ARN: the declared name's is another queue's.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let client = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
    let real = QueueSpec { name: Some("prod-orders".into()), policy: create(), ..QueueSpec::default() };
    let real = client.ensure_queue(&real).await.unwrap().resource.unwrap();
    let spec =
        |policy| QueueSpec { name: Some("orders".into()), url: Some(real.url.clone()), policy, ..QueueSpec::default() };
    let assumed = ProvisionPolicy { lookup: false, ..ProvisionPolicy::default() };
    // Without verification, a queue whose attributes cannot be read is used all the same.
    let unverified = ProvisionPolicy { verify: false, ..ProvisionPolicy::default() };
    for policy in [ProvisionPolicy::default(), assumed, unverified.clone()] {
        if policy == unverified {
            broker.fail(Fault::new("sqs:GetQueueAttributes", "AccessDenied")).unwrap();
        }
        let queue = client.ensure_queue(&spec(policy)).await.unwrap().resource.unwrap();
        assert_eq!((queue.name.as_str(), queue.arn.as_str()), ("orders", real.arn.as_str()));
    }
}

#[tokio::test]
async fn queue_tags() {
    let client = client();
    let mut spec = QueueSpec {
        name: Some("tagged".into()),
        tags: attrs(&[("team", "payments")]),
        policy: create(),
        ..QueueSpec::default()
    };
    client.ensure_queue(&spec).await.unwrap();
    spec.tags = attrs(&[("team", "billing")]);
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.drift[0].attribute, "tag:team");
    spec.policy = ensure();
    let report = client.ensure_queue(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Updated);
    assert!(report.drift.is_empty());
}

#[tokio::test]
async fn topics_lookup_create_update() {
    let client = client();
    let mut spec = TopicSpec {
        name: Some("events".into()),
        attributes: attrs(&[("DisplayName", "Events")]),
        ..TopicSpec::default()
    };
    assert_eq!(client.ensure_topic(&spec).await.unwrap().status, ProvisionStatus::Missing);
    spec.policy = create();
    let report = client.ensure_topic(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Created);
    assert_eq!(report.resource.as_ref().unwrap().arn, "arn:aws:sns:us-east-1:000000000000:events");
    spec.attributes = attrs(&[("DisplayName", "Renamed")]);
    let report = client.ensure_topic(&spec).await.unwrap();
    assert_eq!(report.drift.len(), 1);
    spec.policy = ensure();
    let report = client.ensure_topic(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Updated);
    assert_eq!(report.resource.unwrap().attributes["DisplayName"], "Renamed");

    let fifo = TopicSpec { name: Some("events.fifo".into()), policy: create(), ..TopicSpec::default() };
    assert!(client.ensure_topic(&fifo).await.unwrap().resource.unwrap().fifo);
    let by_arn = TopicSpec { arn: Some("arn:aws:sns:us-east-1:000000000000:events".into()), ..TopicSpec::default() };
    assert_eq!(client.ensure_topic(&by_arn).await.unwrap().status, ProvisionStatus::Found);
}

#[tokio::test]
async fn topics_of_other_accounts_and_regions_are_not_created_here() {
    let client = client();
    // SNS refuses a topic ARN of another region before it looks for the topic (docs/parity S3).
    for (arn, expected) in [
        ("arn:aws:sns:us-east-1:222222222222:partner-orders", "cannot be created"),
        ("arn:aws:sns:eu-west-1:000000000000:partner-orders", "Invalid parameter: TopicArn"),
    ] {
        let spec = TopicSpec { arn: Some(arn.into()), policy: ensure(), ..TopicSpec::default() };
        let report = client.ensure_topic(&spec).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Failed, "{arn}");
        let error = report.error.unwrap().to_string();
        assert!(error.contains(expected), "{error}");
        assert!(report.resource.is_none());
    }
    let own = TopicSpec {
        arn: Some("arn:aws:sns:us-east-1:000000000000:partner-orders".into()),
        policy: ensure(),
        ..TopicSpec::default()
    };
    let report = client.ensure_topic(&own).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Created, "the client's own account and region");
    assert_eq!(report.resource.unwrap().arn, "arn:aws:sns:us-east-1:000000000000:partner-orders");
}

#[tokio::test]
async fn filter_policies_move_between_scopes() {
    let client = client();
    let topic = client
        .ensure_topic(&TopicSpec { name: Some("events".into()), policy: create(), ..TopicSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    let queue = client
        .ensure_queue(&QueueSpec { name: Some("listener".into()), policy: create(), ..QueueSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    let flat = (r#"{"type":["a"]}"#, "MessageAttributes");
    let nested = (r#"{"detail":{"type":["a"]}}"#, "MessageBody");
    let mut spec = SubscriptionSpec {
        topic_arn: topic.arn.clone(),
        queue_arn: queue.arn.clone(),
        queue_url: queue.url.clone(),
        attributes: StringMap::new(),
        manage_queue_policy: false,
        dead_letter_queue_url: None,
        dead_letter_queue_arn: None,
        policy: ensure(),
    };
    // A nested policy needs the message body scope: the scope changes first, and back last.
    for (index, (filter_policy, scope)) in [flat, nested, flat].into_iter().enumerate() {
        spec.attributes = attrs(&[("FilterPolicy", filter_policy), ("FilterPolicyScope", scope)]);
        let report = client.ensure_subscription(&spec).await.unwrap();
        assert!(report.error.is_none(), "step {index}: {:?}", report.error);
        let attributes = report.resource.unwrap().attributes;
        assert_eq!(
            (attributes["FilterPolicy"].as_str(), attributes["FilterPolicyScope"].as_str()),
            (filter_policy, scope)
        );
    }
}

#[tokio::test]
async fn subscriptions_and_queue_policy() {
    let client = client();
    let topic = client
        .ensure_topic(&TopicSpec { name: Some("events".into()), policy: create(), ..TopicSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    let queue = client
        .ensure_queue(&QueueSpec { name: Some("listener".into()), policy: create(), ..QueueSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    let mut spec = SubscriptionSpec {
        topic_arn: topic.arn.clone(),
        queue_arn: queue.arn.clone(),
        queue_url: queue.url.clone(),
        attributes: attrs(&[("RawMessageDelivery", "true")]),
        manage_queue_policy: true,
        dead_letter_queue_url: None,
        dead_letter_queue_arn: None,
        policy: ProvisionPolicy::default(),
    };
    let report = client.ensure_subscription(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Missing);

    spec.policy = create();
    let report = client.ensure_subscription(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Created);
    assert!(report.actions.iter().any(|a| a.starts_with("allowed")));
    let policy = client.queue_attributes(&queue.url).await.unwrap()["Policy"].clone();
    let policy: serde_json::Value = serde_json::from_str(&policy).unwrap();
    assert!(policy_doc::allows_topic(&policy, &queue.arn, &topic.arn));

    let report = client.ensure_subscription(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Found);
    assert!(report.drift.is_empty());

    spec.attributes = attrs(&[("RawMessageDelivery", "false"), ("FilterPolicy", r#"{"kind":["a"]}"#)]);
    spec.policy = ProvisionPolicy::default();
    let report = client.ensure_subscription(&spec).await.unwrap();
    assert_eq!(report.drift.len(), 2);
    spec.policy = ensure();
    let report = client.ensure_subscription(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Updated);
    assert_eq!(report.resource.unwrap().attributes["RawMessageDelivery"], "false");
}

#[tokio::test]
async fn queue_policy_updates_keep_subscription_permissions() {
    let client = client();
    let topic = client
        .ensure_topic(&TopicSpec { name: Some("events".into()), policy: ensure(), ..TopicSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    let own = r#"{"Version":"2012-10-17","Statement":[{"Sid":"auditor","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:root"},"Action":"sqs:GetQueueAttributes","Resource":"*"}]}"#;
    let queue_spec = QueueSpec {
        name: Some("listener".into()),
        attributes: attrs(&[("Policy", own)]),
        policy: ensure(),
        ..QueueSpec::default()
    };
    let queue = client.ensure_queue(&queue_spec).await.unwrap().resource.unwrap();
    let subscription = SubscriptionSpec {
        topic_arn: topic.arn.clone(),
        queue_arn: queue.arn.clone(),
        queue_url: queue.url.clone(),
        attributes: attrs(&[("RawMessageDelivery", "true")]),
        manage_queue_policy: true,
        dead_letter_queue_url: None,
        dead_letter_queue_arn: None,
        policy: ensure(),
    };
    client.ensure_subscription(&subscription).await.unwrap();

    // Provisioning again (the next deployment): the queue comes first and must keep the permission,
    // or SNS drops what is published until the subscription restores it.
    let report = client.ensure_queue(&queue_spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Found, "{:?}", report.actions);
    assert!(report.drift.is_empty());
    let policy: serde_json::Value =
        serde_json::from_str(&client.queue_attributes(&queue.url).await.unwrap()["Policy"]).unwrap();
    assert!(policy_doc::allows_topic(&policy, &queue.arn, &topic.arn));
    let read_only = QueueSpec { policy: ProvisionPolicy::default(), ..queue_spec.clone() };
    assert!(client.ensure_queue(&read_only).await.unwrap().drift.is_empty());

    // Changing the application's own statements updates them, still keeping the permission.
    let changed = own.replace("sqs:GetQueueAttributes", "sqs:*");
    let report = client
        .ensure_queue(&QueueSpec { attributes: attrs(&[("Policy", &changed)]), ..queue_spec.clone() })
        .await
        .unwrap();
    assert_eq!(report.status, ProvisionStatus::Updated);
    let policy: serde_json::Value =
        serde_json::from_str(&client.queue_attributes(&queue.url).await.unwrap()["Policy"]).unwrap();
    assert!(policy_doc::allows_topic(&policy, &queue.arn, &topic.arn));
    assert!(policy.to_string().contains("sqs:*"));
}

#[tokio::test]
async fn read_only_subscription_reports_missing_policy() {
    let client = client();
    let topic = client
        .ensure_topic(&TopicSpec { name: Some("t".into()), policy: create(), ..TopicSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    let queue = client
        .ensure_queue(&QueueSpec { name: Some("q".into()), policy: create(), ..QueueSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    client.backend().sns.subscribe(&topic.arn, "sqs", &queue.arn, &StringMap::new()).await.unwrap();
    let spec = SubscriptionSpec {
        topic_arn: topic.arn,
        queue_arn: queue.arn,
        queue_url: queue.url,
        attributes: StringMap::new(),
        manage_queue_policy: true,
        dead_letter_queue_url: None,
        dead_letter_queue_arn: None,
        policy: ProvisionPolicy::default(),
    };
    let report = client.ensure_subscription(&spec).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Found);
    assert!(report.drift[0].attribute.starts_with("QueuePolicy"));
}

#[tokio::test]
async fn buckets() {
    let client = client();
    assert_eq!(client.ensure_bucket("b", false, None).await.unwrap().status, ProvisionStatus::Missing);
    assert_eq!(client.ensure_bucket("b", true, None).await.unwrap().status, ProvisionStatus::Created);
    assert_eq!(client.ensure_bucket("b", false, None).await.unwrap().status, ProvisionStatus::Found);
}

#[tokio::test]
async fn buckets_of_other_accounts_fail() {
    // A payload bucket name that another account registered must not be reported as existing:
    // the client would offload bodies to it.
    let broker = MemoryBroker::new("us-east-1", "000000000000");
    let client = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
    broker.create_bucket("taken", Some("111111111111")).unwrap();
    for create in [false, true] {
        let report = client.ensure_bucket("taken", create, None).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Failed);
        let error = report.error.unwrap().to_string();
        assert!(error.contains("to be owned by account 000000000000"), "{error}");
        assert!(error.contains("LargePayloads.bucket_owner"), "{error}");
    }
    // Configured as the other account's bucket, it is found; one that is missing is not created
    // for that account.
    let report = client.ensure_bucket("taken", true, Some("111111111111")).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Found);
    let report = client.ensure_bucket("missing", true, Some("111111111111")).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Failed);
    let error = report.error.unwrap().to_string();
    assert!(error.contains("cannot be created for account 111111111111"), "{error}");
    assert_eq!(broker.resource_counts().buckets, 1);
}

#[tokio::test]
async fn subscribing_a_queue_encrypted_with_the_aws_managed_key_warns() {
    // docs/parity S8: SNS cannot use the AWS managed key of SQS, and the messages are lost silently.
    let client = client();
    client.events().set_enabled(&[EventKind::ConfigWarning]);
    let topic = client.backend().sns.create_topic("t", &StringMap::new(), &StringMap::new()).await.unwrap();
    for (queue, key) in [("plain", None), ("managed", Some("alias/aws/sqs")), ("custom", Some("alias/payments"))] {
        let attributes = key.map(|key| attrs(&[("KmsMasterKeyId", key)])).unwrap_or_default();
        let url = client.backend().sqs.create_queue(queue, &attributes, &StringMap::new()).await.unwrap();
        for policy in [ensure(), ProvisionPolicy::default()] {
            let spec = SubscriptionSpec {
                topic_arn: topic.clone(),
                queue_arn: format!("arn:aws:sqs:us-east-1:000000000000:{queue}"),
                queue_url: url.clone(),
                attributes: StringMap::new(),
                manage_queue_policy: policy.create,
                dead_letter_queue_url: None,
                dead_letter_queue_arn: None,
                policy,
            };
            client.ensure_subscription(&spec).await.unwrap();
            let warnings = client.events().drain(10);
            if key == Some("alias/aws/sqs") {
                assert_eq!(warnings.len(), 1, "{queue}");
                assert!(
                    warnings[0].message.contains("SNS cannot deliver to arn:aws:sqs:us-east-1:000000000000:managed")
                );
            } else {
                assert!(warnings.is_empty(), "{queue}: {warnings:?}");
            }
        }
    }
    assert!(is_aws_managed_sqs_key("arn:aws:kms:eu-north-1:123456789012:alias/aws/sqs"));
    assert!(!is_aws_managed_sqs_key("alias/aws/sqs-other"));
}

mod retries {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use super::*;
    use crate::backend::Backend;
    use crate::backend::memory::MemoryBroker;
    use crate::backend::testing::{FailingQueueAttributes, ThrottledSubscriptionLookups};
    use crate::client::ClientConfig;
    use crate::error::AwsErrorKind;

    fn client_with(backend: Backend) -> Client {
        let client = Client::with_backend(backend, ClientConfig::default()).unwrap();
        client.events().set_enabled(&[EventKind::ResourceRetried]);
        client
    }

    fn retried(client: &Client) -> Vec<(String, String)> {
        client
            .events()
            .drain(100)
            .into_iter()
            .filter(|event| event.kind == EventKind::ResourceRetried)
            .map(|event| {
                let error = event.error.map(|error| error.code.unwrap_or_default()).unwrap_or_default();
                let resource = match &event.fields["resource"] {
                    crate::events::FieldValue::Str(resource) => resource.clone(),
                    other => panic!("{other:?}"),
                };
                (resource, error)
            })
            .collect()
    }

    // docs/parity R1: SQS asks to wait a second after CreateQueue before using a queue.
    #[tokio::test(start_paused = true)]
    async fn a_queue_not_yet_visible_after_creating_it_is_tried_again() {
        let mut backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        let sqs = Arc::new(FailingQueueAttributes::new(backend.sqs.clone(), 2));
        backend.sqs = sqs.clone();
        let client = client_with(backend);
        let spec = QueueSpec { name: Some("fresh".into()), policy: ensure(), ..QueueSpec::default() };
        let started = tokio::time::Instant::now();
        let report = client.ensure_queue(&spec).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Created, "{:?}", report.error);
        assert_eq!(report.actions, ["created queue"]);
        assert_eq!(report.resource.unwrap().arn, "arn:aws:sqs:us-east-1:000000000000:fresh");
        let retries = retried(&client);
        assert_eq!(retries.len(), 2);
        assert!(retries.iter().all(|(_, code)| code == "AWS.SimpleQueueService.NonExistentQueue"), "{retries:?}");
        // At least half of 0.5 and 1 second.
        assert!(started.elapsed() >= Duration::from_millis(750));
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscription_whose_queue_policy_cannot_be_written_yet_is_tried_again() {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let setup = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
        let topic = setup
            .ensure_topic(&TopicSpec { name: Some("t".into()), policy: create(), ..TopicSpec::default() })
            .await
            .unwrap()
            .resource
            .unwrap();
        let queue = setup
            .ensure_queue(&QueueSpec { name: Some("q".into()), policy: create(), ..QueueSpec::default() })
            .await
            .unwrap()
            .resource
            .unwrap();
        let mut backend = broker.backend();
        backend.sqs = Arc::new(FailingQueueAttributes::new(backend.sqs.clone(), 1));
        backend.sns = Arc::new(ThrottledSubscriptionLookups::new(backend.sns.clone(), 1));
        let client = client_with(backend);
        let spec = SubscriptionSpec {
            topic_arn: topic.arn.clone(),
            queue_arn: queue.arn.clone(),
            queue_url: queue.url.clone(),
            attributes: attrs(&[("RawMessageDelivery", "true")]),
            manage_queue_policy: true,
            dead_letter_queue_url: None,
            dead_letter_queue_arn: None,
            policy: ensure(),
        };
        let report = client.ensure_subscription(&spec).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Created, "{:?}", report.error);
        assert!(report.actions.contains(&"created subscription".to_string()), "{:?}", report.actions);
        let retries = retried(&client);
        assert_eq!(
            retries,
            [
                ("subscription".to_string(), "Throttling".to_string()),
                ("subscription".to_string(), "AWS.SimpleQueueService.NonExistentQueue".to_string())
            ]
        );
        let subscriptions = client.backend().sns.list_subscriptions_by_topic(&topic.arn).await.unwrap();
        assert_eq!(subscriptions.len(), 1);
        let policy = client.queue_attributes(&queue.url).await.unwrap()["Policy"].clone();
        assert!(policy.contains(&topic.arn), "{policy}");
    }

    #[tokio::test(start_paused = true)]
    async fn transient_failures_are_tried_five_times_in_all() {
        let mut backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        let sqs = Arc::new(FailingQueueAttributes::new(backend.sqs.clone(), 100));
        backend.sqs = sqs.clone();
        let client = client_with(backend);
        let spec = QueueSpec { name: Some("never".into()), policy: ensure(), ..QueueSpec::default() };
        let started = tokio::time::Instant::now();
        let report = client.ensure_queue(&spec).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Failed);
        assert!(report.error.unwrap().is_not_found());
        assert_eq!(report.actions, ["created queue"]);
        assert_eq!(sqs.calls.load(Ordering::SeqCst), PROVISION_ATTEMPTS as usize);
        assert_eq!(retried(&client).len(), PROVISION_ATTEMPTS as usize - 1);
        // Delays of at most 0.5 + 1 + 2 + 4 seconds.
        assert!(started.elapsed() <= Duration::from_millis(7_500));
    }

    #[tokio::test(start_paused = true)]
    async fn a_queue_deleted_moments_ago_is_not_tried_again() {
        let client = client_with(MemoryBroker::new("us-east-1", "000000000000").backend());
        let spec = QueueSpec { name: Some("again".into()), policy: ensure(), ..QueueSpec::default() };
        let url = client.ensure_queue(&spec).await.unwrap().resource.unwrap().url;
        client.delete_queue(&url).await.unwrap();
        let started = tokio::time::Instant::now();
        let report = client.ensure_queue(&spec).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Failed);
        let code = report.error.unwrap().aws().and_then(|aws| aws.code.clone());
        assert_eq!(code.as_deref(), Some("AWS.SimpleQueueService.QueueDeletedRecently"));
        assert!(retried(&client).is_empty());
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn lasting_failures_are_not_tried_again() {
        let mut backend = MemoryBroker::new("us-east-1", "000000000000").backend();
        let sqs = Arc::new(
            FailingQueueAttributes::new(backend.sqs.clone(), 100)
                .with_error(AwsErrorKind::AccessDenied, "AccessDenied"),
        );
        backend.sqs = sqs.clone();
        let client = client_with(backend);
        let spec = QueueSpec { name: Some("denied".into()), policy: ensure(), ..QueueSpec::default() };
        let report = client.ensure_queue(&spec).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Failed);
        assert_eq!(sqs.calls.load(Ordering::SeqCst), 1);
        assert!(retried(&client).is_empty());
    }
}

/// Creates topics and queues for the subscription policy tests; returns the subscribe helper.
async fn topic_and_queue(client: &Client, topic: &str, queue: &str) -> (TopicInfo, QueueInfo) {
    let topic = client
        .ensure_topic(&TopicSpec { name: Some(topic.into()), policy: create(), ..TopicSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    let queue = client
        .ensure_queue(&QueueSpec { name: Some(queue.into()), policy: create(), ..QueueSpec::default() })
        .await
        .unwrap()
        .resource
        .unwrap();
    (topic, queue)
}

/// Subscribes `queue` to `topic` (with a subscription dead-letter queue), managing the policies.
async fn subscribe(client: &Client, topic: &TopicInfo, queue: &QueueInfo, dead_letter: Option<&QueueInfo>) -> String {
    let mut attributes = attrs(&[("RawMessageDelivery", "true")]);
    if let Some(dead_letter) = dead_letter {
        attributes.insert("RedrivePolicy".into(), format!(r#"{{"deadLetterTargetArn":"{}"}}"#, dead_letter.arn));
    }
    let spec = SubscriptionSpec {
        topic_arn: topic.arn.clone(),
        queue_arn: queue.arn.clone(),
        queue_url: queue.url.clone(),
        attributes,
        manage_queue_policy: true,
        dead_letter_queue_url: dead_letter.map(|queue| queue.url.clone()),
        dead_letter_queue_arn: dead_letter.map(|queue| queue.arn.clone()),
        policy: create(),
    };
    client.ensure_subscription(&spec).await.unwrap().resource.unwrap().arn
}

/// Whether the policy of `queue` lets `topic` send to it.
async fn allows(client: &Client, queue: &QueueInfo, topic: &TopicInfo) -> bool {
    let attributes = client.queue_attributes(&queue.url).await.unwrap();
    attributes
        .get("Policy")
        .and_then(|policy| serde_json::from_str::<serde_json::Value>(policy).ok())
        .is_some_and(|policy| policy_doc::allows_topic(&policy, &queue.arn, &topic.arn))
}

#[tokio::test]
async fn deleting_a_subscription_revokes_its_queue_policy_statements() {
    let client = client();
    client.events().set_enabled(&[EventKind::ResourcePolicyUpdated]);
    let (events, queue) = topic_and_queue(&client, "events", "listener").await;
    let (audit, dead_letter) = topic_and_queue(&client, "audit", "listener-dlq").await;
    let subscription = subscribe(&client, &events, &queue, Some(&dead_letter)).await;
    subscribe(&client, &audit, &queue, None).await;
    assert!(allows(&client, &queue, &events).await && allows(&client, &dead_letter, &events).await);

    // The other topic's statement stays; the subscription's go from the queue and its DLQ.
    let revoked = client.delete_subscription(&subscription, Some(&SubscriptionTargets::default())).await.unwrap();
    assert_eq!(revoked, [queue.arn.clone(), dead_letter.arn.clone()]);
    assert!(!allows(&client, &queue, &events).await && !allows(&client, &dead_letter, &events).await);
    assert!(allows(&client, &queue, &audit).await);
    assert!(client.backend().sns.list_subscriptions_by_topic(&events.arn).await.unwrap().is_empty());
    // A policy left without statements is removed.
    assert!(!client.queue_attributes(&dead_letter.url).await.unwrap().contains_key("Policy"));
    let events_emitted = client.events().drain(100);
    assert!(events_emitted.iter().any(|e| e.kind == EventKind::ResourcePolicyUpdated
        && e.fields.get("revoked") == Some(&crate::events::FieldValue::Bool(true))));

    // Without revoke_queue_policy (manage_queue_policy=False), the policies are not touched.
    let subscription = subscribe(&client, &events, &queue, None).await;
    assert!(client.delete_subscription(&subscription, None).await.unwrap().is_empty());
    assert!(allows(&client, &queue, &events).await);
}

#[tokio::test]
async fn statements_stay_while_another_subscription_of_the_topic_delivers_to_the_queue() {
    let client = client();
    let (events, first) = topic_and_queue(&client, "events", "first").await;
    let (_, second) = topic_and_queue(&client, "events", "second").await;
    let (_, shared_dlq) = topic_and_queue(&client, "events", "shared-dlq").await;
    let one = subscribe(&client, &events, &first, Some(&shared_dlq)).await;
    let two = subscribe(&client, &events, &second, Some(&shared_dlq)).await;

    // The other subscription still sends undeliverable messages to the shared DLQ.
    assert_eq!(
        client.delete_subscription(&one, Some(&SubscriptionTargets::default())).await.unwrap(),
        [first.arn.as_str()]
    );
    assert!(!allows(&client, &first, &events).await);
    assert!(allows(&client, &shared_dlq, &events).await && allows(&client, &second, &events).await);
    assert_eq!(
        client.delete_subscription(&two, Some(&SubscriptionTargets::default())).await.unwrap(),
        [second.arn.clone(), shared_dlq.arn.clone()]
    );

    // A subscription already gone (a retry after the statements could not be removed): SNS no
    // longer knows its topic and queues, the caller's are revoked.
    let three = subscribe(&client, &events, &first, None).await;
    client.unsubscribe(&three).await.unwrap();
    assert!(client.delete_subscription(&three, Some(&SubscriptionTargets::default())).await.unwrap().is_empty());
    assert!(allows(&client, &first, &events).await);
    let known = SubscriptionTargets { topic_arn: events.arn.clone(), queue_arns: vec![first.arn.clone()] };
    assert_eq!(client.delete_subscription(&three, Some(&known)).await.unwrap(), [first.arn.as_str()]);
    assert!(!allows(&client, &first, &events).await);
}

#[tokio::test]
async fn statements_of_topics_that_no_longer_deliver_are_pruned() {
    let client = client();
    let (events, queue) = topic_and_queue(&client, "events", "listener").await;
    let (audit, _) = topic_and_queue(&client, "audit", "unused").await;
    let (orders, _) = topic_and_queue(&client, "orders", "unused").await;
    let kept = subscribe(&client, &events, &queue, None).await;
    let unsubscribed = subscribe(&client, &audit, &queue, None).await;
    subscribe(&client, &orders, &queue, None).await;
    // Removed without fanferro's delete (another tool, or a subscription no longer declared), and
    // a topic deleted with its subscriptions.
    client.unsubscribe(&unsubscribed).await.unwrap();
    client.delete_topic(&orders.arn).await.unwrap();

    let pruned = client.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap();
    assert_eq!(pruned, [audit.arn.clone(), orders.arn.clone()]);
    assert!(allows(&client, &queue, &events).await, "{kept} still delivers");
    assert!(!allows(&client, &queue, &audit).await && !allows(&client, &queue, &orders).await);
    assert!(client.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap().is_empty());
}

/// SQS may answer `GetQueueAttributes` with attributes from before a recent `SetQueueAttributes`
/// (for up to 60 seconds): provisioning must not write back a policy read that way without the
/// statements it has just written.
mod stale_reads {
    use std::time::Duration;

    use super::*;

    const LAG: Duration = Duration::from_secs(60);

    fn lagging_client() -> Client {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        broker.lag_queue_attributes(LAG);
        Client::with_backend(broker.backend(), ClientConfig::default()).unwrap()
    }

    pub(super) fn spec(topic: &TopicInfo, queue: &QueueInfo, dead_letter: Option<&QueueInfo>) -> SubscriptionSpec {
        let mut attributes = StringMap::new();
        if let Some(dead_letter) = dead_letter {
            attributes.insert("RedrivePolicy".into(), format!(r#"{{"deadLetterTargetArn":"{}"}}"#, dead_letter.arn));
        }
        SubscriptionSpec {
            topic_arn: topic.arn.clone(),
            queue_arn: queue.arn.clone(),
            queue_url: queue.url.clone(),
            attributes,
            manage_queue_policy: true,
            dead_letter_queue_url: dead_letter.map(|queue| queue.url.clone()),
            dead_letter_queue_arn: dead_letter.map(|queue| queue.arn.clone()),
            policy: ensure(),
        }
    }

    pub(super) fn grants(report: &Report<SubscriptionInfo>) -> usize {
        report.actions.iter().filter(|action| action.starts_with("allowed")).count()
    }

    /// The policy as SQS stores it once every write has propagated.
    async fn settled_policy(client: &Client, queue: &QueueInfo) -> serde_json::Value {
        tokio::time::advance(LAG + Duration::from_secs(1)).await;
        serde_json::from_str(&client.queue_attributes(&queue.url).await.unwrap()["Policy"]).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn topics_subscribed_one_after_another_keep_their_permissions() {
        let client = lagging_client();
        let (events, queue) = topic_and_queue(&client, "events", "listener").await;
        let (audit, dead_letter) = topic_and_queue(&client, "audit", "listener-dlq").await;
        let (orders, _) = topic_and_queue(&client, "orders", "unused").await;
        let mut reports = Vec::new();
        for (topic, dead_letter) in [(&events, Some(&dead_letter)), (&audit, Some(&dead_letter)), (&orders, None)] {
            reports.push(client.ensure_subscription(&spec(topic, &queue, dead_letter)).await.unwrap());
        }

        let policy = settled_policy(&client, &queue).await;
        for topic in [&events, &audit, &orders] {
            assert!(policy_doc::allows_topic(&policy, &queue.arn, &topic.arn), "{} lost: {policy}", topic.arn);
        }
        let policy = settled_policy(&client, &dead_letter).await;
        for topic in [&events, &audit] {
            assert!(policy_doc::allows_topic(&policy, &dead_letter.arn, &topic.arn), "{} lost: {policy}", topic.arn);
        }
        // Each queue's permission is granted once, not again after Subscribe.
        for (report, expected) in reports.iter().zip([2, 2, 1]) {
            assert_eq!(report.status, ProvisionStatus::Created);
            assert_eq!(grants(report), expected, "{:?}", report.actions);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn provisioning_again_while_reads_lag_keeps_every_permission() {
        let client = lagging_client();
        let (events, queue) = topic_and_queue(&client, "events", "listener").await;
        let (audit, dead_letter) = topic_and_queue(&client, "audit", "listener-dlq").await;
        client.ensure_subscription(&spec(&events, &queue, Some(&dead_letter))).await.unwrap();
        client.ensure_subscription(&spec(&audit, &queue, None)).await.unwrap();
        // The read is stale: the statement is written again, with the other topic's.
        let report = client.ensure_subscription(&spec(&events, &queue, Some(&dead_letter))).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Found);
        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "{policy}");
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &audit.arn), "{policy}");
        let read_only = SubscriptionSpec { policy: ProvisionPolicy::default(), ..spec(&events, &queue, None) };
        assert!(client.ensure_subscription(&read_only).await.unwrap().drift.is_empty());
        let report = client.ensure_subscription(&spec(&events, &queue, Some(&dead_letter))).await.unwrap();
        assert_eq!(grants(&report), 0, "{:?}", report.actions);
    }

    #[tokio::test(start_paused = true)]
    async fn a_permission_another_process_dropped_is_reported_and_restored() {
        let client = lagging_client();
        let (events, queue) = topic_and_queue(&client, "events", "listener").await;
        client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        // Another process writes a policy without the statement, within the two minutes this
        // client remembers its own write.
        tokio::time::advance(Duration::from_secs(10)).await;
        client.backend().sqs.set_queue_attributes(&queue.url, &attrs(&[("Policy", "")])).await.unwrap();
        tokio::time::advance(LAG + Duration::from_secs(10)).await;
        let read_only = SubscriptionSpec { policy: ProvisionPolicy::default(), ..spec(&events, &queue, None) };
        let report = client.ensure_subscription(&read_only).await.unwrap();
        assert!(report.drift.iter().any(|drift| drift.attribute.starts_with("QueuePolicy")), "{:?}", report.drift);
        let report = client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        assert_eq!(grants(&report), 1, "{:?}", report.actions);
        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "{policy}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_queue_created_again_gets_its_permission() {
        let client = lagging_client();
        let (events, queue) = topic_and_queue(&client, "events", "listener").await;
        client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        client.delete_queue(&queue.url).await.unwrap();
        tokio::time::advance(Duration::from_secs(61)).await;
        let (_, queue) = topic_and_queue(&client, "events", "listener").await;
        let report = client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        assert_eq!(grants(&report), 1, "{:?}", report.actions);
        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "{policy}");
    }

    #[tokio::test(start_paused = true)]
    async fn statements_pruned_one_after_another_stay_removed() {
        let client = lagging_client();
        let (events, queue) = topic_and_queue(&client, "events", "listener").await;
        let (audit, _) = topic_and_queue(&client, "audit", "unused").await;
        let (orders, _) = topic_and_queue(&client, "orders", "unused-too").await;
        let mut subscriptions = Vec::new();
        for topic in [&events, &audit, &orders] {
            subscriptions.push(client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap().resource.unwrap());
        }
        for subscription in &subscriptions[1..] {
            client.unsubscribe(&subscription.arn).await.unwrap();
        }
        // The grants have propagated; each removal is read back stale by the next one.
        tokio::time::advance(LAG + Duration::from_secs(1)).await;
        let pruned = client.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap();
        assert_eq!(pruned, [audit.arn.clone(), orders.arn.clone()]);
        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "{policy}");
        assert!(!policy_doc::allows_topic(&policy, &queue.arn, &audit.arn), "{policy}");
        assert!(!policy_doc::allows_topic(&policy, &queue.arn, &orders.arn), "{policy}");
    }

    #[tokio::test(start_paused = true)]
    async fn revoking_keeps_permissions_granted_just_before() {
        let client = lagging_client();
        let (events, queue) = topic_and_queue(&client, "events", "listener").await;
        let (audit, _) = topic_and_queue(&client, "audit", "unused").await;
        let subscription = client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        client.ensure_subscription(&spec(&audit, &queue, None)).await.unwrap();
        let revoked = client
            .delete_subscription(&subscription.resource.unwrap().arn, Some(&SubscriptionTargets::default()))
            .await
            .unwrap();
        assert_eq!(revoked, [queue.arn.as_str()]);
        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &audit.arn), "{policy}");
        assert!(!policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "{policy}");
    }

    #[tokio::test(start_paused = true)]
    async fn queue_policies_and_permissions_written_in_turn_keep_each_other() {
        let client = lagging_client();
        let (events, _) = topic_and_queue(&client, "events", "unused").await;
        let (audit, _) = topic_and_queue(&client, "audit", "unused-too").await;
        let own = r#"{"Version":"2012-10-17","Statement":[{"Sid":"auditor","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:root"},"Action":"sqs:GetQueueAttributes","Resource":"*"}]}"#;
        let queue_spec = QueueSpec {
            name: Some("listener".into()),
            attributes: attrs(&[("Policy", own)]),
            policy: ensure(),
            ..QueueSpec::default()
        };
        let queue = client.ensure_queue(&queue_spec).await.unwrap().resource.unwrap();
        client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        // The queue's own statements change right after the permission was granted...
        let changed = own.replace("sqs:GetQueueAttributes", "sqs:*");
        let changed_spec = QueueSpec { attributes: attrs(&[("Policy", &changed)]), ..queue_spec.clone() };
        let report = client.ensure_queue(&changed_spec).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Updated, "{:?}", report.actions);
        // ...and another topic is subscribed right after that, and the queue provisioned again.
        client.ensure_subscription(&spec(&audit, &queue, None)).await.unwrap();
        client.ensure_queue(&changed_spec).await.unwrap();

        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "{policy}");
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &audit.arn), "{policy}");
        assert!(policy.to_string().contains("sqs:*") && !policy.to_string().contains("sqs:GetQueueAttributes"));
        assert!(client.ensure_queue(&changed_spec).await.unwrap().drift.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn the_broker_answers_with_attributes_from_before_recent_writes() {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let sqs = broker.backend().sqs;
        let url = sqs.create_queue("lagging", &attrs(&[("VisibilityTimeout", "10")]), &StringMap::new()).await.unwrap();
        broker.lag_queue_attributes(Duration::from_secs(5));
        sqs.set_queue_attributes(&url, &attrs(&[("VisibilityTimeout", "20")])).await.unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        sqs.set_queue_attributes(&url, &attrs(&[("VisibilityTimeout", "30")])).await.unwrap();
        let read = async || sqs.get_queue_attributes(&url).await.unwrap()["VisibilityTimeout"].clone();
        assert_eq!(read().await, "10");
        tokio::time::advance(Duration::from_secs(4)).await;
        assert_eq!(read().await, "20");
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(read().await, "30");
        broker.lag_queue_attributes(Duration::ZERO);
        sqs.set_queue_attributes(&url, &attrs(&[("VisibilityTimeout", "40")])).await.unwrap();
        assert_eq!(read().await, "40");
    }

    #[tokio::test(start_paused = true)]
    async fn writes_are_merged_only_while_they_may_be_propagating() {
        let client = lagging_client();
        let (events, queue) = topic_and_queue(&client, "events", "listener").await;
        let (audit, _) = topic_and_queue(&client, "audit", "unused").await;
        client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        // Long after, another tool removes the statement (the policy as SQS stores it now has none).
        tokio::time::advance(super::super::recent_writes::PROPAGATION).await;
        client.backend().sqs.set_queue_attributes(&queue.url, &attrs(&[("Policy", "")])).await.unwrap();
        tokio::time::advance(LAG + Duration::from_secs(1)).await;
        client.ensure_subscription(&spec(&audit, &queue, None)).await.unwrap();
        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &audit.arn), "{policy}");
        assert!(!policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "not this client's to restore: {policy}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_topic_subscribed_again_right_after_its_removal_is_allowed() {
        let client = lagging_client();
        let (events, queue) = topic_and_queue(&client, "events", "listener").await;
        let (audit, _) = topic_and_queue(&client, "audit", "unused").await;
        let subscription = client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap().resource.unwrap();
        tokio::time::advance(LAG + Duration::from_secs(1)).await;
        client.delete_subscription(&subscription.arn, Some(&SubscriptionTargets::default())).await.unwrap();
        // The read still shows the statement just removed.
        let report = client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        assert_eq!(grants(&report), 1, "{:?}", report.actions);
        // ...and the removal is forgotten: another topic's grant keeps it.
        client.ensure_subscription(&spec(&audit, &queue, None)).await.unwrap();
        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "{policy}");
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &audit.arn), "{policy}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_topic_the_queue_policy_no_longer_allows_is_granted() {
        // The queue's own policy allowed SNS; an update removes that statement, and a topic is
        // subscribed while reads still show it.
        let client = lagging_client();
        let (events, _) = topic_and_queue(&client, "events", "unused").await;
        let allow_sns = r#"{"Version":"2012-10-17","Statement":[{"Sid":"sns","Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"*"}]}"#;
        let narrow = r#"{"Version":"2012-10-17","Statement":[{"Sid":"auditor","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:root"},"Action":"sqs:GetQueueAttributes","Resource":"*"}]}"#;
        let queue_spec = |policy: &str| QueueSpec {
            name: Some("listener".into()),
            attributes: attrs(&[("Policy", policy)]),
            policy: ensure(),
            ..QueueSpec::default()
        };
        let queue = client.ensure_queue(&queue_spec(allow_sns)).await.unwrap().resource.unwrap();
        tokio::time::advance(LAG + Duration::from_secs(1)).await;
        client.ensure_queue(&queue_spec(narrow)).await.unwrap();
        let report = client.ensure_subscription(&spec(&events, &queue, None)).await.unwrap();
        assert_eq!(grants(&report), 1, "{:?}", report.actions);
        let policy = settled_policy(&client, &queue).await;
        assert!(policy_doc::allows_topic(&policy, &queue.arn, &events.arn), "{policy}");
        assert!(!policy.to_string().contains(r#""Sid":"sns""#), "{policy}");
    }
}

#[tokio::test]
async fn statements_of_other_tools_stay_after_the_queue_spec_wrote_its_policy() {
    // No stale reads: another tool adds a statement right after the queue was created with the
    // spec's policy, and a subscription then adds its own.
    let client = client();
    let (events, _) = topic_and_queue(&client, "events", "unused").await;
    let own = r#"{"Version":"2012-10-17","Statement":[{"Sid":"auditor","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:root"},"Action":"sqs:GetQueueAttributes","Resource":"*"}]}"#;
    let spec = QueueSpec {
        name: Some("listener".into()),
        attributes: attrs(&[("Policy", own)]),
        policy: create(),
        ..QueueSpec::default()
    };
    let queue = client.ensure_queue(&spec).await.unwrap().resource.unwrap();
    let with_tool = r#"{"Version":"2012-10-17","Statement":[{"Sid":"auditor","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:root"},"Action":"sqs:GetQueueAttributes","Resource":"*"},{"Sid":"tool","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::222222222222:root"},"Action":"sqs:SendMessage","Resource":"*"}]}"#;
    client.backend().sqs.set_queue_attributes(&queue.url, &attrs(&[("Policy", with_tool)])).await.unwrap();
    let before = client.queue_attributes(&queue.url).await.unwrap()["Policy"].clone();
    assert!(before.contains(r#""Sid":"tool""#) && before.contains(r#""Sid":"auditor""#), "{before}");
    subscribe(&client, &events, &queue, None).await;
    let policy = client.queue_attributes(&queue.url).await.unwrap()["Policy"].clone();
    assert!(policy.contains(r#""Sid":"tool""#) && policy.contains(r#""Sid":"auditor""#), "{policy}");
    assert!(allows(&client, &queue, &events).await);
}

const PARTNER_TOPIC: &str = "arn:aws:sns:us-east-1:222222222222:orders";
const OWN_QUEUE: &str = "arn:aws:sqs:us-east-1:111111111111:work";

/// The clients of a queue's account and of another account's topic, whose policy lets the queue's
/// account do `allowed`.
fn two_accounts(allowed: &[&str]) -> (MemoryBroker, Client, Client) {
    let broker = MemoryBroker::new("us-east-1", "111111111111");
    broker.create_queue("work", None, &StringMap::new()).unwrap();
    let statement = serde_json::json!({"Version": "2012-10-17", "Statement": {
        "Effect": "Allow", "Principal": {"AWS": "111111111111"}, "Action": allowed, "Resource": PARTNER_TOPIC,
    }});
    let policy = attrs(&[("Policy", &statement.to_string())]);
    let topic = if allowed.is_empty() { &StringMap::new() } else { &policy };
    broker.create_topic("orders", Some("222222222222"), topic).unwrap();
    let client = |account: &str| Client::with_backend(broker.backend_for(account), ClientConfig::default()).unwrap();
    let (own, partner) = (client("111111111111"), client("222222222222"));
    (broker, own, partner)
}

fn across_accounts(manage_queue_policy: bool, policy: ProvisionPolicy) -> SubscriptionSpec {
    SubscriptionSpec {
        topic_arn: PARTNER_TOPIC.into(),
        queue_arn: OWN_QUEUE.into(),
        queue_url: "memory://us-east-1/111111111111/work".into(),
        attributes: attrs(&[("RawMessageDelivery", "true")]),
        manage_queue_policy,
        dead_letter_queue_url: None,
        dead_letter_queue_arn: None,
        policy,
    }
}

async fn delivered(broker: &MemoryBroker, topic: &Client) -> usize {
    let request = crate::backend::PublishRequest { message: "m".into(), ..Default::default() };
    topic.backend().sns.publish(PARTNER_TOPIC, request).await.unwrap();
    broker
        .queue_messages("memory://us-east-1/111111111111/work")
        .unwrap()
        .iter()
        .filter(|message| message.body == "m")
        .count()
}

#[tokio::test]
async fn a_queues_owner_subscribes_to_a_topic_that_allows_subscribing_alone() {
    // The policy AWS documents for the topic: listing its subscriptions is refused.
    let (broker, own, partner) = two_accounts(&["sns:Subscribe"]);
    let report = own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap();
    assert!(report.error.is_none() && report.drift.is_empty(), "{report:?}");
    let subscription = report.resource.unwrap().arn;
    assert!(subscription.starts_with(PARTNER_TOPIC), "{subscription}");
    assert_eq!(delivered(&broker, &partner).await, 1);
    // Every start finds the same one.
    let again = own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap();
    assert_eq!((again.status, again.resource.unwrap().arn), (ProvisionStatus::Found, subscription));
    assert!(again.actions.is_empty());

    // Verifying alone needs the permission to list, and says so.
    let verify = across_accounts(true, ProvisionPolicy::default());
    let error = own.ensure_subscription(&verify).await.unwrap().error.unwrap().to_string();
    assert!(error.contains("sns:ListSubscriptionsByTopic") && error.contains("Provisioning.assume()"), "{error}");
    let topic = TopicSpec { arn: Some(PARTNER_TOPIC.into()), policy: ensure(), ..TopicSpec::default() };
    let error = own.ensure_topic(&topic).await.unwrap().error.unwrap().to_string();
    assert!(error.contains("sns:GetTopicAttributes") && error.contains("Provisioning.assume()"), "{error}");
}

#[tokio::test]
async fn a_topic_that_does_not_let_the_account_subscribe_says_what_to_allow() {
    let (_, own, _) = two_accounts(&["sns:ListSubscriptionsByTopic"]);
    let report = own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Failed);
    let error = report.error.unwrap().to_string();
    assert!(error.contains("allow sns:Subscribe") && error.contains("AuthorizationError"), "{error}");
}

#[tokio::test]
async fn a_topics_owner_subscribes_a_queue_its_owner_confirms() {
    let (broker, own, partner) = two_accounts(&[]);
    // Only the queue's account can change its policy.
    let report = partner.ensure_subscription(&across_accounts(true, ensure())).await.unwrap();
    let error = report.error.unwrap().to_string();
    assert!(error.contains("manage_queue_policy=False") && error.contains(OWN_QUEUE), "{error}");

    let verify = across_accounts(false, ProvisionPolicy::default());
    assert_eq!(partner.ensure_subscription(&verify).await.unwrap().status, ProvisionStatus::Missing);
    let report = partner.ensure_subscription(&across_accounts(false, ensure())).await.unwrap();
    assert_eq!(report.status, ProvisionStatus::Created);
    let pending = Drift {
        attribute: "PendingConfirmation".into(),
        expected: "false".into(),
        actual: Some("true".into()),
        mutable: false,
    };
    assert_eq!(report.drift, std::slice::from_ref(&pending));
    let subscription = report.resource.unwrap().arn;
    // Looked up, it is there but not confirmed, and SNS does not list its ARN.
    let report = partner.ensure_subscription(&verify).await.unwrap();
    assert_eq!((report.status, &report.drift), (ProvisionStatus::Found, &vec![pending.clone()]));
    assert_eq!(report.resource.unwrap().arn, "");

    // The queue's policy did not let the first request through: provisioning asks again.
    let url = "memory://us-east-1/111111111111/work";
    assert!(broker.queue_messages(url).unwrap().is_empty());
    let allowed = policy_doc::with_topic_permission(None, OWN_QUEUE, PARTNER_TOPIC).unwrap().unwrap();
    own.backend().sqs.set_queue_attributes(url, &attrs(&[("Policy", &allowed)])).await.unwrap();
    let report = partner.ensure_subscription(&across_accounts(false, ensure())).await.unwrap();
    assert_eq!((report.status, &report.drift), (ProvisionStatus::Found, &vec![pending]));
    assert_eq!(report.actions, ["requested the confirmation of the subscription again"]);
    assert_eq!(report.resource.unwrap().arn, subscription);
    let requests = broker.queue_messages(url).unwrap();
    let request: serde_json::Value = serde_json::from_str(&requests[0].body).unwrap();
    assert_eq!(delivered(&broker, &partner).await, 0);
    own.backend().sns.confirm_subscription(PARTNER_TOPIC, request["Token"].as_str().unwrap()).await.unwrap();
    assert_eq!(delivered(&broker, &partner).await, 1);
    let report = partner.ensure_subscription(&across_accounts(false, ensure())).await.unwrap();
    assert!(report.drift.is_empty() && report.actions.is_empty(), "{report:?}");
}

#[tokio::test]
async fn subscriptions_another_account_made_cannot_be_verified() {
    let (_, own, partner) = two_accounts(&["sns:Subscribe"]);
    own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap();
    let report = partner.ensure_subscription(&across_accounts(false, ProvisionPolicy::default())).await.unwrap();
    let error = report.error.unwrap().to_string();
    assert!(error.contains("which account 111111111111 made"), "{error}");
}

#[tokio::test]
async fn topics_deliver_whatever_the_queue_policy_was_before_provisioning() {
    // Provisioning reads the policy to tell whether the topic is allowed, SQS to decide.
    let allow = |principal: serde_json::Value, condition: serde_json::Value| {
        serde_json::json!({"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": principal, "Action": "sqs:SendMessage", "Resource": OWN_QUEUE,
            "Condition": condition,
        }]})
        .to_string()
    };
    let sns = serde_json::json!({"Service": "sns.amazonaws.com"});
    for policy in [
        allow(sns.clone(), serde_json::json!({"ArnEquals": {"aws:SourceArn": PARTNER_TOPIC}})),
        allow(sns.clone(), serde_json::json!({"ArnEquals": {"aws:SourceArn": "arn:aws:sns:*:222222222222:*"}})),
        allow(sns.clone(), serde_json::json!({"ArnLike": {"aws:SourceArn": "arn:aws:sns:*"}})),
        allow(sns.clone(), serde_json::json!({"StringLike": {"aws:SourceArn": "arn:aws:sns:*"}})),
        allow(sns.clone(), serde_json::json!({"StringEquals": {"aws:SourceAccount": "222222222222"}})),
        allow(sns.clone(), serde_json::json!({"StringEquals": {"aws:SourceAccount": "111111111111"}})),
        allow(sns.clone(), serde_json::json!({"StringEquals": {"aws:SourceOwner": "222222222222"}})),
        allow(sns.clone(), serde_json::json!({"StringEquals": {"aws:PrincipalOrgID": "o-1"}})),
        allow(sns, serde_json::json!({"ArnNotLike": {"aws:SourceArn": "arn:aws:sns:*:111111111111:*"}})),
        allow(serde_json::json!({"AWS": "222222222222"}), serde_json::json!({})),
        allow(serde_json::json!("*"), serde_json::json!({})),
    ] {
        let (broker, own, partner) = two_accounts(&["sns:Subscribe"]);
        let url = "memory://us-east-1/111111111111/work";
        own.backend().sqs.set_queue_attributes(url, &attrs(&[("Policy", &policy)])).await.unwrap();
        let report = own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap();
        assert!(report.error.is_none(), "{policy}: {report:?}");
        assert_eq!(delivered(&broker, &partner).await, 1, "{policy}");
    }
}

#[tokio::test]
async fn a_subscription_the_topics_owner_removed_is_missing_and_says_why_it_cannot_be_made() {
    let (broker, own, partner) = two_accounts(&["sns:Subscribe", "sns:ListSubscriptionsByTopic"]);
    let subscription = own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap().resource.unwrap().arn;
    partner.backend().sns.unsubscribe(&subscription).await.unwrap();
    // SNS lists it as "Deleted", which is not a subscription that waits for its confirmation.
    let report = own.ensure_subscription(&across_accounts(true, ProvisionPolicy::default())).await.unwrap();
    assert_eq!((report.status, report.drift.len()), (ProvisionStatus::Missing, 0));
    let report = own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap();
    let error = report.error.unwrap().to_string();
    assert!(error.contains("removed by another account") && error.contains("72 hours"), "{error}");
    // Another account's subscription next to it is the one there is.
    partner.backend().sns.subscribe(PARTNER_TOPIC, "sqs", OWN_QUEUE, &StringMap::new()).await.unwrap();
    let request = broker.queue_messages("memory://us-east-1/111111111111/work").unwrap().pop().unwrap();
    let token = serde_json::from_str::<serde_json::Value>(&request.body).unwrap()["Token"].clone();
    own.backend().sns.confirm_subscription(PARTNER_TOPIC, token.as_str().unwrap()).await.unwrap();
    let verify = across_accounts(false, ProvisionPolicy::default());
    assert_eq!(partner.ensure_subscription(&verify).await.unwrap().status, ProvisionStatus::Found);
}

#[tokio::test]
async fn a_subscription_the_topics_owner_removed_does_not_keep_the_queues_permission() {
    let url = "memory://us-east-1/111111111111/work";
    for prune in [true, false] {
        let (_, own, partner) = two_accounts(&["sns:Subscribe", "sns:ListSubscriptionsByTopic"]);
        let subscription = own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap().resource.unwrap();
        partner.backend().sns.unsubscribe(&subscription.arn).await.unwrap();
        // SNS lists it as "Deleted" for 72 hours, in which it delivers nothing.
        if prune {
            assert_eq!(own.prune_topic_permissions(url, OWN_QUEUE).await.unwrap(), [PARTNER_TOPIC]);
        } else {
            let known =
                SubscriptionTargets { topic_arn: PARTNER_TOPIC.into(), queue_arns: vec![OWN_QUEUE.to_string()] };
            assert_eq!(own.delete_subscription(&subscription.arn, Some(&known)).await.unwrap(), [OWN_QUEUE]);
        }
        let policy = own.queue_attributes(url).await.unwrap().remove("Policy").unwrap_or_default();
        assert!(!policy.contains(PARTNER_TOPIC), "{policy}");
    }
    // One that waits for its confirmation will deliver, so its permission stays.
    let (_, own, partner) = two_accounts(&["sns:Subscribe", "sns:ListSubscriptionsByTopic"]);
    let subscription = own.ensure_subscription(&across_accounts(true, ensure())).await.unwrap().resource.unwrap();
    own.backend().sns.unsubscribe(&subscription.arn).await.unwrap();
    partner.backend().sns.subscribe(PARTNER_TOPIC, "sqs", OWN_QUEUE, &StringMap::new()).await.unwrap();
    assert!(own.prune_topic_permissions(url, OWN_QUEUE).await.unwrap().is_empty());
}

/// fanferro's list of topics in a queue's policy: many topics, SQS's quotas, the statements that
/// versions up to 0.12 added for each topic, other writers and other people's statements.
mod topic_lists {
    use std::sync::Arc;
    use std::time::Duration;

    use proptest::prelude::*;
    use serde_json::{Value, json};

    use super::super::recent_writes::PROPAGATION;
    use super::stale_reads::{grants, spec};
    use super::*;
    use crate::backend::Backend;
    use crate::backend::testing::{AttributeWriteFailure, OddAttributeWrites};

    const LAG: Duration = Duration::from_secs(60);
    /// A statement and a policy without a `Version`, as somebody may have written them.
    const THEIRS: &str = r#"{"Sid":"theirs","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::111111111111:root"},"Action":["sqs:GetQueueUrl"],"Resource":"*"}"#;

    fn broker_and_client() -> (MemoryBroker, Client) {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let client = Client::with_backend(broker.backend(), ClientConfig::default()).unwrap();
        (broker, client)
    }

    fn another_client(broker: &MemoryBroker) -> Client {
        Client::with_backend(broker.backend(), ClientConfig::default()).unwrap()
    }

    async fn topics(client: &Client, names: impl IntoIterator<Item = String>) -> Vec<TopicInfo> {
        let mut topics = Vec::new();
        for name in names {
            let topic = TopicSpec { name: Some(name), policy: ensure(), ..TopicSpec::default() };
            topics.push(client.ensure_topic(&topic).await.unwrap().resource.unwrap());
        }
        topics
    }

    async fn numbered(client: &Client, count: usize) -> Vec<TopicInfo> {
        topics(client, (0..count).map(|index| format!("events-{index}"))).await
    }

    async fn listener(client: &Client) -> QueueInfo {
        let queue = QueueSpec { name: Some("listener".into()), policy: ensure(), ..QueueSpec::default() };
        client.ensure_queue(&queue).await.unwrap().resource.unwrap()
    }

    fn with_policy(policy: &str) -> QueueSpec {
        QueueSpec {
            name: Some("listener".into()),
            attributes: attrs(&[("Policy", policy)]),
            policy: ensure(),
            ..QueueSpec::default()
        }
    }

    async fn set_policy(client: &Client, queue: &QueueInfo, policy: &str) {
        client.backend().sqs.set_queue_attributes(&queue.url, &attrs(&[("Policy", policy)])).await.unwrap();
    }

    async fn policy_text(client: &Client, queue: &QueueInfo) -> String {
        client.queue_attributes(&queue.url).await.unwrap().get("Policy").cloned().unwrap_or_default()
    }

    fn statements(policy: &str) -> Vec<Value> {
        if policy.is_empty() {
            return Vec::new();
        }
        serde_json::from_str::<Value>(policy).unwrap()["Statement"].as_array().unwrap().clone()
    }

    fn policy_of(statements: &[Value]) -> String {
        json!({"Version": "2012-10-17", "Statement": statements}).to_string()
    }

    /// The policy an older fanferro leaves: a statement for each topic.
    fn single_topics(queue: &QueueInfo, topics: &[TopicInfo]) -> Vec<Value> {
        topics.iter().map(|topic| policy_doc::single_topic_statement(&queue.arn, &topic.arn)).collect()
    }

    /// What fanferro up to 0.12 does to allow a topic: a statement for it when none allows it.
    async fn older_fanferro_allows(client: &Client, queue: &QueueInfo, topic: &TopicInfo) -> bool {
        let policy = policy_text(client, queue).await;
        if policy_doc::policy_allows(&policy, &queue.arn, &topic.arn) {
            return false;
        }
        let mut statements = statements(&policy);
        let own = policy_doc::single_topic_statement(&queue.arn, &topic.arn);
        statements.retain(|statement| statement["Sid"] != own["Sid"]);
        statements.push(own);
        set_policy(client, queue, &policy_of(&statements)).await;
        true
    }

    /// How many of `topics` deliver to the queue.
    async fn delivering(client: &Client, queue: &QueueInfo, topics: &[TopicInfo]) -> usize {
        let count = async || {
            let attributes = client.queue_attributes(&queue.url).await.unwrap();
            attributes["ApproximateNumberOfMessages"].parse::<usize>().unwrap()
        };
        let before = count().await;
        for topic in topics {
            let entry = crate::backend::PublishRequest { message: "x".into(), ..Default::default() };
            client.backend().sns.publish(&topic.arn, entry).await.unwrap();
        }
        count().await - before
    }

    #[tokio::test(start_paused = true)]
    async fn a_queue_takes_a_hundred_topics_in_one_statement() {
        for (count, lag) in [(25, Duration::ZERO), (100, Duration::ZERO), (25, LAG), (100, LAG)] {
            let (broker, client) = broker_and_client();
            let topics = numbered(&client, count).await;
            let queue = listener(&client).await;
            broker.lag_queue_attributes(lag);
            for topic in &topics {
                let report = client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap();
                assert!(report.error.is_none(), "{:?}", report.error);
                assert_eq!(report.actions.len(), 2, "allowed and subscribed: {:?}", report.actions);
            }
            tokio::time::advance(LAG).await;
            let policy = policy_text(&client, &queue).await;
            let listed: Vec<&str> = topics.iter().map(|topic| topic.arn.as_str()).collect();
            assert_eq!(statements(&policy).len(), 1);
            assert_eq!(statements(&policy)[0]["Sid"], policy_doc::TOPICS_SID);
            assert_eq!(policy_doc::managed_topics(&policy, &queue.arn), listed);
            assert_eq!(delivering(&client, &queue, &topics).await, count);
            // Nothing is written again, and a verify-only run finds nothing.
            let verify = SubscriptionSpec { policy: ProvisionPolicy::default(), ..spec(&topics[3], &queue, None) };
            assert!(client.ensure_subscription(&verify).await.unwrap().drift.is_empty());
            let report = client.ensure_subscription(&spec(&topics[3], &queue, None)).await.unwrap();
            assert!(report.actions.is_empty(), "{:?}", report.actions);
        }
    }

    #[tokio::test]
    async fn a_policy_over_the_quota_is_not_written_and_says_what_to_change() {
        let (_, client) = broker_and_client();
        let long = |index: usize| format!("events-{index:0>200}");
        let topics = topics(&client, (0..40).map(long)).await;
        let queue = listener(&client).await;
        let mut allowed = 0;
        let error = loop {
            let report = client.ensure_subscription(&spec(&topics[allowed], &queue, None)).await.unwrap();
            match report.error {
                None => allowed += 1,
                Some(error) => break error,
            }
        };
        assert!(allowed > 30, "{allowed}");
        assert!(matches!(error, Error::Validation(_)), "refused before the write: {error:?}");
        let text = error.to_string();
        for part in ["bytes", "8,192 bytes", "aws:SourceArn pattern", "aws:SourceAccount", "prune_topic_permissions()"]
        {
            assert!(text.contains(part), "{part}: {text}");
        }
        // The topics allowed so far still are, and one of them can be removed and added again.
        assert_eq!(delivering(&client, &queue, &topics).await, allowed);
        assert!(client.backend().sns.list_subscriptions_by_topic(&topics[allowed].arn).await.unwrap().is_empty());
        let gone = client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap().resource.unwrap();
        client.delete_subscription(&gone.arn, Some(&SubscriptionTargets::default())).await.unwrap();
        assert!(client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap().error.is_none());

        // What the error suggests works, though the pattern alone would not fit next to the list.
        let pattern = json!({"Sid": "pattern", "Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"},
            "Action": "sqs:SendMessage", "Resource": queue.arn,
            "Condition": {"ArnLike": {"aws:SourceArn": "arn:aws:sns:*:000000000000:events-*"}}});
        let own = with_policy(&policy_of(&[pattern]));
        let report = client.ensure_queue(&own).await.unwrap();
        assert_eq!(report.status, ProvisionStatus::Updated, "{:?}", report.error);
        for topic in &topics {
            let report = client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap();
            assert!(report.error.is_none() && grants(&report) == 0, "{report:?}");
        }
        assert_eq!(delivering(&client, &queue, &topics).await, topics.len());
        let report = client.ensure_queue(&own).await.unwrap();
        assert!(report.actions.is_empty() && report.drift.is_empty(), "{report:?}");
    }

    #[tokio::test]
    async fn too_many_statements_of_others_are_refused_before_the_write() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 1).await;
        let queue = listener(&client).await;
        let mut others: Vec<Value> = Vec::new();
        for index in 0..20 {
            let mut statement: Value = serde_json::from_str(THEIRS).unwrap();
            statement["Sid"] = format!("theirs-{index}").into();
            others.push(statement);
        }
        set_policy(&client, &queue, &policy_of(&others)).await;
        let report = client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        assert!(report.error.unwrap().to_string().contains("21 statements"));
        assert_eq!(statements(&policy_text(&client, &queue).await), others);
    }

    #[tokio::test]
    async fn statements_for_single_topics_are_read_and_merged_only_by_a_write_that_is_due() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 21).await;
        let queue = listener(&client).await;
        let theirs: Value = serde_json::from_str(THEIRS).unwrap();
        let mut old = vec![theirs.clone()];
        old.extend(single_topics(&queue, &topics[..19]));
        set_policy(&client, &queue, &policy_of(&old)).await;

        // They count: neither subscriptions nor the queue (with a policy of its own) write anything.
        for topic in &topics[..19] {
            let verify = SubscriptionSpec { policy: ProvisionPolicy::default(), ..spec(topic, &queue, None) };
            client.backend().sns.subscribe(&topic.arn, "sqs", &queue.arn, &StringMap::new()).await.unwrap();
            assert!(client.ensure_subscription(&verify).await.unwrap().drift.is_empty());
            assert!(client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap().actions.is_empty());
        }
        let own = with_policy(&policy_of(std::slice::from_ref(&theirs)));
        let verify = QueueSpec { policy: ProvisionPolicy::default(), ..own.clone() };
        assert!(client.ensure_queue(&verify).await.unwrap().drift.is_empty());
        assert!(client.ensure_queue(&own).await.unwrap().actions.is_empty());
        assert_eq!(statements(&policy_text(&client, &queue).await), old);

        // The next topics are written anyway, which merges them, and says so once.
        let report = client.ensure_subscription(&spec(&topics[19], &queue, None)).await.unwrap();
        let merged =
            format!("merged 19 single-topic statements in the policy of {} into its list of topics", queue.arn);
        assert!(report.actions.contains(&merged), "{:?}", report.actions);
        let report = client.ensure_subscription(&spec(&topics[20], &queue, None)).await.unwrap();
        assert!(grants(&report) == 1 && !report.actions.iter().any(|action| action.starts_with("merged")));
        let policy = policy_text(&client, &queue).await;
        assert_eq!(statements(&policy).len(), 2);
        assert_eq!(statements(&policy)[0], theirs);
        assert_eq!(delivering(&client, &queue, &topics).await, 21);
        assert!(client.ensure_queue(&own).await.unwrap().actions.is_empty());
    }

    #[tokio::test]
    async fn queue_policies_merge_statements_for_single_topics_when_they_change() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 20).await;
        let queue = listener(&client).await;
        set_policy(&client, &queue, &policy_of(&single_topics(&queue, &topics))).await;
        // 21 statements, were they kept as they are.
        let own = with_policy(&policy_of(&[serde_json::from_str(THEIRS).unwrap()]));
        let report = client.ensure_queue(&own).await.unwrap();
        assert!(report.error.is_none(), "{:?}", report.error);
        assert!(
            report.actions.iter().any(|action| action.starts_with("merged 20 single-topic statements")),
            "{:?}",
            report.actions
        );
        let policy = policy_text(&client, &queue).await;
        assert_eq!(statements(&policy).len(), 2);
        assert_eq!(policy_doc::managed_topics(&policy, &queue.arn).len(), 20);
        let report = client.ensure_queue(&own).await.unwrap();
        assert!(report.actions.is_empty() && report.drift.is_empty(), "{report:?}");
    }

    #[tokio::test]
    async fn a_queue_policy_with_a_copy_of_fanferros_statements_is_not_written_again_and_again() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 3).await;
        let queue = listener(&client).await;
        let lists = [
            single_topics(&queue, &topics[..1]),
            statements(&policy_doc::with_topic_permission(None, &queue.arn, &topics[0].arn).unwrap().unwrap()),
        ];
        for copied in lists {
            set_policy(&client, &queue, "").await;
            let own = with_policy(&policy_of(&copied));
            client.ensure_queue(&own).await.unwrap();
            for topic in &topics[1..] {
                client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap();
            }
            let report = client.ensure_queue(&own).await.unwrap();
            assert!(report.actions.is_empty() && report.drift.is_empty(), "{report:?}");
            let policy = policy_text(&client, &queue).await;
            assert_eq!(policy_doc::managed_topics(&policy, &queue.arn).len(), 3, "{policy}");
        }
    }

    #[tokio::test]
    async fn topics_are_revoked_one_by_one_from_either_form() {
        let (broker, client) = broker_and_client();
        let topics = numbered(&client, 4).await;
        let queue = listener(&client).await;
        let theirs: Value = serde_json::from_str(THEIRS).unwrap();
        let mut old = single_topics(&queue, &topics[..2]);
        old.insert(1, theirs.clone());
        set_policy(&client, &queue, &policy_of(&old)).await;
        let mut subscriptions = Vec::new();
        for topic in &topics {
            subscriptions.push(client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap().resource.unwrap());
        }
        let delete = async |index: usize| {
            let targets = SubscriptionTargets::default();
            client.delete_subscription(&subscriptions[index].arn, Some(&targets)).await.unwrap()
        };
        assert_eq!(delete(1).await, [queue.arn.as_str()]);
        let policy = policy_text(&client, &queue).await;
        assert!(!policy_doc::policy_allows(&policy, &queue.arn, &topics[1].arn));
        assert_eq!(delivering(&client, &queue, &topics).await, 3);
        // Unsubscribed without fanferro: pruned.
        client.unsubscribe(&subscriptions[2].arn).await.unwrap();
        client.unsubscribe(&subscriptions[3].arn).await.unwrap();
        let pruned = client.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap();
        assert_eq!(pruned, [topics[2].arn.clone(), topics[3].arn.clone()]);
        // The last one takes the list with it, not the other statement.
        assert_eq!(delete(0).await, [queue.arn.as_str()]);
        assert_eq!(statements(&policy_text(&client, &queue).await), [theirs]);
        // And the policy, when nothing else is left of it.
        set_policy(&client, &queue, &policy_of(&single_topics(&queue, &topics[..1]))).await;
        let other = another_client(&broker);
        assert_eq!(other.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap(), [topics[0].arn.as_str()]);
        assert_eq!(policy_text(&client, &queue).await, "");
    }

    #[tokio::test]
    async fn statements_somebody_wrote_or_changed_stay_as_they_are() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 4).await;
        let queue = listener(&client).await;
        // Ids of fanferro's, but no longer what it wrote: narrowed, turned around, for any queue.
        let mut narrowed = policy_doc::single_topic_statement(&queue.arn, &topics[0].arn);
        narrowed["Condition"]["StringEquals"] = json!({"aws:SourceOrgID": "o-1234567890"});
        let mut denied = policy_doc::single_topic_statement(&queue.arn, "arn:aws:sns:us-east-1:000000000000:audit");
        denied["Effect"] = "Deny".into();
        let mut list = policy_doc::single_topic_statement(&queue.arn, &topics[1].arn);
        list["Sid"] = policy_doc::TOPICS_SID.into();
        list["Resource"] = "*".into();
        let theirs: Value = serde_json::from_str(THEIRS).unwrap();
        let written = [narrowed, denied, theirs, list];
        let text = json!({"Id": "made-by-hand", "Statement": written}).to_string();
        set_policy(&client, &queue, &text).await;

        for topic in &topics {
            assert!(client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap().error.is_none());
        }
        let policy = policy_text(&client, &queue).await;
        let document: Value = serde_json::from_str(&policy).unwrap();
        assert_eq!(document["Id"], "made-by-hand");
        assert!(document.get("Version").is_none(), "a policy without one is of 2008-10-17: {policy}");
        assert_eq!(statements(&policy)[..4], written);
        assert_eq!(statements(&policy)[4]["Sid"], format!("{}-2", policy_doc::TOPICS_SID));
        assert_eq!(delivering(&client, &queue, &topics).await, 4);
        // A queue spec's own policy keeps them, too, and pruning takes only fanferro's topics.
        let own = json!({"Sid": "own", "Effect": "Allow", "Principal": {"AWS": "arn:aws:iam::222222222222:root"},
            "Action": "sqs:GetQueueUrl", "Resource": "*"});
        client.ensure_queue(&with_policy(&policy_of(std::slice::from_ref(&own)))).await.unwrap();
        for topic in &topics {
            for subscription in client.backend().sns.list_subscriptions_by_topic(&topic.arn).await.unwrap() {
                client.unsubscribe(&subscription.subscription_arn).await.unwrap();
            }
        }
        client.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap();
        let [narrowed, denied, _, list] = written;
        assert_eq!(statements(&policy_text(&client, &queue).await), [own, narrowed, denied, list]);
    }

    #[tokio::test]
    async fn a_pattern_somebody_added_to_the_list_is_kept() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 2).await;
        let queue = listener(&client).await;
        client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        let pattern = "arn:aws:sns:us-east-1:000000000000:audit-*";
        let mut edited = statements(&policy_text(&client, &queue).await);
        edited[0]["Condition"]["ArnEquals"]["aws:SourceArn"] = json!([topics[0].arn, pattern]);
        set_policy(&client, &queue, &policy_of(&edited)).await;
        client.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        assert!(client.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap().is_empty());
        let policy = policy_text(&client, &queue).await;
        let listed = json!([topics[0].arn, pattern, topics[1].arn]);
        assert_eq!(statements(&policy)[0]["Condition"]["ArnEquals"]["aws:SourceArn"], listed);
    }

    #[tokio::test]
    async fn an_older_fanferro_beside_this_one_neither_undoes_nor_repeats_anything() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 4).await;
        let queue = listener(&client).await;
        for index in [0, 2] {
            client.ensure_subscription(&spec(&topics[index], &queue, None)).await.unwrap();
            assert!(older_fanferro_allows(&client, &queue, &topics[index + 1]).await);
        }
        let policy = policy_text(&client, &queue).await;
        for topic in &topics {
            // Each takes the other's topics for allowed.
            assert!(!older_fanferro_allows(&client, &queue, topic).await);
            client.backend().sns.subscribe(&topic.arn, "sqs", &queue.arn, &StringMap::new()).await.unwrap();
            assert!(client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap().actions.is_empty());
        }
        assert_eq!(policy_text(&client, &queue).await, policy, "nothing is written once all are allowed");
        assert_eq!(delivering(&client, &queue, &topics).await, 4);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_policy_is_not_merged_into_the_next_one() {
        let (broker, client) = broker_and_client();
        let topics = numbered(&client, 2).await;
        let queue = listener(&client).await;
        broker.fail(Fault { times: Some(1), ..Fault::new("sqs:SetQueueAttributes", "InvalidParameterValue") }).unwrap();
        let report = client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        assert!(report.error.is_some());
        client.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        let policy = policy_text(&client, &queue).await;
        assert_eq!(policy_doc::managed_topics(&policy, &queue.arn), [topics[1].arn.as_str()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_stale_read_does_not_drop_the_topics_another_process_allowed() {
        let (broker, client) = broker_and_client();
        let other = another_client(&broker);
        let topics = numbered(&client, 3).await;
        let queue = listener(&client).await;
        other.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        broker.lag_queue_attributes(LAG);
        // This client's first write lists the other's topic...
        client.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        // ...which the read before its second one does not show.
        broker.lag_queue_attributes(Duration::ZERO);
        let fresh = policy_text(&client, &queue).await;
        set_policy(&client, &queue, "").await;
        broker.lag_queue_attributes(LAG);
        set_policy(&client, &queue, &fresh).await;
        client.ensure_subscription(&spec(&topics[2], &queue, None)).await.unwrap();
        tokio::time::advance(LAG).await;
        assert_eq!(delivering(&client, &queue, &topics).await, 3);
    }

    /// A statement of somebody else's, with an id of its own.
    fn reader(id: &str) -> Value {
        let mut statement: Value = serde_json::from_str(THEIRS).unwrap();
        statement["Sid"] = id.into();
        statement
    }

    /// A statement that allows every topic whose name matches `names`.
    fn pattern(queue: &QueueInfo, names: &str) -> Value {
        json!({"Sid": "pattern", "Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"},
            "Action": "sqs:SendMessage", "Resource": queue.arn,
            "Condition": {"ArnLike": {"aws:SourceArn": format!("arn:aws:sns:*:000000000000:{names}")}}})
    }

    /// Subscribes topics until the policy is full; the last one did not fit.
    async fn fill(client: &Client, queue: &QueueInfo) -> Vec<TopicInfo> {
        let topics = topics(client, (0..40).map(|index| format!("events-{index:0>200}"))).await;
        for (index, topic) in topics.iter().enumerate() {
            if client.ensure_subscription(&spec(topic, queue, None)).await.unwrap().error.is_some() {
                return topics[..=index].to_vec();
            }
        }
        panic!("all topics fit");
    }

    async fn settled(client: &Client, queue: &QueueInfo) -> Vec<String> {
        tokio::time::advance(LAG + Duration::from_secs(1)).await;
        policy_doc::managed_topics(&policy_text(client, queue).await, &queue.arn)
    }

    async fn unsubscribe(client: &Client, topic: &TopicInfo) {
        let subscriptions = client.backend().sns.list_subscriptions_by_topic(&topic.arn).await.unwrap();
        let targets = SubscriptionTargets::default();
        client.delete_subscription(&subscriptions[0].subscription_arn, Some(&targets)).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn room_for_a_pattern_costs_no_more_topics_than_it_must() {
        let (_, client) = broker_and_client();
        let queue = listener(&client).await;
        let mut topics = fill(&client, &queue).await;
        topics.pop();
        tokio::time::advance(PROPAGATION).await;
        let report = client.ensure_queue(&with_policy(&policy_of(&[pattern(&queue, "events-*")]))).await.unwrap();
        let kept = settled(&client, &queue).await;
        let left_out = topics.len() - kept.len();
        assert!((1..=2).contains(&left_out), "{left_out}");
        let said = format!("took {left_out} topic");
        assert!(report.actions.iter().any(|action| action.starts_with(&said)), "{:?}", report.actions);
        assert_eq!(delivering(&client, &queue, &topics).await, topics.len());

        // Without the pattern again, only those are cut off, until they are provisioned.
        tokio::time::advance(PROPAGATION).await;
        client.ensure_queue(&with_policy(&policy_of(&[reader("one")]))).await.unwrap();
        assert_eq!(delivering(&client, &queue, &topics).await, topics.len() - left_out);
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_policy_copied_into_the_spec_with_a_pattern_settles() {
        let (_, client) = broker_and_client();
        let queue = listener(&client).await;
        fill(&client, &queue).await;
        let mut copy = statements(&policy_text(&client, &queue).await);
        copy.push(pattern(&queue, "events-*"));
        let own = with_policy(&policy_of(&copy));
        assert_eq!(client.ensure_queue(&own).await.unwrap().status, ProvisionStatus::Updated);
        for wait in [Duration::ZERO, PROPAGATION] {
            tokio::time::advance(wait).await;
            let verify = QueueSpec { policy: ProvisionPolicy::default(), ..own.clone() };
            assert!(client.ensure_queue(&verify).await.unwrap().drift.is_empty());
            let report = client.ensure_queue(&own).await.unwrap();
            assert!(report.error.is_none() && report.actions.is_empty(), "{report:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_pattern_taken_out_of_the_list_does_not_come_back() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 3).await;
        let queue = listener(&client).await;
        let wide = "arn:aws:sns:us-east-1:000000000000:other-*";
        let list = |topics: &[&str]| {
            let mut statement = policy_doc::single_topic_statement(&queue.arn, "");
            statement["Sid"] = policy_doc::TOPICS_SID.into();
            statement["Condition"]["ArnEquals"]["aws:SourceArn"] = json!(topics);
            policy_of(&[statement])
        };
        set_policy(&client, &queue, &list(&[&topics[0].arn, wide])).await;
        client.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        assert!(policy_text(&client, &queue).await.contains(wide));
        set_policy(&client, &queue, &list(&[&topics[0].arn, &topics[1].arn])).await;
        client.ensure_subscription(&spec(&topics[2], &queue, None)).await.unwrap();
        let policy = policy_text(&client, &queue).await;
        assert!(!policy.contains(wide), "{policy}");
        assert_eq!(policy_doc::managed_topics(&policy, &queue.arn).len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_list_somebody_narrowed_is_not_widened_from_memory() {
        let (broker, client) = broker_and_client();
        let other = another_client(&broker);
        let topics = numbered(&client, 3).await;
        let queue = listener(&client).await;
        other.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        client.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        let mut narrowed = statements(&policy_text(&client, &queue).await);
        narrowed[0]["Condition"]["StringEquals"] = json!({"aws:SourceOrgID": "o-1234567890"});
        set_policy(&client, &queue, &policy_of(&narrowed)).await;
        client.ensure_subscription(&spec(&topics[2], &queue, None)).await.unwrap();
        let policy = policy_text(&client, &queue).await;
        assert_eq!(statements(&policy)[0], narrowed[0]);
        // The other process's topic is not listed again; this client goes on allowing its own.
        let listed = [topics[1].arn.as_str(), topics[2].arn.as_str()];
        assert_eq!(policy_doc::managed_topics(&policy, &queue.arn), listed);
    }

    #[tokio::test(start_paused = true)]
    async fn topics_that_an_edited_statement_names_survive_stale_reads() {
        let (broker, client) = broker_and_client();
        let other = another_client(&broker);
        let topics = numbered(&client, 4).await;
        let queue = listener(&client).await;
        let mut edited = policy_doc::single_topic_statement(&queue.arn, &topics[0].arn);
        edited["Condition"]["ArnEquals"]["aws:SourceArn"] = json!([topics[0].arn, topics[1].arn]);
        edited["Condition"]["StringEquals"] = json!({"aws:SourceOrgID": "o-1234567890"});
        set_policy(&client, &queue, &policy_of(std::slice::from_ref(&edited))).await;
        tokio::time::advance(PROPAGATION).await;
        other.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        // The next read is from before both.
        let fresh = policy_text(&client, &queue).await;
        set_policy(&client, &queue, &policy_of(std::slice::from_ref(&edited))).await;
        broker.lag_queue_attributes(LAG);
        set_policy(&client, &queue, &fresh).await;
        client.ensure_subscription(&spec(&topics[2], &queue, None)).await.unwrap();
        client.ensure_queue(&with_policy(&policy_of(&[reader("one")]))).await.unwrap();
        assert_eq!(settled(&client, &queue).await.len(), 3);
        assert!(statements(&policy_text(&client, &queue).await).contains(&edited));
        // Allowed and removed at once, from a read that shows neither.
        client.ensure_subscription(&spec(&topics[3], &queue, None)).await.unwrap();
        unsubscribe(&client, &topics[3]).await;
        assert_eq!(settled(&client, &queue).await.len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_removal_that_failed_is_not_made_up_for_by_another_write() {
        let (broker, client) = broker_and_client();
        let other = another_client(&broker);
        let topics = numbered(&client, 2).await;
        let queue = listener(&client).await;
        client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        let subscription = client.backend().sns.list_subscriptions_by_topic(&topics[0].arn).await.unwrap().remove(0);
        broker.fail(Fault { times: Some(1), ..Fault::new("sqs:SetQueueAttributes", "Throttling") }).unwrap();
        let targets = SubscriptionTargets::default();
        client.delete_subscription(&subscription.subscription_arn, Some(&targets)).await.unwrap_err();
        // Another process finds the topic allowed still, and subscribes it.
        let report = other.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        assert_eq!(grants(&report), 0);
        client.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        client.ensure_queue(&with_policy(&policy_of(&[reader("one")]))).await.unwrap();
        assert_eq!(delivering(&client, &queue, &topics).await, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_removal_tried_again_after_a_stale_read_removes_the_topic() {
        let (broker, client) = broker_and_client();
        let other = another_client(&broker);
        let topics = numbered(&client, 2).await;
        let queue = listener(&client).await;
        broker.lag_queue_attributes(LAG);
        let fail = || broker.fail(Fault { times: Some(1), ..Fault::new("sqs:SetQueueAttributes", "Throttling") });
        client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        let targets = SubscriptionTargets { topic_arn: topics[0].arn.clone(), queue_arns: vec![queue.arn.clone()] };
        let subscription = client.backend().sns.list_subscriptions_by_topic(&topics[0].arn).await.unwrap().remove(0);
        let delete = async || client.delete_subscription(&subscription.subscription_arn, Some(&targets)).await;
        // No read shows the topic yet, which is still allowed after the first attempt.
        fail().unwrap();
        delete().await.unwrap_err();
        assert_eq!(delete().await.unwrap(), [queue.arn.as_str()]);
        assert!(settled(&client, &queue).await.is_empty());

        // Pruning, too, and a write for another topic in between keeps it, as others may count on it.
        client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        let again = client.backend().sns.list_subscriptions_by_topic(&topics[0].arn).await.unwrap().remove(0);
        client.unsubscribe(&again.subscription_arn).await.unwrap();
        fail().unwrap();
        client.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap_err();
        other.backend().sns.subscribe(&topics[0].arn, "sqs", &queue.arn, &StringMap::new()).await.unwrap();
        client.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        assert_eq!(settled(&client, &queue).await.len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_report_counts_topics_of_other_processes_that_made_room() {
        let (broker, client) = broker_and_client();
        let other = another_client(&broker);
        let queue = listener(&client).await;
        client.ensure_queue(&with_policy(&policy_of(&[reader("one")]))).await.unwrap();
        fill(&other, &queue).await;
        let own = with_policy(&policy_of(&[reader("one"), pattern(&queue, "events-*")]));
        let before = policy_doc::listed_topics(&policy_text(&client, &queue).await, &queue.arn).len();
        let report = client.ensure_queue(&own).await.unwrap();
        let after = policy_doc::listed_topics(&policy_text(&client, &queue).await, &queue.arn).len();
        assert!(after < before);
        let said = format!("took {} topic", before - after);
        assert!(report.actions.iter().any(|action| action.starts_with(&said)), "{said}: {:?}", report.actions);
    }

    #[tokio::test(start_paused = true)]
    async fn a_spec_with_copies_of_an_edited_statement_settles() {
        let (_, client) = broker_and_client();
        let topics = numbered(&client, 20).await;
        let queue = listener(&client).await;
        let copies = single_topics(&queue, &topics);
        let mut edited = copies.clone();
        edited[3]["Condition"]["StringEquals"] = json!({"aws:SourceOrgID": "o-1234567890"});
        set_policy(&client, &queue, &policy_of(&edited)).await;
        // 21 statements, which only merging makes fit.
        let own = with_policy(&policy_of(&[&[reader("one")], copies.as_slice()].concat()));
        assert_eq!(client.ensure_queue(&own).await.unwrap().status, ProvisionStatus::Updated);
        for wait in [Duration::ZERO, PROPAGATION] {
            tokio::time::advance(wait).await;
            let report = client.ensure_queue(&own).await.unwrap();
            assert!(report.error.is_none() && report.actions.is_empty(), "{report:?}");
        }
        assert_eq!(delivering(&client, &queue, &topics).await, 0, "none is subscribed");
        assert_eq!(settled(&client, &queue).await.len(), 20);
    }

    #[tokio::test(start_paused = true)]
    async fn a_removal_that_does_not_fit_says_why_and_works_later() {
        let (broker, client) = broker_and_client();
        let other = another_client(&broker);
        let queue = listener(&client).await;
        let topics = fill(&client, &queue).await;
        let more = numbered(&client, 12).await;
        // Another process makes room and takes it: this client still counts the three topics.
        for topic in &topics[..3] {
            unsubscribe(&other, topic).await;
        }
        let mut added = 0;
        while other.ensure_subscription(&spec(&more[added], &queue, None)).await.unwrap().error.is_none() {
            added += 1;
            if added == more.len() {
                break;
            }
        }
        assert!(added >= 8, "{added}");
        let subscription = client.backend().sns.list_subscriptions_by_topic(&topics[5].arn).await.unwrap().remove(0);
        let targets = SubscriptionTargets { topic_arn: topics[5].arn.clone(), queue_arns: vec![queue.arn.clone()] };
        let delete = async || client.delete_subscription(&subscription.subscription_arn, Some(&targets)).await;
        let error = delete().await.unwrap_err().to_string();
        for part in ["3 of the topics are not in the policy as SQS returned it", "two minutes from now"] {
            assert!(error.contains(part), "{part}: {error}");
        }
        tokio::time::advance(PROPAGATION).await;
        assert_eq!(delete().await.unwrap(), [queue.arn.as_str()]);
        assert_eq!(settled(&client, &queue).await.len(), topics.len() - 1 - 3 + added - 1);
    }

    #[tokio::test(start_paused = true)]
    async fn reports_count_only_what_the_write_changed() {
        let (broker, client) = broker_and_client();
        let queue = listener(&client).await;
        fill(&client, &queue).await;
        client.ensure_queue(&with_policy(&policy_of(&[pattern(&queue, "events-*")]))).await.unwrap();
        for topic in topics(&client, (0..5).map(|index| format!("other-{index}"))).await {
            let before = policy_doc::listed_topics(&policy_text(&client, &queue).await, &queue.arn);
            let report = client.ensure_subscription(&spec(&topic, &queue, None)).await.unwrap();
            let after = policy_doc::listed_topics(&policy_text(&client, &queue).await, &queue.arn);
            let left_out = before.iter().filter(|topic| !after.contains(topic)).count();
            let said = report.actions.iter().find(|action| action.starts_with("took"));
            assert_eq!(said.is_some(), left_out > 0, "{left_out}: {:?}", report.actions);
            assert!(said.is_none_or(|said| said.starts_with(&format!("took {left_out} "))), "{left_out}: {said:?}");
        }

        // The statements for single topics that a stale read shows are merged already.
        let queue = QueueSpec { name: Some("second".into()), policy: ensure(), ..QueueSpec::default() };
        let queue = client.ensure_queue(&queue).await.unwrap().resource.unwrap();
        let topics = numbered(&client, 5).await;
        set_policy(&client, &queue, &policy_of(&single_topics(&queue, &topics[..3]))).await;
        broker.lag_queue_attributes(LAG);
        for (topic, merged) in [(&topics[3], true), (&topics[4], false)] {
            let report = client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap();
            let said = report.actions.iter().any(|action| action.starts_with("merged 3 "));
            assert_eq!(said, merged, "{:?}", report.actions);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn pruning_with_nothing_to_prune_writes_nothing() {
        let (broker, client) = broker_and_client();
        let other = another_client(&broker);
        let topics = numbered(&client, 3).await;
        let queue = listener(&client).await;
        other.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        client.ensure_subscription(&spec(&topics[1], &queue, None)).await.unwrap();
        // Another process removes a topic this client's last write listed, and allows one that
        // this client's reads do not show yet: written back, they would drop it.
        broker.lag_queue_attributes(LAG / 2);
        tokio::time::advance(LAG).await;
        unsubscribe(&other, &topics[0]).await;
        tokio::time::advance(LAG / 3).await;
        other.ensure_subscription(&spec(&topics[2], &queue, None)).await.unwrap();
        tokio::time::advance(LAG / 4).await;
        assert!(client.prune_topic_permissions(&queue.url, &queue.arn).await.unwrap().is_empty());
        assert_eq!(settled(&client, &queue).await, [topics[1].arn.as_str(), topics[2].arn.as_str()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_topic_allowed_again_after_its_removal_survives_writes_that_fail() {
        // SQS throttles the write that allows it again, or that of its removal.
        for throttled_removal in [false, true] {
            let (broker, client) = broker_and_client();
            let topics = numbered(&client, 2).await;
            let queue = listener(&client).await;
            for topic in &topics {
                client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap();
            }
            tokio::time::advance(PROPAGATION).await;
            broker.lag_queue_attributes(LAG);
            let throttle = Fault { times: Some(1), ..Fault::new("sqs:SetQueueAttributes", "Throttling") };
            let subscriptions = client.backend().sns.list_subscriptions_by_topic(&topics[0].arn).await.unwrap();
            if throttled_removal {
                broker.fail(throttle.clone()).unwrap();
            }
            let targets = SubscriptionTargets { topic_arn: topics[0].arn.clone(), queue_arns: vec![queue.arn.clone()] };
            let delete = async || client.delete_subscription(&subscriptions[0].subscription_arn, Some(&targets)).await;
            assert_eq!(delete().await.is_err(), throttled_removal);
            if throttled_removal {
                assert_eq!(delete().await.unwrap(), [queue.arn.as_str()], "tried again");
            } else {
                broker.fail(throttle).unwrap();
            }
            // The report may hold the error: what counts is the policy after trying again.
            let _ = client.ensure_subscription(&spec(&topics[0], &queue, None)).await;
            let report = client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
            assert!(report.error.is_none(), "{:?}", report.error);
            assert_eq!(settled(&client, &queue).await.len(), 2, "throttled removal: {throttled_removal}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_queue_policy_put_back_within_a_minute_is_written() {
        let (broker, client) = broker_and_client();
        let topics = numbered(&client, 1).await;
        let queue = listener(&client).await;
        let (one, both) =
            (with_policy(&policy_of(&[reader("one")])), with_policy(&policy_of(&[reader("one"), reader("two")])));
        client.ensure_queue(&one).await.unwrap();
        client.ensure_subscription(&spec(&topics[0], &queue, None)).await.unwrap();
        tokio::time::advance(PROPAGATION).await;
        broker.lag_queue_attributes(LAG);
        client.ensure_queue(&both).await.unwrap();
        tokio::time::advance(Duration::from_secs(10)).await;
        // The read still shows the first policy, which is the wanted one.
        assert_eq!(client.ensure_queue(&one).await.unwrap().status, ProvisionStatus::Updated);
        assert_eq!(settled(&client, &queue).await, [topics[0].arn.as_str()]);
        assert_eq!(statements(&policy_text(&client, &queue).await).len(), 2);
        assert!(client.ensure_queue(&one).await.unwrap().actions.is_empty());
    }

    #[tokio::test]
    async fn sqs_judges_a_policy_over_the_quota_without_topics() {
        let (_, client) = broker_and_client();
        listener(&client).await;
        let others: Vec<Value> = (0..21).map(|index| reader(&format!("theirs-{index}"))).collect();
        let error = client.ensure_queue(&with_policy(&policy_of(&others))).await.unwrap().error.unwrap();
        assert!(!error.to_string().contains("fanferro lists"), "{error}");
    }

    /// What may happen to the policy of a queue that several processes share.
    #[derive(Clone, Debug)]
    enum Step {
        /// A client (by index) subscribes the queue to a topic.
        Subscribe(usize, usize),
        /// A client deletes its subscription to a topic, if there is one.
        Delete(usize, usize),
        /// A subscription is removed without fanferro, and a client prunes.
        Prune(usize, usize),
        /// A client provisions the queue with one of two policies of its own.
        Queue(usize, bool),
        /// A fanferro up to 0.12 subscribes the queue to a topic.
        Older(usize),
        /// Seconds pass.
        Wait(u64),
        /// The next write of queue attributes fails, and what made it is tried again.
        Fail(AttributeWriteFailure),
    }

    fn steps(clients: usize, older: bool, failures: bool) -> impl Strategy<Value = Vec<Step>> {
        const TOPICS: usize = 6;
        let step = prop_oneof![
            6 => (0..clients, 0..TOPICS).prop_map(|(client, topic)| Step::Subscribe(client, topic)),
            3 => (0..clients, 0..TOPICS).prop_map(|(client, topic)| Step::Delete(client, topic)),
            1 => (0..clients, 0..TOPICS).prop_map(|(client, topic)| Step::Prune(client, topic)),
            2 => (0..clients, any::<bool>()).prop_map(|(client, first)| Step::Queue(client, first)),
            (if older { 3 } else { 0 }) => (0..TOPICS).prop_map(Step::Older),
            3 => (1_u64..90).prop_map(Step::Wait),
            (if failures { 4 } else { 0 }) => prop_oneof![
                Just(Step::Fail(AttributeWriteFailure::Throttled)),
                Just(Step::Fail(AttributeWriteFailure::Unanswered)),
            ],
        ];
        proptest::collection::vec(step, 1..24)
    }

    /// Tries again what failed, as whoever provisions does.
    async fn twice<T>(run: impl AsyncFn() -> Result<T>) {
        if run().await.is_err() {
            run().await.map(drop).unwrap();
        }
    }

    /// Runs the steps on a queue whose policy starts with a statement of someone else's and an
    /// older fanferro's for the first two topics; checks that every subscribed topic delivers
    /// and no other one is allowed when `exact`, and that nobody else's statement changed.
    async fn run(steps: &[Step], clients: usize, lag: Duration, exact: bool) {
        let broker = MemoryBroker::new("us-east-1", "000000000000");
        let writes = Arc::new(OddAttributeWrites::new(broker.backend().sqs));
        let clients: Vec<Client> = (0..clients)
            .map(|_| {
                let backend = Backend { sqs: writes.clone(), ..broker.backend() };
                Client::with_backend(backend, ClientConfig::default()).unwrap()
            })
            .collect();
        let client = &clients[0];
        let topics = numbered(client, 6).await;
        let queue = listener(client).await;
        let theirs: Value = serde_json::from_str(THEIRS).unwrap();
        let mut edited = policy_doc::single_topic_statement(&queue.arn, "");
        edited["Sid"] = "fanferro-sns-by-hand".into();
        edited["Condition"] = json!({"ArnEquals": {"aws:SourceArn": [topics[1].arn, topics[2].arn]},
            "StringEquals": {"aws:SourceOrgID": "o-1234567890"}});
        let mut initial = single_topics(&queue, &topics[..2]);
        initial.insert(1, theirs.clone());
        initial.insert(2, edited.clone());
        set_policy(client, &queue, &policy_of(&initial)).await;
        let mut subscribed = [true, true, false, false, false, false];
        for topic in &topics[..2] {
            client.backend().sns.subscribe(&topic.arn, "sqs", &queue.arn, &StringMap::new()).await.unwrap();
        }
        broker.lag_queue_attributes(lag);
        let policies = [
            policy_of(std::slice::from_ref(&theirs)),
            policy_of(&[
                theirs.clone(),
                json!({"Sid": "more", "Effect": "Allow", "Principal": {"AWS": "222222222222"},
                "Action": "sqs:ReceiveMessage", "Resource": "*"}),
            ]),
        ];
        let subscriptions =
            async |topic: usize| client.backend().sns.list_subscriptions_by_topic(&topics[topic].arn).await.unwrap();
        let shared = clients.len() > 1;
        for step in steps {
            let mut failed = false;
            match *step {
                Step::Subscribe(by, topic) => {
                    twice(async || {
                        let report = clients[by].ensure_subscription(&spec(&topics[topic], &queue, None)).await?;
                        report.error.map_or(Ok(()), Err)
                    })
                    .await;
                    subscribed[topic] = true;
                }
                Step::Delete(by, topic) => {
                    for subscription in subscriptions(topic).await {
                        let arn = &subscription.subscription_arn;
                        let targets = SubscriptionTargets {
                            topic_arn: topics[topic].arn.clone(),
                            queue_arns: vec![queue.arn.clone()],
                        };
                        let delete = async || clients[by].delete_subscription(arn, Some(&targets)).await;
                        if shared {
                            // Nobody tries again: the topic may stay allowed, for others to count on.
                            failed |= delete().await.is_err();
                        } else {
                            twice(delete).await;
                        }
                    }
                    subscribed[topic] = false;
                }
                Step::Prune(by, topic) => {
                    for subscription in subscriptions(topic).await {
                        client.unsubscribe(&subscription.subscription_arn).await.unwrap();
                    }
                    subscribed[topic] = false;
                    let prune = async || clients[by].prune_topic_permissions(&queue.url, &queue.arn).await;
                    if shared {
                        failed = prune().await.is_err();
                    } else {
                        twice(prune).await;
                    }
                }
                Step::Queue(by, first) => {
                    twice(async || {
                        let report = clients[by].ensure_queue(&with_policy(&policies[usize::from(first)])).await?;
                        report.error.map_or(Ok(()), Err)
                    })
                    .await;
                }
                Step::Older(topic) => {
                    older_fanferro_allows(&another_client(&broker), &queue, &topics[topic]).await;
                    client
                        .backend()
                        .sns
                        .subscribe(&topics[topic].arn, "sqs", &queue.arn, &StringMap::new())
                        .await
                        .unwrap();
                    subscribed[topic] = true;
                }
                Step::Wait(seconds) => tokio::time::advance(Duration::from_secs(seconds)).await,
                Step::Fail(failure) => writes.fail_next(failure),
            }
            // Documented: a topic that another process allows within two minutes of a client removing
            // it is removed again by that client.
            if shared && !failed && matches!(step, Step::Delete(..) | Step::Prune(..)) {
                tokio::time::advance(PROPAGATION).await;
            }
        }
        // As SQS stores it once every write has propagated.
        tokio::time::advance(LAG + Duration::from_secs(1)).await;
        let policy = policy_text(client, &queue).await;
        assert!(statements(&policy).contains(&theirs), "{policy}");
        assert!(statements(&policy).contains(&edited), "{policy}");
        for (topic, subscribed) in topics.iter().zip(subscribed) {
            let allowed = policy_doc::policy_allows(&policy, &queue.arn, &topic.arn);
            let delivers = delivering(client, &queue, std::slice::from_ref(topic)).await == 1;
            assert_eq!(delivers, subscribed, "{}: {policy}", topic.arn);
            assert!(allowed || !subscribed, "{} lost: {policy}", topic.arn);
            // Without lag every prune sees every topic; a permission left over is harmless.
            assert!(!exact || allowed == subscribed, "{} left: {policy}", topic.arn);
        }
        if shared && steps.iter().any(|step| matches!(step, Step::Fail(_))) {
            // A client whose removal failed allows the topic with a write of its own until then.
            tokio::time::advance(PROPAGATION).await;
        }
        // Everything is as wanted: nobody writes any more, whatever the statements look like.
        for (topic, _) in topics.iter().zip(subscribed).filter(|(_, subscribed)| *subscribed) {
            for client in &clients {
                let report = client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap();
                assert!(report.actions.is_empty(), "{:?}", report.actions);
            }
            assert!(!older_fanferro_allows(client, &queue, topic).await);
        }
    }

    fn paused(run: impl Future<Output = ()>) {
        tokio::runtime::Builder::new_current_thread().enable_all().start_paused(true).build().unwrap().block_on(run);
    }

    proptest! {
        #[test]
        fn one_client_keeps_exactly_its_topics_whatever_the_reads_show(steps in steps(1, false, false)) {
            paused(run(&steps, 1, LAG, true));
        }

        #[test]
        fn processes_that_take_turns_keep_each_others_topics(steps in steps(3, true, false)) {
            paused(run(&steps, 3, Duration::ZERO, false));
        }

        #[test]
        fn processes_that_take_turns_keep_each_others_topics_when_writes_fail(steps in steps(3, true, true)) {
            paused(run(&steps, 3, Duration::ZERO, false));
        }

        #[test]
        fn one_client_keeps_its_topics_when_writes_fail(steps in steps(1, false, true)) {
            paused(run(&steps, 1, LAG, false));
        }
    }
}
