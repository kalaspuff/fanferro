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

#[tokio::test]
async fn a_queue_policy_over_the_quota_says_how_to_allow_more_topics() {
    use stale_reads::{grants, spec};
    let client = client();
    let mut topics = Vec::new();
    for index in 0..21 {
        let name = format!("events-{index}");
        let topic = TopicSpec { name: Some(name), policy: ensure(), ..TopicSpec::default() };
        topics.push(client.ensure_topic(&topic).await.unwrap().resource.unwrap());
    }
    let (_, queue) = topic_and_queue(&client, "unused", "listener").await;
    for topic in &topics[..20] {
        assert!(client.ensure_subscription(&spec(topic, &queue, None)).await.unwrap().error.is_none());
    }
    let report = client.ensure_subscription(&spec(&topics[20], &queue, None)).await.unwrap();
    let error = report.error.unwrap().to_string();
    assert!(error.contains("21 statements") && error.contains("aws:SourceArn pattern"), "{error}");
    // What it suggests works: one statement for all of them.
    let allow = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Principal":{"Service":"sns.amazonaws.com"},"Action":"sqs:SendMessage","Resource":"*","Condition":{"ArnLike":{"aws:SourceArn":"arn:aws:sns:*:*:events-*"}}}}"#;
    client.backend().sqs.set_queue_attributes(&queue.url, &attrs(&[("Policy", allow)])).await.unwrap();
    let report = client.ensure_subscription(&spec(&topics[20], &queue, None)).await.unwrap();
    assert!(report.error.is_none() && grants(&report) == 0, "{report:?}");
}
