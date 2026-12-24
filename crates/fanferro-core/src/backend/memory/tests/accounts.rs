//! Queues, topics and subscriptions of several accounts, and what policies allow.

use serde_json::{Value, json};

use super::*;
use crate::transport::sns_signature::{self, CertificateCache};

const OWN: &str = "111111111111";
const PARTNER: &str = "222222222222";
const TOPIC: &str = "arn:aws:sns:us-east-1:222222222222:orders";
const QUEUE: &str = "arn:aws:sqs:us-east-1:111111111111:work";
const QUEUE_URL: &str = "memory://us-east-1/111111111111/work";
const DLQ: &str = "arn:aws:sqs:us-east-1:111111111111:undelivered";

/// The queue `work` of one account and the topic `orders` of another.
struct Accounts {
    broker: MemoryBroker,
    own: Backend,
    partner: Backend,
}

fn policy(statement: &Value) -> StringMap {
    attributes(&[("Policy", &json!({"Version": "2012-10-17", "Statement": statement}).to_string())])
}

/// The policy AWS documents for a queue that takes the messages of a topic.
fn from_topic(queue_arn: &str) -> StringMap {
    policy(&json!({
        "Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"}, "Action": "sqs:SendMessage",
        "Resource": queue_arn, "Condition": {"ArnEquals": {"aws:SourceArn": TOPIC}},
    }))
}

/// A topic policy that lets an account do `actions`.
fn to_account(account: &str, actions: &[&str]) -> StringMap {
    policy(&json!({"Effect": "Allow", "Principal": {"AWS": account}, "Action": actions, "Resource": TOPIC}))
}

fn accounts(queue: &StringMap, topic: &StringMap) -> Accounts {
    let broker = MemoryBroker::new("us-east-1", OWN);
    assert_eq!(broker.create_queue("work", None, queue).unwrap(), QUEUE_URL);
    assert_eq!(broker.create_topic("orders", Some(PARTNER), topic).unwrap(), TOPIC);
    let (own, partner) = (broker.backend(), broker.backend_for(PARTNER));
    Accounts { broker, own, partner }
}

impl Accounts {
    async fn publish(&self, message: &str) {
        let request = PublishRequest { message: message.into(), ..PublishRequest::default() };
        self.partner.sns.publish(TOPIC, request).await.unwrap();
    }

    /// The bodies of the messages in a queue, which are taken out of it.
    fn take(&self, queue_url: &str) -> Vec<String> {
        let bodies = self.broker.queue_messages(queue_url).unwrap().into_iter().map(|m| m.body).collect();
        self.broker.inner.state.lock().queues.get_mut(queue_url).unwrap().messages.clear();
        bodies
    }
}

fn raw() -> StringMap {
    attributes(&[("RawMessageDelivery", "true")])
}

fn refusal(result: Result<impl std::fmt::Debug>) -> (String, String) {
    let error = result.unwrap_err();
    assert_eq!(error.aws().unwrap().kind, AwsErrorKind::AccessDenied, "{error}");
    assert_eq!(error.aws().unwrap().status, Some(403));
    code_and_message(&error)
}

#[tokio::test]
async fn sns_delivers_only_what_the_queue_policy_allows() {
    // Topics of the queue's own account need the permission too.
    let broker = MemoryBroker::new("us-east-1", OWN);
    let sns = broker.backend().sns;
    let topic = broker.create_topic("events", None, &StringMap::new()).unwrap();
    let url = broker.create_queue("work", None, &StringMap::new()).unwrap();
    sns.subscribe(&topic, "sqs", QUEUE, &raw()).await.unwrap();
    let publish = |message: &str| PublishRequest { message: message.into(), ..PublishRequest::default() };
    // The publisher does not hear of the messages that are dropped.
    sns.publish(&topic, publish("dropped")).await.unwrap();
    assert!(sns.publish_batch(&topic, vec![publish("dropped too")]).await.unwrap()[0].is_ok());
    assert!(broker.queue_messages(&url).unwrap().is_empty());

    allow_topics(&broker.backend(), &url).await;
    sns.publish(&topic, publish("delivered")).await.unwrap();
    // The policy counts as it is when SNS delivers.
    broker.backend().sqs.set_queue_attributes(&url, &attributes(&[("Policy", "")])).await.unwrap();
    sns.publish(&topic, publish("dropped again")).await.unwrap();
    let bodies: Vec<String> = broker.queue_messages(&url).unwrap().into_iter().map(|m| m.body).collect();
    assert_eq!(bodies, ["delivered"]);
}

#[tokio::test]
async fn a_queues_owner_subscribes_it_to_a_topic_that_lets_them() {
    let shared = accounts(&from_topic(QUEUE), &StringMap::new());
    let subscribe = async || shared.own.sns.subscribe(TOPIC, "sqs", QUEUE, &StringMap::new()).await;
    assert_eq!(
        refusal(subscribe().await),
        (
            "AuthorizationError".to_string(),
            format!(
                "User: arn:aws:iam::{OWN}:user/any is not authorized to perform: SNS:Subscribe on resource: {TOPIC} because no resource-based policy allows the SNS:Subscribe action"
            )
        )
    );
    // Only for the endpoints the topic's policy names.
    let endpoints = |endpoint: &str| {
        json!({"Effect": "Allow", "Principal": {"AWS": OWN}, "Action": "sns:Subscribe", "Resource": TOPIC,
               "Condition": {"StringLike": {"sns:Endpoint": endpoint}, "StringEquals": {"sns:Protocol": "sqs"}}})
    };
    let allow = async |statement: Value| {
        shared.partner.sns.set_topic_attribute(TOPIC, "Policy", &policy(&statement)["Policy"]).await.unwrap();
    };
    allow(endpoints("arn:aws:sqs:us-east-1:111111111111:other")).await;
    refusal(subscribe().await);
    allow(endpoints("arn:aws:sqs:us-east-1:111111111111:*")).await;
    let subscription = subscribe().await.unwrap();

    // Subscribed by its owner, the queue needs no confirmation.
    let read = shared.own.sns.get_subscription_attributes(&subscription).await.unwrap();
    assert_eq!((read["Owner"].as_str(), read["PendingConfirmation"].as_str()), (OWN, "false"));
    shared.publish("m").await;
    let delivered = shared.take(QUEUE_URL);
    let document: Value = serde_json::from_str(&delivered[0]).unwrap();
    assert_eq!((delivered.len(), &document["Message"], &document["TopicArn"]), (1, &json!("m"), &json!(TOPIC)));

    // The topic's owner sees who subscribed, and reads the attributes of its own subscriptions only.
    let listed = shared.partner.sns.list_subscriptions_by_topic(TOPIC).await.unwrap();
    assert_eq!((listed[0].subscription_arn.as_str(), listed[0].owner.as_str()), (subscription.as_str(), OWN));
    let (code, _) = refusal(shared.partner.sns.get_subscription_attributes(&subscription).await);
    assert_eq!(code, "AuthorizationError");
    refusal(shared.partner.sns.set_subscription_attribute(&subscription, "RawMessageDelivery", "true").await);
    // Allowing sns:Subscribe allows nothing else.
    refusal(shared.own.sns.list_subscriptions_by_topic(TOPIC).await);
    refusal(shared.own.sns.get_topic_attributes(TOPIC).await);
}

#[tokio::test(start_paused = true)]
async fn a_queue_someone_else_subscribes_receives_nothing_until_its_owner_confirms() {
    let shared = accounts(&from_topic(QUEUE), &StringMap::new());
    let subscription = shared.partner.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await.unwrap();
    let counts = async || {
        let read = shared.partner.sns.get_topic_attributes(TOPIC).await.unwrap();
        (read["SubscriptionsConfirmed"].clone(), read["SubscriptionsPending"].clone())
    };
    assert_eq!(counts().await, ("0".to_string(), "1".to_string()));
    let read = shared.partner.sns.get_subscription_attributes(&subscription).await.unwrap();
    assert_eq!((read["Owner"].as_str(), read["PendingConfirmation"].as_str()), (PARTNER, "true"));
    let listed = shared.partner.sns.list_subscriptions_by_topic(TOPIC).await.unwrap();
    assert_eq!((listed[0].subscription_arn.as_str(), listed[0].endpoint.as_str()), ("PendingConfirmation", QUEUE));
    shared.publish("too early").await;

    // The request is a signed document, whatever the subscription's delivery.
    let requests = shared.take(QUEUE_URL);
    assert_eq!(requests.len(), 1);
    let document: Value = serde_json::from_str(&requests[0]).unwrap();
    let token = document["Token"].as_str().unwrap();
    assert_eq!((&document["Type"], &document["TopicArn"]), (&json!("SubscriptionConfirmation"), &json!(TOPIC)));
    assert_eq!(
        document["SubscribeURL"],
        format!("https://sns.us-east-1.amazonaws.com/?Action=ConfirmSubscription&TopicArn={TOPIC}&Token={token}")
    );
    let text = |name: &str| document[name].as_str().map(str::to_string);
    let signed = SignedDocument {
        kind: text("Type").unwrap(),
        message: text("Message"),
        message_id: text("MessageId").unwrap(),
        subscribe_url: text("SubscribeURL"),
        timestamp: text("Timestamp"),
        token: text("Token"),
        topic_arn: text("TopicArn").unwrap(),
        signature_version: text("SignatureVersion"),
        signature: text("Signature"),
        signing_cert_url: text("SigningCertURL"),
        ..SignedDocument::default()
    };
    sns_signature::verify(&shared.own, &CertificateCache::default(), &signed, None).await.unwrap();

    let error = shared.partner.sns.unsubscribe(&subscription).await.unwrap_err();
    assert!(code_and_message(&error).1.contains("pending confirmation"), "{error}");
    let error = shared.own.sns.confirm_subscription(TOPIC, "guessed").await.unwrap_err();
    assert_eq!(code_and_message(&error).0, "InvalidParameter");
    // The queue's owner confirms with the token; confirming twice changes nothing.
    for _ in 0..2 {
        assert_eq!(shared.own.sns.confirm_subscription(TOPIC, token).await.unwrap(), subscription);
    }
    assert_eq!(counts().await, ("1".to_string(), "0".to_string()));
    shared.publish("delivered").await;
    assert_eq!(shared.take(QUEUE_URL), ["delivered"]);
}

#[tokio::test(start_paused = true)]
async fn subscriptions_nobody_confirms_are_requested_again_and_expire_after_two_days() {
    // The queue's policy does not let the topic send, so the request does not arrive either.
    let shared = accounts(&StringMap::new(), &to_account(OWN, &["sns:Subscribe"]));
    let subscribe = async || shared.partner.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await;
    let subscription = subscribe().await.unwrap();
    assert!(shared.take(QUEUE_URL).is_empty());
    shared.own.sqs.set_queue_attributes(QUEUE_URL, &from_topic(QUEUE)).await.unwrap();
    assert_eq!(subscribe().await.unwrap(), subscription);
    let requests = shared.take(QUEUE_URL);
    assert_eq!(requests.len(), 1);
    let document: Value = serde_json::from_str(&requests[0]).unwrap();

    tokio::time::advance(Duration::from_secs(48 * 3600 - 1)).await;
    assert_eq!(shared.partner.sns.list_subscriptions_by_topic(TOPIC).await.unwrap().len(), 1);
    tokio::time::advance(Duration::from_secs(1)).await;
    let error = shared.own.sns.confirm_subscription(TOPIC, document["Token"].as_str().unwrap()).await.unwrap_err();
    assert_eq!(code_and_message(&error).0, "InvalidParameter");
    assert!(shared.partner.sns.list_subscriptions_by_topic(TOPIC).await.unwrap().is_empty());

    // Subscribing it, the queue's owner needs no token.
    let pending = subscribe().await.unwrap();
    assert_ne!(pending, subscription);
    shared.take(QUEUE_URL);
    assert_eq!(shared.own.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await.unwrap(), pending);
    shared.publish("m").await;
    assert_eq!(shared.take(QUEUE_URL), ["m"]);
}

#[tokio::test]
async fn what_a_queue_does_not_take_goes_to_the_subscriptions_dead_letter_queue() {
    let redrive = |target: &str| json!({"deadLetterTargetArn": target}).to_string();
    let allowed = to_account(OWN, &["sns:Subscribe"]);
    let shared = accounts(&from_topic(QUEUE), &allowed);
    let dlq = shared.broker.create_queue("undelivered", None, &from_topic(DLQ)).unwrap();
    let mut settings = raw();
    settings.insert("RedrivePolicy".into(), redrive(DLQ));
    let subscription = shared.own.sns.subscribe(TOPIC, "sqs", QUEUE, &settings).await.unwrap();
    let sqs = &shared.own.sqs;

    shared.publish("delivered").await;
    assert_eq!((shared.take(QUEUE_URL).len(), shared.take(&dlq).len()), (1, 0));
    // The policy refuses the topic (as on AWS, docs/parity X3); SNS may not use the queue's key.
    for (change, back) in [
        (attributes(&[("Policy", "")]), from_topic(QUEUE)),
        (attributes(&[("KmsMasterKeyId", "alias/aws/sqs")]), attributes(&[("KmsMasterKeyId", "")])),
    ] {
        sqs.set_queue_attributes(QUEUE_URL, &change).await.unwrap();
        shared.publish("refused").await;
        assert_eq!((shared.take(QUEUE_URL).len(), shared.take(&dlq)), (0, vec!["refused".into()]), "{change:?}");
        sqs.set_queue_attributes(QUEUE_URL, &back).await.unwrap();
    }
    // The queue refuses more than 100 attributes, but no message as too long.
    let too_many = (0..101).map(|i| (format!("a{i}"), AttributeValue::string("v"))).collect();
    let request = PublishRequest { message: "m".into(), attributes: too_many, ..PublishRequest::default() };
    shared.partner.sns.publish(TOPIC, request).await.unwrap();
    assert_eq!((shared.take(QUEUE_URL).len(), shared.take(&dlq).len()), (0, 0), "nor does the dead-letter queue");
    // The dead-letter queue needs the topic's permission as well: without it, the message is lost.
    sqs.set_queue_attributes(&dlq, &attributes(&[("Policy", "")])).await.unwrap();
    sqs.delete_queue(QUEUE_URL).await.unwrap();
    shared.publish("lost").await;
    assert!(shared.take(&dlq).is_empty());
    sqs.set_queue_attributes(&dlq, &from_topic(DLQ)).await.unwrap();
    shared.own.sns.set_subscription_attribute(&subscription, "RawMessageDelivery", "false").await.unwrap();
    shared.publish("the queue is gone").await;
    // As the subscription would have delivered it.
    let document: Value = serde_json::from_str(&shared.take(&dlq)[0]).unwrap();
    assert_eq!(document["Message"], "the queue is gone");

    // It belongs to the subscription's account and Region. The first text is AWS's (docs/parity X3).
    for (target, reason) in [
        ("arn:aws:sqs:us-east-1:222222222222:undelivered", "must belong to the same account as the subscription"),
        ("arn:aws:sqs:eu-west-1:111111111111:undelivered", "must be in the same Region as the subscription"),
        ("arn:aws:sns:us-east-1:111111111111:undelivered", "must be the ARN of an SQS queue"),
        ("undelivered", "must be the ARN of an SQS queue"),
    ] {
        let refused = |prefix: &str| {
            let text = format!("Invalid parameter: {prefix}RedrivePolicy: deadLetterTargetArn {reason}");
            ("InvalidParameter".to_string(), text)
        };
        let set = shared.own.sns.set_subscription_attribute(&subscription, "RedrivePolicy", &redrive(target)).await;
        assert_eq!(code_and_message(&set.unwrap_err()), refused(""), "{target}");
        let settings = attributes(&[("RedrivePolicy", &redrive(target))]);
        let subscribed = shared.own.sns.subscribe(TOPIC, "sqs", DLQ, &settings).await;
        assert_eq!(code_and_message(&subscribed.unwrap_err()), refused("Attributes Reason: "), "{target}");
    }
    let missing = shared.own.sns.set_subscription_attribute(&subscription, "RedrivePolicy", "{}").await;
    assert_eq!(code_and_message(&missing.unwrap_err()).0, "InvalidParameter");
}

#[tokio::test(start_paused = true)]
async fn the_owners_of_the_subscription_and_the_topic_unsubscribe_it() {
    let shared = accounts(&from_topic(QUEUE), &to_account(OWN, &["sns:Subscribe"]));
    let stranger = shared.broker.backend_for("333333333333");
    // Subscribed by the queue's owner: only the two owners may, and nothing is sent.
    let subscription = shared.own.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await.unwrap();
    refusal(stranger.sns.unsubscribe(&subscription).await);
    shared.partner.sns.unsubscribe(&subscription).await.unwrap();
    assert!(shared.take(QUEUE_URL).is_empty());

    // Confirmed with a token: anyone may, and the queue hears of it with a token that restores it.
    let subscription = shared.partner.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await.unwrap();
    let token = |documents: Vec<String>| {
        let document: Value = serde_json::from_str(&documents[0]).unwrap();
        (document["Type"].as_str().unwrap().to_string(), document["Token"].as_str().unwrap().to_string())
    };
    let (_, confirmation) = token(shared.take(QUEUE_URL));
    shared.own.sns.confirm_subscription(TOPIC, &confirmation).await.unwrap();
    stranger.sns.unsubscribe(&subscription).await.unwrap();
    shared.publish("not delivered").await;
    let (kind, restore) = token(shared.take(QUEUE_URL));
    assert_eq!(kind, "UnsubscribeConfirmation");
    assert!(shared.own.sns.confirm_subscription(TOPIC, &confirmation).await.is_err());
    assert_eq!(shared.own.sns.confirm_subscription(TOPIC, &restore).await.unwrap(), subscription);
    shared.publish("delivered").await;
    assert_eq!(shared.take(QUEUE_URL), ["delivered"]);
    // Its owner needs no notice.
    shared.partner.sns.unsubscribe(&subscription).await.unwrap();
    assert!(shared.take(QUEUE_URL).is_empty());
}

#[tokio::test]
async fn accounts_use_each_others_topics_as_their_policies_allow() {
    let shared = accounts(&StringMap::new(), &to_account(OWN, &["sns:Publish"]));
    let request = || PublishRequest { message: "m".into(), ..PublishRequest::default() };
    shared.own.sns.publish(TOPIC, request()).await.unwrap();
    // sns:Publish allows batches too.
    assert!(shared.own.sns.publish_batch(TOPIC, vec![request()]).await.unwrap()[0].is_ok());
    let stranger = shared.broker.backend_for("333333333333").sns;
    refusal(stranger.publish(TOPIC, request()).await);
    refusal(stranger.publish_batch(TOPIC, vec![request()]).await);
    refusal(stranger.set_topic_attribute(TOPIC, "DisplayName", "x").await);
    refusal(stranger.delete_topic(TOPIC).await);

    // SNS refuses `sns:*` in a topic's policy.
    let actions =
        ["sns:SetTopicAttributes", "sns:GetTopicAttributes", "sns:ListTagsForResource", "sns:DeleteTopic"].as_slice();
    let everything = to_account(OWN, actions);
    shared.partner.sns.set_topic_attribute(TOPIC, "Policy", &everything["Policy"]).await.unwrap();
    shared.own.sns.get_topic_attributes(TOPIC).await.unwrap();
    shared.own.sns.list_topic_tags(TOPIC).await.unwrap();
    // Topic policies have no permission to tag.
    refusal(shared.own.sns.tag_topic(TOPIC, &attributes(&[("team", "a")])).await);
    shared.own.sns.delete_topic(TOPIC).await.unwrap();

    // Each account has topics and queues of its own under the same names.
    let own = shared.own.sns.create_topic("orders", &StringMap::new(), &StringMap::new()).await.unwrap();
    assert_eq!(own, "arn:aws:sns:us-east-1:111111111111:orders");
    let url = shared.partner.sqs.create_queue("work", &StringMap::new(), &StringMap::new()).await.unwrap();
    assert_eq!(url, "memory://us-east-1/222222222222/work");
    assert_eq!(shared.partner.sqs.get_queue_url("work", None).await.unwrap(), url);
    assert_eq!(shared.own.sqs.get_queue_url("work", None).await.unwrap(), QUEUE_URL);
    assert_eq!(shared.partner.identity.account_id().await.unwrap(), PARTNER);
}

#[tokio::test]
async fn accounts_use_each_others_queues_as_their_policies_allow() {
    let shared = accounts(&StringMap::new(), &StringMap::new());
    let sqs = &shared.partner.sqs;
    let (code, text) = refusal(sqs.send_message(QUEUE_URL, send("m")).await);
    assert_eq!(code, "AccessDenied");
    assert_eq!(
        text,
        format!(
            "User: arn:aws:iam::{PARTNER}:user/any is not authorized to perform: sqs:sendmessage on resource: {QUEUE} because no resource-based policy allows the sqs:sendmessage action"
        )
    );
    refusal(sqs.get_queue_url("work", Some(OWN)).await);
    refusal(sqs.receive_messages(receive(QUEUE_URL, 1, None)).await);

    let everything = json!({"Effect": "Allow", "Principal": {"AWS": PARTNER}, "Action": "sqs:*", "Resource": QUEUE});
    let allow = policy(&everything);
    shared.own.sqs.set_queue_attributes(QUEUE_URL, &allow).await.unwrap();
    assert_eq!(sqs.get_queue_url("work", Some(OWN)).await.unwrap(), QUEUE_URL);
    sqs.send_message(QUEUE_URL, send("m")).await.unwrap();
    assert!(sqs.send_message_batch(QUEUE_URL, vec![send("n")]).await.unwrap()[0].is_ok());
    sqs.get_queue_attributes(QUEUE_URL).await.unwrap();
    let received = sqs.receive_messages(receive(QUEUE_URL, 1, None)).await.unwrap();
    let handle = received[0].receipt_handle.clone();
    let change = VisibilityChange { receipt_handle: handle.clone(), timeout: Duration::from_secs(5) };
    assert!(sqs.change_visibility_batch(QUEUE_URL, vec![change]).await.unwrap()[0].is_ok());
    assert!(sqs.delete_message_batch(QUEUE_URL, vec![handle]).await.unwrap()[0].is_ok());
    sqs.purge_queue(QUEUE_URL).await.unwrap();
    // SQS never lets another account do these, whatever the policy.
    refusal(sqs.set_queue_attributes(QUEUE_URL, &allow).await);
    refusal(sqs.list_queue_tags(QUEUE_URL).await);
    refusal(sqs.tag_queue(QUEUE_URL, &attributes(&[("team", "a")])).await);
    refusal(sqs.delete_queue(QUEUE_URL).await);

    let deny = json!({"Effect": "Deny", "Principal": "*", "Action": "sqs:SendMessage", "Resource": QUEUE});
    shared.own.sqs.set_queue_attributes(QUEUE_URL, &policy(&json!([everything, deny]))).await.unwrap();
    let (_, text) = refusal(sqs.send_message_batch(QUEUE_URL, vec![send("m")]).await);
    assert!(text.ends_with("with an explicit deny in a resource-based policy"), "{text}");

    // A dead-letter queue is of its source queue's account.
    let foreign = r#"{"deadLetterTargetArn":"arn:aws:sqs:us-east-1:111111111111:work","maxReceiveCount":3}"#;
    let created = sqs.create_queue("source", &attributes(&[("RedrivePolicy", foreign)]), &StringMap::new()).await;
    assert!(code_and_message(&created.unwrap_err()).1.contains("Dead letter target does not exist"));
}

#[tokio::test]
async fn malformed_policies_and_owners_are_refused() {
    let broker = MemoryBroker::new("us-east-1", OWN);
    let malformed = attributes(&[("Policy", r#"{"Statement": []}"#)]);
    let error = broker.create_queue("q", None, &malformed).unwrap_err();
    let text = "Invalid value for the parameter Policy.".to_string();
    assert_eq!(code_and_message(&error), ("InvalidAttributeValue".to_string(), text));
    let error = broker.create_topic("t", None, &malformed).unwrap_err();
    assert_eq!(code_and_message(&error).0, "InvalidParameter");
    let topic = broker.create_topic("t", None, &StringMap::new()).unwrap();
    let error = broker.backend().sns.set_topic_attribute(&topic, "Policy", "{").await.unwrap_err();
    assert_eq!(code_and_message(&error).0, "InvalidParameter");
    for owner in ["partner", "22222222222", "arn:aws:iam::222222222222:root"] {
        assert!(matches!(broker.create_queue("q", Some(owner), &StringMap::new()), Err(Error::Validation(_))));
        assert!(matches!(broker.create_topic("t", Some(owner), &StringMap::new()), Err(Error::Validation(_))));
    }
}

#[tokio::test]
async fn malformed_policies_are_refused_with_the_texts_of_aws() {
    // What SQS and SNS answered in the two runs of 2026-12-23 (docs/parity X7).
    let (_, backend) = broker();
    let statement = |id: usize, action: &str, resource: &str| json!({"Sid": id.to_string(), "Effect": "Allow", "Principal": "*", "Action": action, "Resource": resource});
    let of = |count: usize, action: &str| {
        json!({"Statement": (0..count).map(|id| statement(id, action, "*")).collect::<Vec<_>>()}).to_string()
    };
    let no_resource = json!({"Statement": {"Effect": "Allow", "Action": "sqs:SendMessage"}}).to_string();
    let queue = |reason: &str| ("InvalidAttributeValue", format!("Invalid value for the parameter Policy.{reason}"));
    let null = "Policy Error: null";
    let scope = "Policy statement action out of service scope!";
    let too_many = "21 statements were found in the submitted policy, max allowed is 20".to_string();
    for (n, (policy, of_queue, of_topic)) in [
        ("{".to_string(), Some(queue("")), Some(null)),
        (r#"{"Statement": []}"#.to_string(), Some(queue("")), Some(null)),
        (no_resource, Some(queue(" Reason: Missing required field Resource.")), Some(null)),
        (of(21, "sqs:SendMessage"), Some(("InvalidParameterValue", too_many)), Some(scope)),
        (of(20, "sqs:SendMessage"), None, Some(scope)),
        (of(20, "sns:Publish"), None, None),
    ]
    .into_iter()
    .enumerate()
    {
        let settings = attributes(&[("Policy", &policy)]);
        let created = backend.sqs.create_queue(&format!("q{n}"), &settings, &StringMap::new()).await;
        let answer = created.err().map(|error| code_and_message(&error));
        assert_eq!(answer, of_queue.map(|(code, text)| (code.to_string(), text)), "{policy}");
        let created = backend.sns.create_topic(&format!("t{n}"), &settings, &StringMap::new()).await;
        let answer = created.err().map(|error| code_and_message(&error));
        // Only what SNS says of an attribute it could read names the attributes.
        let prefix = if of_topic == Some(scope) { "Attributes Reason: " } else { "" };
        let expected = of_topic.map(|text| format!("Invalid parameter: {prefix}{text}"));
        assert_eq!(answer, expected.map(|text| ("InvalidParameter".to_string(), text)), "{policy}");
    }
}

#[tokio::test]
async fn policies_with_one_part_missing_or_unusual_are_answered_as_by_aws() {
    // The run of 2026-12-23, 18:41 UTC (docs/parity X7): each change to a statement that is right.
    let (_, backend) = broker();
    let queue =
        |reason: &str| Some(("InvalidAttributeValue", format!("Invalid value for the parameter Policy.{reason}")));
    let topic = |reason: &str| Some(("InvalidParameter", format!("Invalid parameter: {reason}")));
    let because = |reason: &str| topic(&format!("Attributes Reason: {reason}"));
    let scope = || because("Policy statement action out of service scope!");
    let null = || topic("Policy Error: null");
    let sent = "sqs:SendMessage";
    let cases = [
        (sent, json!({}), None),
        (sent, json!({"Principal": null}), None),
        (sent, json!({"Action": null}), None),
        (sent, json!({"Resource": null}), queue(" Reason: Missing required field Resource.")),
        (sent, json!({"Effect": null}), queue("")),
        ("sns:Publish", json!({}), None),
        ("sns:Publish", json!({"Principal": null}), null()),
        ("sns:Publish", json!({"Principal": null, "Resource": null}), null()),
        ("sns:Publish", json!({"Resource": null}), because("Policy statement must apply to a single resource!")),
        ("sns:Publish", json!({"Action": null}), because("Policy statement must specify an action")),
        ("sns:Publish", json!({"Effect": null}), null()),
        ("sns:Subscribe", json!({}), None),
        ("sns:Unsubscribe", json!({}), scope()),
        ("sns:NoSuchAction", json!({}), scope()),
        ("sns:*", json!({}), scope()),
        ("*", json!({}), scope()),
    ];
    for (n, (action, change, expected)) in cases.into_iter().enumerate() {
        let mut statement = json!({"Effect": "Allow", "Principal": {"AWS": OWN}, "Action": action, "Resource": "*"});
        let parts = statement.as_object_mut().unwrap();
        parts.extend(change.as_object().unwrap().clone());
        parts.retain(|_, value| !value.is_null());
        let settings = policy(&statement);
        let created = if action == sent {
            backend.sqs.create_queue(&format!("q{n}"), &settings, &StringMap::new()).await
        } else {
            backend.sns.create_topic(&format!("t{n}"), &settings, &StringMap::new()).await
        };
        let answer = created.err().map(|error| code_and_message(&error));
        assert_eq!(answer, expected.map(|(code, text)| (code.to_string(), text)), "{action} {change}");
    }
    let one = json!({"Sid": "one", "Effect": "Allow", "Principal": "*", "Action": "sns:Publish", "Resource": "*"});
    let same_id = policy(&json!([one, one]));
    let error = backend.sns.create_topic("same", &same_id, &StringMap::new()).await.unwrap_err();
    let expected = because("Every policy statement must have a unique ID");
    assert_eq!(Some(code_and_message(&error)), expected.map(|(code, text)| (code.to_string(), text)));

    // 8,192 bytes, spaces included.
    let text = policy(&json!({"Effect": "Allow", "Principal": "*", "Action": sent, "Resource": "*"}))["Policy"].clone();
    let sized = |bytes: usize| attributes(&[("Policy", &format!("{text:<bytes$}"))]);
    backend.sqs.create_queue("fits", &sized(8192), &StringMap::new()).await.unwrap();
    let error = backend.sqs.create_queue("over", &sized(8193), &StringMap::new()).await.unwrap_err();
    let expected = ("InvalidParameterValue".to_string(), "Submitted policy is over max allowed size.".to_string());
    assert_eq!(code_and_message(&error), expected);
}

#[tokio::test(start_paused = true)]
async fn a_subscription_someone_else_removed_blocks_its_owner_for_72_hours() {
    // https://repost.aws/knowledge-center/sns-cross-account-subscription
    let shared = accounts(&from_topic(QUEUE), &to_account(OWN, &["sns:Subscribe"]));
    let subscription = shared.own.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await.unwrap();
    shared.partner.sns.unsubscribe(&subscription).await.unwrap();
    shared.publish("not delivered").await;
    assert!(shared.take(QUEUE_URL).is_empty());
    let listed = shared.partner.sns.list_subscriptions_by_topic(TOPIC).await.unwrap();
    let listed: Vec<_> = listed.iter().map(|s| (s.subscription_arn.as_str(), s.owner.as_str())).collect();
    assert_eq!(listed, [("Deleted", OWN)]);
    assert_eq!(shared.partner.sns.get_topic_attributes(TOPIC).await.unwrap()["SubscriptionsDeleted"], "1");

    let subscribe = async || shared.own.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await;
    assert_eq!(code_and_message(&subscribe().await.unwrap_err()).0, "InvalidParameter");
    tokio::time::advance(Duration::from_secs(72 * 3600 - 1)).await;
    subscribe().await.unwrap_err();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_ne!(subscribe().await.unwrap(), subscription);
    shared.publish("delivered").await;
    assert_eq!(shared.take(QUEUE_URL), ["delivered"]);
    // Removed by its owner, it is gone, and can be made again at once.
    let subscription = subscribe().await.unwrap();
    shared.own.sns.unsubscribe(&subscription).await.unwrap();
    assert!(shared.partner.sns.list_subscriptions_by_topic(TOPIC).await.unwrap().is_empty());
    subscribe().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_restored_subscription_does_not_deliver_twice() {
    let shared = accounts(&from_topic(QUEUE), &to_account(OWN, &["sns:Subscribe"]));
    let token = |documents: Vec<String>| {
        serde_json::from_str::<Value>(&documents[0]).unwrap()["Token"].as_str().unwrap().to_string()
    };
    let removed = shared.partner.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await.unwrap();
    let confirmation = token(shared.take(QUEUE_URL));
    shared.own.sns.confirm_subscription(TOPIC, &confirmation).await.unwrap();
    // The queue's owner removes the partner's subscription and makes one of their own.
    shared.own.sns.unsubscribe(&removed).await.unwrap();
    let restore = token(shared.take(QUEUE_URL));
    let newer = shared.own.sns.subscribe(TOPIC, "sqs", QUEUE, &raw()).await.unwrap();
    assert_eq!(shared.own.sns.confirm_subscription(TOPIC, &restore).await.unwrap(), newer);
    shared.publish("once").await;
    assert_eq!(shared.take(QUEUE_URL), ["once"]);
}

#[tokio::test]
async fn a_dead_letter_queue_is_of_the_kind_of_the_topic() {
    let (_, backend) = broker();
    let fifo = attributes(&[("FifoTopic", "true")]);
    for (topic, attributes_of_topic, wrong, right) in
        [("events", StringMap::new(), "dead.fifo", "dead"), ("events.fifo", fifo, "dead", "dead.fifo")]
    {
        let topic = backend.sns.create_topic(topic, &attributes_of_topic, &StringMap::new()).await.unwrap();
        let settings = |dlq: &str| {
            let target = format!("arn:aws:sqs:us-east-1:000000000000:{dlq}");
            attributes(&[("RedrivePolicy", &json!({"deadLetterTargetArn": target}).to_string())])
        };
        let queue = "arn:aws:sqs:us-east-1:000000000000:work";
        let error = backend.sns.subscribe(&topic, "sqs", queue, &settings(wrong)).await.unwrap_err();
        assert_eq!(code_and_message(&error).0, "InvalidParameter", "{topic}");
        let subscription = backend.sns.subscribe(&topic, "sqs", queue, &settings(right)).await.unwrap();
        let change = &settings(wrong)["RedrivePolicy"];
        backend.sns.set_subscription_attribute(&subscription, "RedrivePolicy", change).await.unwrap_err();
    }
}
