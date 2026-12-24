//! What SNS does for the subscriptions of the memory broker's topics: deliveries to queues whose
//! policies allow them, dead-letter queues for those that fail, and the confirmation of
//! subscriptions made by someone else than the queue's owner.

use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::access::{Caller, Decision, Request};
use super::filter_policy::FilterPolicy;
use super::{Enqueue, Inner, State, enqueue, format_timestamp, sns_signing};
use crate::backend::StringMap;
use crate::types::MessageAttributes;
use crate::types::arn::{dns_suffix, partition_for_region};

/// How long SNS keeps a subscription that is not confirmed, and accepts a confirmation token.
const CONFIRMATION_LIFETIME: Duration = Duration::from_secs(2 * 24 * 60 * 60);

/// How long a subscription that someone else than its owner removed stays deleted, before its owner
/// can subscribe the queue again ([AWS re:Post](https://repost.aws/knowledge-center/sns-cross-account-subscription)).
const DELETED_LIFETIME: Duration = Duration::from_secs(72 * 60 * 60);

#[derive(Debug, Clone)]
pub(super) struct Subscription {
    pub(super) arn: String,
    pub(super) topic_arn: String,
    pub(super) protocol: String,
    pub(super) endpoint: String,
    pub(super) attributes: StringMap,
    /// The `FilterPolicy` attribute, validated for its `FilterPolicyScope`.
    pub(super) filter: Option<Arc<FilterPolicy>>,
    /// The account that subscribed the queue.
    pub(super) owner: String,
    /// Nothing is delivered before the queue's owner has subscribed it, or confirmed it with the
    /// token.
    pub(super) confirmed: bool,
    /// Whether only the owners of the subscription and of the topic may unsubscribe
    /// (`AuthenticateOnUnsubscribe`): so when the queue's owner subscribed it.
    pub(super) authenticate_on_unsubscribe: bool,
    pub(super) confirmation: Option<Confirmation>,
}

/// The confirmation SNS asked a queue's owner for.
#[derive(Debug, Clone)]
pub(super) struct Confirmation {
    pub(super) token: String,
    since: Instant,
}

impl Confirmation {
    pub(super) fn request() -> Self {
        // SNS's tokens are long and opaque.
        let token = (0..4).map(|_| uuid::Uuid::new_v4().simple().to_string()).collect();
        Self { token, since: Instant::now() }
    }

    fn valid(&self, now: Instant) -> bool {
        now.duration_since(self.since) < CONFIRMATION_LIFETIME
    }
}

impl Subscription {
    pub(super) fn raw(&self) -> bool {
        self.attributes.get("RawMessageDelivery").map(String::as_str) == Some("true")
    }

    /// The dead-letter queue of the subscription's `RedrivePolicy`, if it has one.
    fn dead_letter_queue(&self) -> Option<String> {
        dead_letter_target(self.attributes.get("RedrivePolicy")?)
    }
}

/// The `deadLetterTargetArn` of a subscription's `RedrivePolicy`.
pub(super) fn dead_letter_target(policy: &str) -> Option<String> {
    let policy: serde_json::Value = serde_json::from_str(policy).ok()?;
    policy.get("deadLetterTargetArn")?.as_str().map(str::to_string)
}

/// The account of an ARN.
pub(super) fn account_of(arn: &str) -> Option<&str> {
    arn.strip_prefix("arn:")?.split(':').nth(3)
}

/// Delivers a message of a topic to a queue as SNS does; whether the queue took it. Nothing
/// arrives in a queue that is gone, whose policy does not let the topic send, that is encrypted
/// with the AWS managed key (docs/parity S8), or that refuses the message (as one with too many attributes, say, but not as too long).
pub(super) fn deliver(
    state: &mut State,
    topic_arn: &str,
    queue_arn: &str,
    message: impl FnOnce(bool) -> Enqueue,
) -> bool {
    let Some(queue_url) = state.queue_url_by_arn(queue_arn) else { return false };
    let Some(queue) = state.queues.get(&queue_url) else { return false };
    if queue.attributes.get("KmsMasterKeyId").is_some_and(|key| crate::provision::is_aws_managed_sqs_key(key)) {
        return false;
    }
    let request = Request {
        caller: Caller::Sns { source_arn: topic_arn, source_account: account_of(topic_arn).unwrap_or_default() },
        action: "sqs:SendMessage",
        resource: queue_arn,
        keys: &[],
    };
    if queue.policy.as_ref().is_none_or(|policy| policy.decide(&request) != Decision::Allowed) {
        return false;
    }
    let message = message(queue.fifo);
    enqueue(state, &queue_url, "SnsDelivery", message).is_ok()
}

/// Delivers a message of a topic to a subscription's queue, or, when that fails, to its dead-letter
/// queue. A message neither takes is lost: SNS does not retry what a queue or its policy refuses
/// ("client-side errors"), and does not tell the publisher.
pub(super) fn deliver_or_dead_letter(
    state: &mut State,
    subscription: &Subscription,
    mut message: impl FnMut(bool) -> Enqueue,
) {
    if deliver(state, &subscription.topic_arn, &subscription.endpoint, &mut message) {
        return;
    }
    if let Some(dead_letter_queue) = subscription.dead_letter_queue() {
        deliver(state, &subscription.topic_arn, &dead_letter_queue, message);
    }
}

/// The document SNS sends to a queue about a subscription, never as a raw delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Notice {
    /// Someone else than the queue's owner subscribed it.
    SubscriptionConfirmation,
    /// Someone else than the subscription's owner removed it: its token restores it.
    UnsubscribeConfirmation,
}

/// Sends a notice with a subscription's confirmation token to its queue, if the queue's policy
/// lets the topic send.
pub(super) fn send_notice(state: &mut State, inner: &Inner, subscription: &Subscription, notice: Notice) {
    let Some(confirmation) = subscription.confirmation.as_ref().filter(|_| subscription.protocol == "sqs") else {
        return;
    };
    let (kind, message) = match notice {
        Notice::SubscriptionConfirmation => (
            "SubscriptionConfirmation",
            format!(
                "You have chosen to subscribe to the topic {}.\nTo confirm the subscription, visit the SubscribeURL included in this message.",
                subscription.topic_arn
            ),
        ),
        Notice::UnsubscribeConfirmation => (
            "UnsubscribeConfirmation",
            format!(
                "You have chosen to deactivate subscription {}.\nTo cancel this operation and restore the subscription, visit the SubscribeURL included in this message.",
                subscription.arn
            ),
        ),
    };
    let region = &inner.region;
    let message_id = uuid::Uuid::new_v4().to_string();
    let mut document = serde_json::json!({
        "Type": kind,
        "MessageId": message_id,
        "Token": confirmation.token,
        "TopicArn": subscription.topic_arn,
        "Message": message,
        "SubscribeURL": format!(
            "https://sns.{region}.{}/?Action=ConfirmSubscription&TopicArn={}&Token={}",
            dns_suffix(partition_for_region(region)),
            subscription.topic_arn,
            confirmation.token
        ),
        "Timestamp": format_timestamp(time::OffsetDateTime::now_utc()),
    });
    sns_signing::sign(&mut document, &inner.signing);
    deliver(state, &subscription.topic_arn, &subscription.endpoint, |fifo| Enqueue {
        group_id: fifo.then(|| "sns".into()),
        deduplication_id: fifo.then_some(message_id),
        ..Enqueue::new(document.to_string(), MessageAttributes::new())
    });
}

impl State {
    /// Forgets the subscriptions nobody confirmed in time, and those removed long ago.
    pub(super) fn expire_confirmations(&mut self, now: Instant) {
        let valid = |subscription: &Subscription| {
            subscription.confirmation.as_ref().is_some_and(|confirmation| confirmation.valid(now))
        };
        self.subscriptions.retain(|_, subscription| subscription.confirmed || valid(subscription));
        self.unsubscribed.retain(|(removed, _)| now.duration_since(*removed) < DELETED_LIFETIME);
    }

    /// Confirms the subscription of `topic_arn` that `token` was sent for (or restores it, when it
    /// was removed since); its ARN. `None` for a token SNS did not send, or sent too long ago.
    pub(super) fn confirm(&mut self, topic_arn: &str, token: &str, now: Instant) -> Option<String> {
        let sent = |subscription: &Subscription| {
            subscription.topic_arn == topic_arn
                && subscription
                    .confirmation
                    .as_ref()
                    .is_some_and(|confirmation| confirmation.token == token && confirmation.valid(now))
        };
        if let Some(index) = self.unsubscribed.iter().position(|(_, subscription)| sent(subscription)) {
            let (_, subscription) = self.unsubscribed.remove(index);
            // Another account may have subscribed the queue since: a queue is subscribed once.
            if let Some(newer) = self.subscriptions.values().find(|newer| {
                newer.topic_arn == topic_arn
                    && newer.protocol == subscription.protocol
                    && newer.endpoint == subscription.endpoint
            }) {
                return Some(newer.arn.clone());
            }
            let arn = subscription.arn.clone();
            self.subscriptions.insert(arn.clone(), Arc::new(subscription));
            return Some(arn);
        }
        let subscription = self.subscriptions.values_mut().find(|subscription| sent(subscription))?;
        Arc::make_mut(subscription).confirmed = true;
        Some(subscription.arn.clone())
    }
}
