//! SNS-to-SQS subscription provisioning (including the queue access policy).

use super::drift::{Drift, compare};
use super::policy_doc;
use super::recent_writes::Topics;
use super::{ProvisionStatus, Report, SubscriptionSpec, explain_denied, is_denied, with_note};
use crate::backend::StringMap;
use crate::client::Client;
use crate::error::{AwsErrorKind, Error, ResourceKind, Result};
use crate::events::{Event, EventKind};
use crate::types::arn::Arn;

/// The attribute of a subscription that waits for the confirmation of its queue's owner.
const PENDING_CONFIRMATION: &str = "PendingConfirmation";

/// What SNS lists in place of the ARN of a subscription that was removed.
const DELETED: &str = "Deleted";

/// A resolved subscription.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscriptionInfo {
    /// Subscription ARN (empty when assumed: it cannot be derived from the topic and queue; also
    /// when it waits for its confirmation and was only looked up: SNS does not list its ARN).
    pub arn: String,
    /// Topic ARN.
    pub topic_arn: String,
    /// Queue ARN.
    pub queue_arn: String,
    /// Subscription attributes.
    pub attributes: StringMap,
}

impl Client {
    /// Provisions a subscription according to its spec and policy.
    pub async fn ensure_subscription(&self, spec: &SubscriptionSpec) -> Result<Report<SubscriptionInfo>> {
        self.with_provisioning_retries(|| self.ensure_subscription_once(spec)).await
    }

    async fn ensure_subscription_once(&self, spec: &SubscriptionSpec) -> Result<Report<SubscriptionInfo>> {
        let name = format!("{} -> {}", spec.topic_arn, spec.queue_arn);
        if spec.queue_arn.ends_with(".fifo") && !spec.topic_arn.ends_with(".fifo") {
            return Err(Error::validation(format!(
                "{name}: a FIFO queue cannot be subscribed to a standard topic (SNS delivers to FIFO queues from FIFO topics only)"
            )));
        }
        let mut report: Report<SubscriptionInfo> = Report::new(ResourceKind::Subscription, name.clone());
        if !spec.policy.lookup {
            // No API calls (not even for the queue policy): the subscription ARN stays unknown.
            report.status = ProvisionStatus::Assumed;
            report.resource = Some(SubscriptionInfo {
                arn: String::new(),
                topic_arn: spec.topic_arn.clone(),
                queue_arn: spec.queue_arn.clone(),
                attributes: spec.attributes.clone(),
            });
            return Ok(report);
        }
        let (existing, listed) = match self.backend().sns.list_subscriptions_by_topic(&spec.topic_arn).await {
            Ok(subscriptions) => {
                let mut ours =
                    subscriptions.into_iter().filter(|s| s.protocol == "sqs" && s.endpoint == spec.queue_arn);
                // One that was removed may be listed next to the one that replaced it.
                let first = ours.next();
                let removed = first.as_ref().is_some_and(|s| s.subscription_arn == DELETED);
                (if removed { ours.find(|s| s.subscription_arn != DELETED).or(first) } else { first }, true)
            }
            // The policy AWS documents for a topic of another account allows subscribing alone:
            // Subscribe answers with the subscription when there is one.
            Err(err) if is_denied(&err) && spec.policy.create => (None, false),
            Err(err) => {
                return Ok(report.failed(explain_denied(err, || {
                    format!(
                        "cannot look up the subscriptions of {}: allow sns:ListSubscriptionsByTopic (the owner of \
                         another account's topic does so in the topic's policy), or declare the subscription with \
                         Provisioning.assume()",
                        spec.topic_arn
                    )
                })));
            }
        };
        // Subscribed by someone else than the queue's owner, who has not confirmed it (SNS lists
        // this in place of the ARN). One that was removed is no subscription.
        let pending = existing.as_ref().is_some_and(|s| s.subscription_arn == PENDING_CONFIRMATION);
        let deleted = existing.as_ref().is_some_and(|s| s.subscription_arn == DELETED);
        let existing = existing.filter(|s| pending || s.subscription_arn.starts_with("arn:"));

        // The subscribed queue's attributes, once its policy allows the topic.
        let mut subscriber = None;
        let (subscription_arn, mut attributes) = match existing {
            Some(subscription) if !pending => {
                report.status = ProvisionStatus::Found;
                self.emit_resource(EventKind::ResourceFound, ResourceKind::Subscription, &name, |e| {
                    e.field("arn", &subscription.subscription_arn)
                });
                let attributes = if spec.policy.verify || spec.policy.update {
                    match self.backend().sns.get_subscription_attributes(&subscription.subscription_arn).await {
                        Ok(attributes) => attributes,
                        Err(err) => {
                            return Ok(report.failed(explain_denied(err, || {
                                format!(
                                    "cannot read the attributes of the subscription {}, which account {} made: only \
                                     that account can, so declare it with Provisioning.assume() here",
                                    subscription.subscription_arn, subscription.owner
                                )
                            })));
                        }
                    }
                } else {
                    spec.attributes.clone()
                };
                (subscription.subscription_arn, attributes)
            }
            _ if spec.policy.create => {
                // Grant access before subscribing so no early message is rejected.
                if spec.manage_queue_policy {
                    match self
                        .ensure_topic_permission(&spec.queue_url, &spec.queue_arn, &spec.topic_arn, &mut report)
                        .await
                    {
                        Ok(queue_attributes) => subscriber = Some(queue_attributes),
                        Err(err) => return Ok(report.failed(err)),
                    }
                }
                match self.backend().sns.subscribe(&spec.topic_arn, "sqs", &spec.queue_arn, &spec.attributes).await {
                    Ok(subscription_arn) => {
                        let kind = if listed && !pending {
                            report.status = ProvisionStatus::Created;
                            report.actions.push("created subscription".into());
                            EventKind::ResourceCreated
                        } else {
                            // Whether it existed is not known when it could not be listed.
                            report.status = ProvisionStatus::Found;
                            EventKind::ResourceFound
                        };
                        if pending {
                            report.actions.push("requested the confirmation of the subscription again".into());
                        }
                        self.emit_resource(kind, ResourceKind::Subscription, &name, |e| {
                            e.field("arn", &subscription_arn)
                        });
                        let attributes = self
                            .backend()
                            .sns
                            .get_subscription_attributes(&subscription_arn)
                            .await
                            .unwrap_or_else(|_| spec.attributes.clone());
                        (subscription_arn, attributes)
                    }
                    Err(err) if deleted && err.aws().is_some_and(|aws| aws.kind == AwsErrorKind::InvalidRequest) => {
                        return Ok(report.failed(with_note(
                            err,
                            &format!(
                                "the subscription of {} to {} was removed by another account, and SNS does not let its \
                                 owner subscribe the queue again for 72 hours: confirm it with the token of the \
                                 UnsubscribeConfirmation message, if the queue got one, or wait",
                                spec.queue_arn, spec.topic_arn
                            ),
                        )));
                    }
                    Err(err) => {
                        return Ok(report.failed(explain_denied(err, || {
                            format!(
                                "cannot subscribe {} to {}: allow sns:Subscribe (the owner of another account's topic \
                                 does so in the topic's policy)",
                                spec.queue_arn, spec.topic_arn
                            )
                        })));
                    }
                }
            }
            Some(_) => {
                report.status = ProvisionStatus::Found;
                (String::new(), StringMap::from([(PENDING_CONFIRMATION.to_string(), "true".to_string())]))
            }
            None => {
                report.status = ProvisionStatus::Missing;
                return Ok(report);
            }
        };

        // Nothing is delivered until the queue's owner confirms the subscription.
        if (spec.policy.verify || spec.policy.update)
            && attributes.get(PENDING_CONFIRMATION).map(String::as_str) == Some("true")
        {
            report.drift.push(Drift {
                attribute: PENDING_CONFIRMATION.into(),
                expected: "false".into(),
                actual: Some("true".into()),
                mutable: false,
            });
        }
        if report.status != ProvisionStatus::Created
            && !subscription_arn.is_empty()
            && (spec.policy.verify || spec.policy.update)
        {
            let mut drift = compare(&spec.attributes, &attributes);
            // SNS validates the filter policy against the current scope: a nested policy needs the
            // message body scope first, and the scope goes back to attributes after the policy.
            let body_scope = spec.attributes.get("FilterPolicyScope").map(String::as_str) == Some("MessageBody");
            drift.sort_by_key(|item| match item.attribute.as_str() {
                "FilterPolicyScope" if body_scope => 0,
                "FilterPolicyScope" => 2,
                _ => 1,
            });
            for item in drift {
                if spec.policy.update {
                    if let Err(err) = self
                        .backend()
                        .sns
                        .set_subscription_attribute(&subscription_arn, &item.attribute, &item.expected)
                        .await
                    {
                        return Ok(report.failed(err));
                    }
                    report.actions.push(format!("updated attribute {}", item.attribute));
                    attributes.insert(item.attribute.clone(), item.expected.clone());
                    report.status = ProvisionStatus::Updated;
                } else {
                    report.drift.push(item);
                }
            }
            if report.status == ProvisionStatus::Updated {
                self.emit_resource(EventKind::ResourceUpdated, ResourceKind::Subscription, &name, |e| {
                    e.field("arn", &subscription_arn)
                });
            }
        }

        if spec.manage_queue_policy {
            let may_write = spec.policy.create || spec.policy.update;
            // The subscribed queue's policy allows the topic already when it was granted before
            // subscribing: reading it again so soon could answer with the policy from before.
            let granted = subscriber.is_some();
            let targets = std::iter::once((spec.queue_url.clone(), spec.queue_arn.clone()))
                .filter(|_| !granted)
                .map(|target| (0, target))
                .chain(spec.dead_letter_queue_url.clone().zip(spec.dead_letter_queue_arn.clone()).map(|t| (1, t)));
            for (index, (queue_url, queue_arn)) in targets {
                if may_write {
                    match self.ensure_topic_permission(&queue_url, &queue_arn, &spec.topic_arn, &mut report).await {
                        Ok(queue_attributes) if index == 0 => subscriber = Some(queue_attributes),
                        Ok(_) => {}
                        Err(err) => return Ok(report.failed(err)),
                    }
                } else {
                    match self.queue_attributes(&queue_url).await {
                        Ok(queue_attributes) => {
                            let allowed = queue_attributes
                                .get("Policy")
                                .and_then(|policy| serde_json::from_str::<serde_json::Value>(policy).ok())
                                .is_some_and(|policy| policy_doc::allows_topic(&policy, &queue_arn, &spec.topic_arn));
                            if !allowed {
                                report.drift.push(Drift {
                                    attribute: format!("QueuePolicy({queue_arn})"),
                                    expected: format!("allow sqs:SendMessage from {}", spec.topic_arn),
                                    actual: queue_attributes.get("Policy").cloned(),
                                    mutable: true,
                                });
                            }
                            if index == 0 {
                                subscriber = Some(queue_attributes);
                            }
                        }
                        Err(err) => report.error = Some(err),
                    }
                }
            }
        }

        let subscriber = match subscriber {
            Some(attributes) => Some(attributes),
            None => self.queue_attributes(&spec.queue_url).await.ok(),
        };
        if let Some(key) = subscriber.as_ref().and_then(|attributes| attributes.get("KmsMasterKeyId"))
            && super::is_aws_managed_sqs_key(key)
        {
            self.inner.events.emit(EventKind::ConfigWarning, || {
                Event::new(
                    EventKind::ConfigWarning,
                    format!(
                        "SNS cannot deliver to {}: the queue is encrypted with the AWS managed key {key}, whose key policy does not allow SNS, and the messages are lost; encrypt the queue with a customer managed key that allows sns.amazonaws.com, or with SQS managed keys",
                        spec.queue_arn
                    ),
                )
                .field("queue", &spec.queue_arn)
                .field("topic", &spec.topic_arn)
                .field("kms_key", key.as_str())
            });
        }
        report.resource = Some(SubscriptionInfo {
            arn: subscription_arn,
            topic_arn: spec.topic_arn.clone(),
            queue_arn: spec.queue_arn.clone(),
            attributes,
        });
        Ok(report)
    }

    async fn ensure_topic_permission(
        &self,
        queue_url: &str,
        queue_arn: &str,
        topic_arn: &str,
        report: &mut Report<SubscriptionInfo>,
    ) -> Result<StringMap> {
        self.allow_topic(queue_url, queue_arn, topic_arn, report).await.map_err(|err| {
            explain_denied(err, || {
                format!(
                    "cannot let {topic_arn} send to {queue_arn}: allow sqs:GetQueueAttributes and \
                     sqs:SetQueueAttributes, or have the queue's owner (only its account can change its policy) \
                     allow the topic, and declare the subscription with manage_queue_policy=False"
                )
            })
        })
    }

    async fn allow_topic(
        &self,
        queue_url: &str,
        queue_arn: &str,
        topic_arn: &str,
        report: &mut Report<SubscriptionInfo>,
    ) -> Result<StringMap> {
        let _turn = self.inner.queue_policies.turn(queue_arn).await;
        let mut attributes = self.queue_attributes(queue_url).await?;
        // Whether to write is decided from the policy as read: when it lacks the topic, the read
        // is stale or another process dropped it, and writing it again is right either way. A
        // topic this client removed recently counts as missing even when the read shows it
        // (a read from before the removal). What is written is the read with this client's recent
        // writes merged in, and fanferro's topics in one statement.
        let mut decisive = attributes.clone();
        self.inner.queue_policies.without_removed(queue_arn, &mut decisive);
        if policy_doc::with_topic_permission(decisive.get("Policy").map(String::as_str), queue_arn, topic_arn)?
            .is_some()
        {
            let read = attributes.get("Policy").map(String::as_str);
            let mut merged = attributes.clone();
            self.inner.queue_policies.merge_into(queue_arn, &mut merged, Topics::Listed);
            let current = merged.get("Policy").map(String::as_str);
            let mut policy = match policy_doc::with_topic_permission(current, queue_arn, topic_arn)? {
                Some(policy) => policy,
                // This client added the topic recently: write the merged policy again.
                None => current.unwrap_or_default().to_string(),
            };
            let listed = std::mem::take(&mut policy);
            policy = policy_doc::for_writing(&listed, queue_arn);
            policy_doc::check_quota(&policy, read, queue_arn, Some(topic_arn))?;
            let last = self.inner.queue_policies.listed(queue_arn);
            let merge_action = policy_doc::merge_action(read, last.as_deref(), queue_arn);
            let left_out = policy_doc::left_out(&listed, &policy, queue_arn);
            let earlier = self.inner.queue_policies.left_out(queue_arn);
            let room_action = policy_doc::room_action(read, &earlier, &left_out, queue_arn);
            let update = StringMap::from([("Policy".to_string(), policy.clone())]);
            // Recorded first: a write that applies but whose answer is lost still counts (at
            // worst an extra permission when it did not apply).
            let before = self.inner.queue_policies.granting(queue_arn, topic_arn, &policy);
            if let Err(err) = self.backend().sqs.set_queue_attributes(queue_url, &update).await {
                if was_refused(&err) {
                    self.inner.queue_policies.refused(queue_arn, before);
                }
                let refused = err.aws().is_some_and(|aws| aws.kind == AwsErrorKind::InvalidRequest);
                return Err(match policy_doc::over_quota(&policy).filter(|_| refused) {
                    Some(size) => with_note(err, &policy_doc::quota_note(&policy, &size, queue_arn)),
                    None => err,
                });
            }
            self.inner.queue_policies.granted(queue_arn, topic_arn);
            self.inner.queue_policies.leaving_out(queue_arn, left_out);
            attributes.insert("Policy".into(), policy);
            report.actions.push(format!("allowed {topic_arn} to send to {queue_arn}"));
            report.actions.extend(merge_action.into_iter().chain(room_action));
            self.emit_resource(EventKind::ResourcePolicyUpdated, ResourceKind::Queue, queue_arn, |e| {
                e.field("topic_arn", topic_arn)
            });
        }
        Ok(attributes)
    }

    /// Deletes a subscription. With `revoke`, also takes its topic out of the statements
    /// fanferro wrote into the policies of its queue and of its dead-letter queue, of each queue that no
    /// other subscription of the topic still delivers to (as its endpoint or its dead-letter
    /// queue). The topic and queues are those SNS reports for the subscription, or those of
    /// `revoke` when SNS no longer knows it (a retry after the policies could not be changed).
    /// Returns the ARNs of the queues that no longer allow the topic.
    ///
    /// Callers that also add statements (subscribing) must not rewrite the same queue policies
    /// meanwhile: each change reads and writes the whole policy.
    pub async fn delete_subscription(
        &self,
        subscription_arn: &str,
        revoke: Option<&SubscriptionTargets>,
    ) -> Result<Vec<String>> {
        let Some(known) = revoke else {
            self.unsubscribe(subscription_arn).await?;
            return Ok(Vec::new());
        };
        let targets = match self.backend().sns.get_subscription_attributes(subscription_arn).await {
            Ok(attributes) => match (attributes.get("TopicArn"), attributes.get("Protocol").map(String::as_str)) {
                (Some(topic_arn), Some("sqs")) => SubscriptionTargets {
                    topic_arn: topic_arn.clone(),
                    queue_arns: attributes
                        .get("Endpoint")
                        .cloned()
                        .into_iter()
                        .chain(redrive_target(&attributes))
                        .collect(),
                },
                _ => SubscriptionTargets::default(),
            },
            // Already gone (deleted before, by whoever): the caller says what it had.
            Err(err) if err.is_not_found() => known.clone(),
            Err(err) => return Err(err),
        };
        self.unsubscribe(subscription_arn).await?;
        let mut queues = targets.queue_arns.clone();
        queues.dedup();
        let mut revoked = Vec::new();
        for queue_arn in queues.iter().filter(|queue| !targets.topic_arn.is_empty() && !queue.is_empty()) {
            match self.revoke_unused_permission(queue_arn, None, &targets.topic_arn, Some(subscription_arn)).await {
                Ok(true) => revoked.push(queue_arn.clone()),
                Ok(false) => {}
                Err(err) => {
                    let note = format!(
                        "unsubscribed {subscription_arn}, but the permission that lets {} send to {queue_arn} was not \
                         removed: delete the subscription again, or call prune_topic_permissions() on the queue",
                        targets.topic_arn
                    );
                    return Err(with_note(err, &note));
                }
            }
        }
        Ok(revoked)
    }

    /// Takes the topics that no longer deliver to a queue out of the statements fanferro wrote into
    /// its policy: topics without a subscription whose endpoint or dead-letter queue is the queue (or
    /// that no longer exist). A topic whose subscriptions cannot be listed (another account's,
    /// without `sns:ListSubscriptionsByTopic`) keeps its permission, with a `config.warning`.
    /// Returns the ARNs of the topics that were removed.
    pub async fn prune_topic_permissions(&self, queue_url: &str, queue_arn: &str) -> Result<Vec<String>> {
        // A stale read lacks the topics allowed just before; SNS says which of them still deliver.
        let mut attributes = self.queue_attributes(queue_url).await?;
        self.inner.queue_policies.merge_into(queue_arn, &mut attributes, Topics::Own);
        let topics =
            attributes.get("Policy").map(|policy| policy_doc::managed_topics(policy, queue_arn)).unwrap_or_default();
        let mut revoked = Vec::new();
        for topic_arn in topics {
            if self.revoke_unused_permission(queue_arn, Some(queue_url), &topic_arn, None).await? {
                revoked.push(topic_arn);
            }
        }
        Ok(revoked)
    }

    /// Takes `topic_arn` out of fanferro's statements in the policy of `queue_arn` unless a subscription
    /// of the topic other than `excluding` delivers to the queue; whether it did.
    async fn revoke_unused_permission(
        &self,
        queue_arn: &str,
        queue_url: Option<&str>,
        topic_arn: &str,
        excluding: Option<&str>,
    ) -> Result<bool> {
        match self.topic_delivers_to(topic_arn, queue_arn, excluding).await {
            Ok(false) => {}
            Ok(true) => return Ok(false),
            Err(err) => {
                self.inner.events.emit(EventKind::ConfigWarning, || {
                    Event::new(
                        EventKind::ConfigWarning,
                        format!(
                            "kept the permission that lets {topic_arn} send to {queue_arn}: the topic's subscriptions \
                             could not be listed to tell whether another one still delivers to the queue ({err})"
                        ),
                    )
                    .field("queue", queue_arn)
                    .field("topic", topic_arn)
                });
                return Ok(false);
            }
        }
        let queue_url = match queue_url {
            Some(url) => url.to_string(),
            None => {
                let arn = Arn::parse(queue_arn)?;
                match self.backend().sqs.get_queue_url(arn.resource_name(), Some(&arn.account)).await {
                    Ok(url) => url,
                    // A queue that no longer exists has no policy left to change.
                    Err(err) if err.is_not_found() => return Ok(false),
                    Err(err) => return Err(err),
                }
            }
        };
        let _turn = self.inner.queue_policies.turn(queue_arn).await;
        let mut attributes = match self.queue_attributes(&queue_url).await {
            Ok(attributes) => attributes,
            Err(err) if err.is_not_found() => return Ok(false),
            Err(err) => return Err(err),
        };
        // Whether there is something to remove is decided from the policy as read and what this
        // client allowed; what is written keeps what others allowed, too.
        let mut own = attributes.clone();
        self.inner.queue_policies.merge_into(queue_arn, &mut own, Topics::Own);
        if own
            .get("Policy")
            .and_then(|policy| policy_doc::without_topic_permission(policy, queue_arn, topic_arn))
            .is_none()
        {
            return Ok(false);
        }
        let read = attributes.get("Policy").cloned();
        self.inner.queue_policies.merge_into(queue_arn, &mut attributes, Topics::Listed);
        let policy = attributes.remove("Policy").unwrap_or_default();
        let policy = policy_doc::without_topic_permission(&policy, queue_arn, topic_arn).unwrap_or(policy);
        let policy = policy_doc::for_writing(&policy, queue_arn);
        policy_doc::check_quota(&policy, read.as_deref(), queue_arn, None)?;
        let update = StringMap::from([("Policy".to_string(), policy.clone())]);
        let before = self.inner.queue_policies.revoking(queue_arn, topic_arn, &policy);
        if let Err(err) = self.backend().sqs.set_queue_attributes(&queue_url, &update).await {
            if was_refused(&err) {
                self.inner.queue_policies.refused(queue_arn, before);
            }
            return Err(err);
        }
        self.inner.queue_policies.revoked(queue_arn, topic_arn);
        self.emit_resource(EventKind::ResourcePolicyUpdated, ResourceKind::Queue, queue_arn, |e| {
            e.field("topic_arn", topic_arn).field("revoked", true)
        });
        Ok(true)
    }

    /// Whether a subscription of `topic_arn` other than `excluding` delivers to `queue_arn`, as
    /// its endpoint or its dead-letter queue. A topic that no longer exists delivers nowhere.
    async fn topic_delivers_to(&self, topic_arn: &str, queue_arn: &str, excluding: Option<&str>) -> Result<bool> {
        let subscriptions = match self.backend().sns.list_subscriptions_by_topic(topic_arn).await {
            Ok(subscriptions) => subscriptions,
            Err(err) if err.is_not_found() => return Ok(false),
            Err(err) => return Err(err),
        };
        let others: Vec<_> = subscriptions
            .into_iter()
            // SNS lists a removed one for days (72 hours, says AWS re:Post).
            .filter(|s| s.protocol == "sqs" && s.subscription_arn != DELETED)
            .filter(|s| Some(s.subscription_arn.as_str()) != excluding)
            .collect();
        if others.iter().any(|s| s.endpoint == queue_arn) {
            return Ok(true);
        }
        // A subscription's dead-letter queue is of the subscription's own account, whose attributes
        // no other account can read.
        let account = queue_arn.split(':').nth(4).unwrap_or_default();
        let may_dead_letter = |owner: &str| owner.is_empty() || owner == account;
        for subscription in
            others.iter().filter(|s| s.subscription_arn.starts_with("arn:") && may_dead_letter(&s.owner))
        {
            match self.backend().sns.get_subscription_attributes(&subscription.subscription_arn).await {
                Ok(attributes) if redrive_target(&attributes).as_deref() == Some(queue_arn) => return Ok(true),
                Ok(_) => {}
                Err(err) if err.is_not_found() => {}
                Err(err) => return Err(err),
            }
        }
        Ok(false)
    }
}

/// Whether AWS refused a write (or throttled it), which then did not apply: an error without that may hide one that did.
fn was_refused(error: &Error) -> bool {
    error.aws().is_some_and(|aws| {
        aws.is_unread()
            || matches!(aws.kind, AwsErrorKind::InvalidRequest | AwsErrorKind::AccessDenied | AwsErrorKind::NotFound)
    })
}

/// The topic and queues of a subscription whose permission to revoke.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SubscriptionTargets {
    /// The topic.
    pub topic_arn: String,
    /// The subscribed queue and the subscription's dead-letter queue, if any.
    pub queue_arns: Vec<String>,
}

/// The dead-letter queue of a subscription's `RedrivePolicy`, if it has one.
fn redrive_target(attributes: &StringMap) -> Option<String> {
    let policy = serde_json::from_str::<serde_json::Value>(attributes.get("RedrivePolicy")?).ok()?;
    policy.get("deadLetterTargetArn")?.as_str().map(str::to_string)
}
