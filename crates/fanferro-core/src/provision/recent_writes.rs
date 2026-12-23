//! The queue policies a client wrote recently, merged into what it reads of them next.
//!
//! Provisioning changes a queue's `Policy` by reading it, changing it and writing it back: SQS has
//! no call that adds or removes one statement. SQS documents that an attribute change "can take up
//! to 60 seconds for most of the attributes to propagate", and a read in that time can answer with
//! the policy from before the change. Written back with another change, such a policy would drop
//! the statement just added, and SNS would then drop the messages of that topic without a word.
//!
//! So a client remembers what it wrote to each queue's policy for [`PROPAGATION`] and merges it
//! into every policy it writes: the topics it allowed, those it no longer allows, and, when it set
//! the queue spec's policy, that policy's statements and those its writes replaced (statements of
//! other tools in the read are kept). fanferro's topics share a statement, so all of this goes by
//! topic: which statement of a read lists one does not matter. Reads cannot tell whether they are
//! stale, nor are they monotonic (one read may show a write and the next one not), so the merge
//! lasts for a fixed time rather than until a read shows the write. Whether to write is decided from
//! the policy as read (less what this client removed recently), not as merged: a topic missing from
//! the read is written again (a stale read makes that a repeated write, while one another process
//! dropped is restored), and a verify-only run reports what SQS answered. Each change of a queue's
//! policy also takes the queue's turn ([`QueuePolicies::turn`]): one at a time per queue and client.
//! Deleting a queue forgets it.
//!
//! The topics other processes allowed are remembered too, once this client wrote a policy that
//! lists them: a read from before that would otherwise drop them again. They only go into what is
//! written for another reason, and are no reason to write themselves.
//!
//! What this cannot do: tell a stale read from a change another process made. Two processes that
//! change the same policy within the propagation time can still drop each other's topics; a topic
//! another process allows within two minutes of this client removing it is removed again when this
//! client next changes the policy, and one another process removes within two minutes of this
//! client writing a policy that lists it comes back then (see the provisioning guide).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::OwnedMutexGuard;
use tokio::time::Instant;

use super::policy_doc;
use crate::backend::StringMap;

/// How long a write is merged into reads: twice the 60 seconds SQS documents for an attribute
/// change to propagate.
pub(crate) const PROPAGATION: Duration = Duration::from_secs(120);

/// The recent policy writes of a client, and the turns of its queues (see the [module](self)).
#[derive(Debug, Default)]
pub(crate) struct QueuePolicies {
    turns: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    written: Mutex<HashMap<String, Written>>,
}

/// What a client wrote to one queue's policy recently.
#[derive(Clone, Debug, Default)]
pub(crate) struct Written {
    /// What this client's writes of the queue spec's policy set, and when it wrote last.
    policy: Option<(Instant, policy_doc::SpecStatements)>,
    /// The topics this client allowed, and when.
    granted: Vec<(Instant, String)>,
    /// The topics of the last policy this client wrote.
    listed: Option<Listed>,
    /// The topics this client removed.
    removed: Vec<Removed>,
    /// The topics this client took out of the list to make room, and when: other statements allow them.
    left_out: Vec<(Instant, String)>,
}

/// The topics of a policy this client wrote.
#[derive(Clone, Debug)]
struct Listed {
    at: Instant,
    /// All that fanferro's statements list, others' included.
    topics: Vec<String>,
    /// Those that statements with an id of fanferro's name which somebody had changed by then.
    in_changed: Vec<String>,
}

impl Listed {
    fn of(policy: &str, queue_arn: &str) -> Self {
        Self {
            at: Instant::now(),
            topics: policy_doc::managed_topics(policy, queue_arn),
            in_changed: policy_doc::topics_of_changed_statements(policy, queue_arn),
        }
    }
}

#[derive(Clone, Debug)]
struct Removed {
    at: Instant,
    topic: String,
    /// Whether SQS answered the write that removed it: without an answer, removing it again must
    /// write again.
    confirmed: bool,
}

impl Written {
    fn expire(&mut self, now: Instant) {
        let fresh = |at: &Instant| now.saturating_duration_since(*at) < PROPAGATION;
        self.policy = self.policy.take().filter(|(at, _)| fresh(at));
        self.listed = self.listed.take().filter(|listed| fresh(&listed.at));
        self.granted.retain(|(at, _)| fresh(at));
        self.removed.retain(|removed| fresh(&removed.at));
        self.left_out.retain(|(at, _)| fresh(at));
    }

    fn is_empty(&self) -> bool {
        self.policy.is_none()
            && self.granted.is_empty()
            && self.listed.is_none()
            && self.removed.is_empty()
            && self.left_out.is_empty()
    }
}

/// Which of the topics this client wrote are merged into a policy it read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Topics {
    /// Those it allowed itself and the policy does not allow in another way: what is missing from
    /// the policy, for telling whether to write.
    Missing,
    /// Those it allowed itself: what there is to remove.
    Own,
    /// All that its last write listed: what a policy it writes must not drop.
    Listed,
}

impl QueuePolicies {
    /// Waits for the turn of `queue_arn`: hold it from reading the queue's policy to writing it.
    pub(crate) async fn turn(&self, queue_arn: &str) -> OwnedMutexGuard<()> {
        let lock = self.turns.lock().entry(queue_arn.to_string()).or_default().clone();
        lock.lock_owned().await
    }

    /// Merges what this client wrote to the policy of `queue_arn` recently into `attributes`, as
    /// read from SQS. With [`Topics::Listed`], that is the base of a policy to write.
    pub(crate) fn merge_into(&self, queue_arn: &str, attributes: &mut StringMap, topics: Topics) {
        let mut written = self.written.lock();
        let now = Instant::now();
        written.retain(|_, queue| {
            queue.expire(now);
            !queue.is_empty()
        });
        let Some(queue) = written.get(queue_arn) else { return };
        let read = attributes.get("Policy").map(String::as_str);
        let mut added: Vec<&str> = queue.granted.iter().map(|(_, topic)| topic.as_str()).collect();
        if let Some(listed) = queue.listed.as_ref().filter(|_| topics == Topics::Listed) {
            // A topic of others that somebody has since put into a statement of their own making out of
            // fanferro's (narrowed the list, say) is theirs to allow.
            let changed = read.map(|policy| policy_doc::topics_of_changed_statements(policy, queue_arn));
            let taken = |topic: &String| {
                changed.as_ref().is_some_and(|changed| changed.contains(topic)) && !listed.in_changed.contains(topic)
            };
            added.extend(listed.topics.iter().filter(|topic| !taken(topic)).map(String::as_str));
        }
        let spec = queue.policy.as_ref().map(|(_, spec)| spec);
        // One that SQS did not confirm may not have applied, and another process may count on the
        // topic since: it is removed when that is tried again, not along with another change.
        let removed: Vec<&str> =
            queue.removed.iter().filter(|removed| removed.confirmed).map(|removed| removed.topic.as_str()).collect();
        if topics == Topics::Missing {
            added.retain(|topic| !read.is_some_and(|policy| policy_doc::policy_allows(policy, queue_arn, topic)));
        }
        if let Some(merged) = policy_doc::with_recent_writes(read, queue_arn, spec, &added, &removed) {
            attributes.insert("Policy".into(), merged);
        }
    }

    /// Records that the policy of `queue_arn` was set to `policy` (the queue spec's own) over
    /// `before` (the policy as this client knew it: read, with its recent writes merged in).
    pub(crate) fn wrote_policy(&self, queue_arn: &str, before: Option<&str>, policy: &str) {
        let mut written = self.written.lock();
        let queue = written.entry(queue_arn.to_string()).or_default();
        let now = Instant::now();
        queue.expire(now);
        let earlier = queue.policy.as_ref().map(|(_, spec)| spec);
        let spec = policy_doc::SpecStatements::after_write(earlier, before, policy);
        queue.policy = Some((now, spec));
        queue.listed = Some(Listed::of(policy, queue_arn));
    }

    /// Leaves out of `attributes` (as read) what this client removed recently, topics and the
    /// statements its writes of the queue spec's policy replaced: a read that still shows one is
    /// stale, or it came back from another process.
    pub(crate) fn without_removed(&self, queue_arn: &str, attributes: &mut StringMap) {
        let written = self.written.lock();
        let Some(queue) = written.get(queue_arn) else { return };
        let now = Instant::now();
        let fresh = |at: &Instant| now.saturating_duration_since(*at) < PROPAGATION;
        let removed: Vec<&str> =
            queue.removed.iter().filter(|removed| fresh(&removed.at)).map(|removed| removed.topic.as_str()).collect();
        // Only what the spec's writes removed, not what they added.
        let spec_removed = queue
            .policy
            .as_ref()
            .filter(|(at, _)| fresh(at))
            .map(|(_, spec)| policy_doc::SpecStatements { kept: Vec::new(), removed: spec.removed.clone() });
        if let Some(policy) = policy_doc::with_recent_writes(
            attributes.get("Policy").map(String::as_str),
            queue_arn,
            spec_removed.as_ref(),
            &[],
            &removed,
        ) {
            attributes.insert("Policy".into(), policy);
        }
    }

    /// Records that `policy`, which allows `topic_arn` now, is about to be written to `queue_arn`.
    /// Returns what was known before, for [`refused`](Self::refused). That this client removed the
    /// topic before is forgotten only once the write is [`granted`](Self::granted): until then, a
    /// stale read that still shows the topic must not count.
    pub(crate) fn granting(&self, queue_arn: &str, topic_arn: &str, policy: &str) -> Written {
        let mut written = self.written.lock();
        let queue = written.entry(queue_arn.to_string()).or_default();
        let before = queue.clone();
        let now = Instant::now();
        queue.granted.retain(|(_, topic)| topic != topic_arn);
        queue.granted.push((now, topic_arn.to_string()));
        queue.listed = Some(Listed::of(policy, queue_arn));
        before
    }

    /// Records that the write announced with [`granting`](Self::granting) succeeded.
    pub(crate) fn granted(&self, queue_arn: &str, topic_arn: &str) {
        if let Some(queue) = self.written.lock().get_mut(queue_arn) {
            queue.removed.retain(|removed| removed.topic != topic_arn);
        }
    }

    /// Takes back what [`granting`](Self::granting) or [`revoking`](Self::revoking) recorded: SQS
    /// refused the policy, and merging it into the next one could make SQS refuse that too.
    pub(crate) fn refused(&self, queue_arn: &str, before: Written) {
        self.written.lock().insert(queue_arn.to_string(), before);
    }

    /// Records that `policy`, without `topic_arn`, is about to be written to `queue_arn`: should its
    /// answer be lost, a stale read that shows the topic must not count when it is allowed again.
    /// Returns what was known before, for [`refused`](Self::refused).
    pub(crate) fn revoking(&self, queue_arn: &str, topic_arn: &str, policy: &str) -> Written {
        let mut written = self.written.lock();
        let queue = written.entry(queue_arn.to_string()).or_default();
        let before = queue.clone();
        queue.removed.retain(|removed| removed.topic != topic_arn);
        queue.removed.push(Removed { at: Instant::now(), topic: topic_arn.to_string(), confirmed: false });
        // Until SQS answers, the topic counts as allowed: another process may count on it, and
        // removing it again must find it even when a stale read does not show it.
        let mut listed = Listed::of(policy, queue_arn);
        listed.topics.push(topic_arn.to_string());
        queue.listed = Some(listed);
        before
    }

    /// Records that the write announced with [`revoking`](Self::revoking) succeeded.
    pub(crate) fn revoked(&self, queue_arn: &str, topic_arn: &str) {
        if let Some(queue) = self.written.lock().get_mut(queue_arn) {
            for removed in queue.removed.iter_mut().filter(|removed| removed.topic == topic_arn) {
                removed.confirmed = true;
            }
            queue.granted.retain(|(_, topic)| topic != topic_arn);
            if let Some(listed) = &mut queue.listed {
                listed.topics.retain(|topic| topic != topic_arn);
            }
        }
    }

    /// The topics of the policy this client wrote last, if it did so recently: a read that shows them
    /// otherwise may be from before that.
    pub(crate) fn listed(&self, queue_arn: &str) -> Option<Vec<String>> {
        let written = self.written.lock();
        let listed = written.get(queue_arn)?.listed.as_ref()?;
        (Instant::now().saturating_duration_since(listed.at) < PROPAGATION).then(|| listed.topics.clone())
    }

    /// Records that a write took `topics` out of the list to make room.
    pub(crate) fn leaving_out(&self, queue_arn: &str, topics: Vec<String>) {
        if topics.is_empty() {
            return;
        }
        let mut written = self.written.lock();
        let queue = written.entry(queue_arn.to_string()).or_default();
        let now = Instant::now();
        queue.left_out.retain(|(_, topic)| !topics.contains(topic));
        queue.left_out.extend(topics.into_iter().map(|topic| (now, topic)));
    }

    /// The topics this client recently took out of the list to make room: a read that still shows them
    /// there is most likely from before that.
    pub(crate) fn left_out(&self, queue_arn: &str) -> Vec<String> {
        let written = self.written.lock();
        let now = Instant::now();
        let fresh = |at: &Instant| now.saturating_duration_since(*at) < PROPAGATION;
        let topics = written.get(queue_arn).map(|queue| queue.left_out.as_slice()).unwrap_or_default();
        topics.iter().filter(|(at, _)| fresh(at)).map(|(_, topic)| topic.clone()).collect()
    }

    /// Whether this client recently wrote another queue spec's policy than `policy`: a read that shows
    /// `policy` may be from before that.
    pub(crate) fn wrote_another_policy(&self, queue_arn: &str, policy: &str) -> bool {
        let written = self.written.lock();
        let now = Instant::now();
        written
            .get(queue_arn)
            .and_then(|queue| queue.policy.as_ref())
            .is_some_and(|(at, spec)| now.saturating_duration_since(*at) < PROPAGATION && !spec.keeps_those_of(policy))
    }

    /// Forgets what was written to the policy of `queue_arn` (the queue was deleted: one created
    /// again with its name starts without a policy).
    pub(crate) fn forget(&self, queue_arn: &str) {
        self.written.lock().remove(queue_arn);
    }
}
