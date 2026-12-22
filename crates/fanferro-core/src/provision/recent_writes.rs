//! The queue policies a client wrote recently, merged into what it reads of them next.
//!
//! Provisioning changes a queue's `Policy` by reading it, changing it and writing it back: SQS has
//! no call that adds or removes one statement. SQS documents that an attribute change "can take up
//! to 60 seconds for most of the attributes to propagate", and a read in that time can answer with
//! the policy from before the change. Written back with another change, such a policy would drop
//! the statement just added, and SNS would then drop the messages of that topic without a word.
//!
//! So a client remembers what it wrote to each queue's policy for [`PROPAGATION`] and merges it
//! into every policy it writes: the statements it added for topics, the ids of those it removed,
//! and the queue spec's own policy when it set it. Reads cannot tell whether they are stale, nor
//! are they monotonic (one read may show a write and the next one not), so the merge lasts for a
//! fixed time rather than until a read shows the write. Whether to write is decided from the policy
//! as read, not as merged: a statement missing from the read is written again (a stale read makes
//! that a repeated write, while one another process dropped is restored), and a verify-only run
//! reports what SQS answered. Each change of a queue's policy also takes the queue's turn
//! ([`QueuePolicies::turn`]): one at a time per queue and client. Deleting a queue forgets it.
//!
//! What this cannot do: tell a stale read from a change another process made. Two processes that
//! change the same policy within the propagation time can still drop each other's statements, and
//! a statement another process adds within two minutes of this client removing it is removed again
//! when this client next changes the policy (see the provisioning guide).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use serde_json::Value;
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

#[derive(Debug, Default)]
struct Written {
    /// The policy the queue's spec set, as this client wrote it, and when.
    policy: Option<(Instant, Value)>,
    /// The statements this client added for topics, and when.
    statements: Vec<(Instant, Value)>,
    /// The ids of the statements this client removed, and when.
    removed: Vec<(Instant, String)>,
}

impl Written {
    fn expire(&mut self, now: Instant) {
        let fresh = |at: &Instant| now.saturating_duration_since(*at) < PROPAGATION;
        if self.policy.as_ref().is_some_and(|(at, _)| !fresh(at)) {
            self.policy = None;
        }
        self.statements.retain(|(at, _)| fresh(at));
        self.removed.retain(|(at, _)| fresh(at));
    }

    fn is_empty(&self) -> bool {
        self.policy.is_none() && self.statements.is_empty() && self.removed.is_empty()
    }
}

impl QueuePolicies {
    /// Waits for the turn of `queue_arn`: hold it from reading the queue's policy to writing it.
    pub(crate) async fn turn(&self, queue_arn: &str) -> OwnedMutexGuard<()> {
        let lock = self.turns.lock().entry(queue_arn.to_string()).or_default().clone();
        lock.lock_owned().await
    }

    /// Merges what this client wrote to the policy of `queue_arn` recently into `attributes`, as
    /// read from SQS: the base of a policy to write (not of deciding whether to write).
    pub(crate) fn merge_into(&self, queue_arn: &str, attributes: &mut StringMap) {
        let mut written = self.written.lock();
        let now = Instant::now();
        written.retain(|_, queue| {
            queue.expire(now);
            !queue.is_empty()
        });
        let Some(queue) = written.get(queue_arn) else { return };
        let statements: Vec<&Value> = queue.statements.iter().map(|(_, statement)| statement).collect();
        let policy = queue.policy.as_ref().map(|(_, policy)| policy);
        let removed: Vec<&str> = queue.removed.iter().map(|(_, sid)| sid.as_str()).collect();
        if let Some(merged) =
            policy_doc::with_recent_writes(attributes.get("Policy").map(String::as_str), policy, &statements, &removed)
        {
            attributes.insert("Policy".into(), merged);
        }
    }

    /// Records that the policy of `queue_arn` was set to `policy` (the queue spec's own).
    pub(crate) fn wrote_policy(&self, queue_arn: &str, policy: &str) {
        let parsed = serde_json::from_str::<Value>(policy).ok().filter(Value::is_object);
        let mut written = self.written.lock();
        let queue = written.entry(queue_arn.to_string()).or_default();
        queue.policy = parsed.map(|policy| (Instant::now(), policy));
    }

    /// Records that `statement` (a topic's permission) was added to the policy of `queue_arn`.
    pub(crate) fn granted(&self, queue_arn: &str, statement: Value) {
        let sid = policy_doc::sid_of(&statement).map(str::to_string);
        let mut written = self.written.lock();
        let queue = written.entry(queue_arn.to_string()).or_default();
        queue.statements.retain(|(_, existing)| policy_doc::sid_of(existing) != sid.as_deref());
        queue.removed.retain(|(_, removed)| Some(removed.as_str()) != sid.as_deref());
        queue.statements.push((Instant::now(), statement));
    }

    /// Records that the statement `sid` was removed from the policy of `queue_arn`.
    pub(crate) fn revoked(&self, queue_arn: &str, sid: &str) {
        let mut written = self.written.lock();
        let queue = written.entry(queue_arn.to_string()).or_default();
        queue.statements.retain(|(_, statement)| policy_doc::sid_of(statement) != Some(sid));
        if let Some((_, policy)) = &mut queue.policy {
            policy_doc::remove_statement(policy, sid);
        }
        queue.removed.retain(|(_, removed)| removed != sid);
        queue.removed.push((Instant::now(), sid.to_string()));
    }

    /// Forgets what was written to the policy of `queue_arn` (the queue was deleted: one created
    /// again with its name starts without a policy).
    pub(crate) fn forget(&self, queue_arn: &str) {
        self.written.lock().remove(queue_arn);
    }
}
