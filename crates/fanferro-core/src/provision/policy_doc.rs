//! Queue access policies that let SNS topics deliver to SQS queues.
//!
//! fanferro lists the topics it allows in one statement of the queue's policy ([`TOPICS_SID`]), since
//! SQS allows 20 statements (ADR 0024). Versions up to 0.12 added a statement for each topic, with an
//! id made from the topic's ARN: they are read as well, and merged into the list by the next write
//! that is due anyway. Topics are what everything here goes by, not statements or their ids: what a
//! recent write listed, what to add and what to remove.
//!
//! A statement is fanferro's when it is exactly what fanferro writes ([`topics_of`]). One that has
//! an id of fanferro's but was edited is kept as it is.

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};
use crate::types::arn::Arn;

/// Prefix of the ids of the statements fanferro adds for SNS subscriptions. Every version keeps
/// statements with it when it writes a queue spec's `policy`.
const MANAGED_SID_PREFIX: &str = "fanferro-sns-";

/// The id of the statement that lists the topics fanferro allows (with `-2`, `-3`... after it when
/// the policy has another statement of that id, which fanferro did not write).
pub const TOPICS_SID: &str = "fanferro-sns-topics";

/// [SQS's quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-policies.html)
/// of a queue's policy.
const MAX_STATEMENTS: usize = 20;
const MAX_BYTES: usize = 8192;

/// The id of the statement that versions up to 0.12 added for `topic_arn`.
fn single_topic_sid(topic_arn: &str) -> String {
    format!("{MANAGED_SID_PREFIX}{}", &hex::encode(Sha256::digest(topic_arn.as_bytes()))[..16])
}

fn is_topics_sid(sid: &str) -> bool {
    sid.strip_prefix(TOPICS_SID).is_some_and(|rest| {
        rest.is_empty()
            || rest.strip_prefix('-').is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
    })
}

fn statement_sid(statement: &Value) -> Option<&str> {
    statement.get("Sid").and_then(Value::as_str)
}

/// The statement fanferro writes to let `topics` (one ARN or a list) send to `queue_arn`.
fn statement_for(sid: &str, queue_arn: &str, topics: &Value) -> Value {
    json!({
        "Sid": sid,
        "Effect": "Allow",
        "Principal": {"Service": "sns.amazonaws.com"},
        "Action": "sqs:SendMessage",
        "Resource": queue_arn,
        "Condition": {"ArnEquals": {"aws:SourceArn": topics}},
    })
}

/// The topics a statement of fanferro's lists, as it writes them now or did up to 0.12. `None` for
/// any other statement: one with an id of fanferro's that is not exactly what fanferro writes was
/// changed by someone, and is theirs.
fn topics_of(statement: &Value, queue_arn: &str) -> Option<Vec<String>> {
    let sid = statement_sid(statement)?;
    let listed = statement.get("Condition")?.get("ArnEquals")?.get("aws:SourceArn")?;
    let topics: Vec<String> =
        as_list(listed).into_iter().map(|topic| topic.as_str().map(str::to_string)).collect::<Option<_>>()?;
    let known = is_topics_sid(sid) || matches!(topics.as_slice(), [topic] if sid == single_topic_sid(topic));
    (known && *statement == statement_for(sid, queue_arn, listed)).then_some(topics)
}

/// The statement that versions up to 0.12 added for `topic_arn`.
#[cfg(test)]
pub(crate) fn single_topic_statement(queue_arn: &str, topic_arn: &str) -> Value {
    statement_for(&single_topic_sid(topic_arn), queue_arn, &json!(topic_arn))
}

fn is_plain_topic_arn(text: &str) -> bool {
    !text.contains(['*', '?']) && Arn::parse(text).is_ok_and(|arn| arn.service == "sns")
}

/// The statements of a queue's policy, and the rest of its document.
struct Document {
    object: Map<String, Value>,
    statements: Vec<Value>,
}

impl Document {
    /// `None` when `policy` is not a JSON object; an empty one is a new policy.
    fn parse(policy: Option<&str>) -> Option<Self> {
        let object = match policy.map(str::trim).filter(|text| !text.is_empty()) {
            Some(text) => match serde_json::from_str(text).ok()? {
                Value::Object(object) => object,
                _ => return None,
            },
            None => Map::from_iter([("Version".to_string(), json!("2012-10-17"))]),
        };
        let statements =
            object.get("Statement").map(as_list).unwrap_or_default().into_iter().cloned().collect::<Vec<_>>();
        Some(Self { object, statements })
    }

    /// The policy as text: empty without statements, which removes it (SQS rejects a policy without).
    fn into_text(mut self) -> String {
        if self.statements.is_empty() {
            return String::new();
        }
        self.object.insert("Statement".into(), Value::Array(self.statements));
        Value::Object(self.object).to_string()
    }

    /// What fanferro's statements list, in their order, each once.
    fn topics(&self, queue_arn: &str) -> Vec<String> {
        let mut topics: Vec<String> = Vec::new();
        for topic in self.statements.iter().filter_map(|statement| topics_of(statement, queue_arn)).flatten() {
            if !topics.contains(&topic) {
                topics.push(topic);
            }
        }
        topics
    }

    /// The topics in statements that have an id of fanferro's but are not as it writes them.
    fn topics_of_changed_statements(&self, queue_arn: &str) -> Vec<String> {
        self.statements
            .iter()
            .filter(|statement| is_managed(statement) && topics_of(statement, queue_arn).is_none())
            .filter_map(|statement| statement.get("Condition")?.as_object())
            .flat_map(|condition| condition.values().filter_map(|clauses| clauses.get("aws:SourceArn")))
            .flat_map(as_list)
            .filter_map(|topic| topic.as_str().map(str::to_string))
            .collect()
    }

    fn free_sid(&self) -> String {
        let taken = |sid: &str| self.statements.iter().any(|statement| statement_sid(statement) == Some(sid));
        let numbered = (2..).map(|n| format!("{TOPICS_SID}-{n}"));
        std::iter::once(TOPICS_SID.to_string()).chain(numbered).find(|sid| !taken(sid)).unwrap_or_default()
    }

    /// Adds `topics` that no statement of fanferro's lists to its list, or in a new one.
    fn add_topics<'a>(&mut self, queue_arn: &str, topics: impl IntoIterator<Item = &'a str>) {
        let listed = self.topics(queue_arn);
        let mut missing: Vec<String> = Vec::new();
        for topic in topics {
            if !listed.iter().chain(&missing).any(|known| known == topic) {
                missing.push(topic.to_string());
            }
        }
        if missing.is_empty() {
            return;
        }
        let list = self.statements.iter_mut().find_map(|statement| {
            let sid = statement_sid(statement).filter(|sid| is_topics_sid(sid))?.to_string();
            topics_of(statement, queue_arn).map(|topics| (statement, sid, topics))
        });
        if let Some((statement, sid, mut topics)) = list {
            topics.append(&mut missing);
            *statement = statement_for(&sid, queue_arn, &json!(topics));
        } else {
            let sid = self.free_sid();
            self.statements.push(statement_for(&sid, queue_arn, &json!(missing)));
        }
    }

    /// Takes the topics that `leave_out` picks out of fanferro's statements; one left without a topic goes.
    fn remove_topics(&mut self, queue_arn: &str, leave_out: impl Fn(&str) -> bool) {
        self.statements.retain_mut(|statement| {
            let Some(topics) = topics_of(statement, queue_arn) else { return true };
            let kept: Vec<&String> = topics.iter().filter(|topic| !leave_out(topic)).collect();
            if kept.len() < topics.len() && !kept.is_empty() {
                let sid = statement_sid(statement).unwrap_or(TOPICS_SID).to_string();
                *statement = statement_for(&sid, queue_arn, &json!(kept));
            }
            !kept.is_empty()
        });
    }

    /// Lists the topics of all of fanferro's statements in one, where the first of them was.
    fn merge_topics(&mut self, queue_arn: &str) {
        let topics = self.topics(queue_arn);
        let Some(first) = self.statements.iter().position(|statement| topics_of(statement, queue_arn).is_some()) else {
            return;
        };
        self.statements.retain(|statement| topics_of(statement, queue_arn).is_none());
        if !topics.is_empty() {
            let statement = statement_for(&self.free_sid(), queue_arn, &json!(topics));
            self.statements.insert(first, statement);
        }
    }
}

/// The policy `desired` (from a queue spec) plus the statements fanferro added to the queue's
/// `actual` policy for SNS subscriptions, so that provisioning the queue does not revoke them (SNS
/// drops messages a queue policy rejects). `None` when there is nothing to add, or when either
/// policy is not a JSON object.
pub fn with_managed_statements(desired: &str, actual: &str, queue_arn: &str) -> Option<String> {
    let mut document = Document::parse(Some(desired).filter(|text| !text.trim().is_empty()))?;
    let actual = Document::parse(Some(actual))?;
    let before = document.statements.clone();
    let mut listed: Vec<String> = Vec::new();
    for statement in actual.statements.iter().filter(|statement| is_managed(statement)) {
        if !before.iter().any(|existing| statement_sid(existing) == statement_sid(statement)) {
            document.statements.push(statement.clone());
        } else if let Some(topics) = topics_of(statement, queue_arn) {
            // The spec has a statement of this id (a copy of an earlier list, say): it need not
            // list the topics allowed since.
            listed.extend(topics);
        }
    }
    document.add_topics(queue_arn, listed.iter().map(String::as_str));
    (document.statements != before).then(|| document.into_text())
}

fn as_list(value: &Value) -> Vec<&Value> {
    match value {
        Value::Array(items) => items.iter().collect(),
        Value::Null => Vec::new(),
        other => vec![other],
    }
}

fn glob_match(pattern: &str, text: &str) -> bool {
    if !pattern.contains('*') && !pattern.contains('?') {
        return pattern == text;
    }
    let (p, t): (Vec<char>, Vec<char>) = (pattern.chars().collect(), text.chars().collect());
    let (mut pi, mut ti, mut star, mut mark) = (0, 0, None, 0);
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some(pi);
            mark = ti;
            pi += 1;
        } else if let Some(s) = star {
            pi = s + 1;
            mark += 1;
            ti = mark;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '*' {
        pi += 1;
    }
    pi == p.len()
}

fn principal_allows_sns(principal: Option<&Value>) -> bool {
    match principal {
        Some(Value::String(any)) => any == "*",
        Some(Value::Object(map)) => {
            map.get("Service")
                .is_some_and(|service| as_list(service).iter().any(|s| s.as_str() == Some("sns.amazonaws.com")))
                || map.get("AWS").is_some_and(|aws| as_list(aws).iter().any(|a| a.as_str() == Some("*")))
        }
        _ => false,
    }
}

fn action_allows_send(action: Option<&Value>) -> bool {
    action.is_some_and(|action| {
        as_list(action).iter().any(|a| {
            a.as_str().is_some_and(|a| {
                let a = a.to_ascii_lowercase();
                a == "*" || a == "sqs:*" || a == "sqs:sendmessage"
            })
        })
    })
}

fn resource_matches(resource: Option<&Value>, queue_arn: &str) -> bool {
    // One without a Resource has a NotResource, which is not evaluated here.
    resource
        .is_some_and(|resource| as_list(resource).iter().any(|r| r.as_str().is_some_and(|r| glob_match(r, queue_arn))))
}

/// Whether an ARN matches a pattern as IAM's ARN operators compare them: each of the six components
/// on its own, so that a `*` does not span a colon outside the last one.
fn arn_match(pattern: &str, arn: &str) -> bool {
    let (patterns, components): (Vec<_>, Vec<_>) = (pattern.splitn(6, ':').collect(), arn.splitn(6, ':').collect());
    patterns.len() == components.len()
        && patterns.iter().zip(&components).all(|(pattern, component)| glob_match(pattern, component))
}

/// Whether a statement's `Condition` lets SNS deliveries of `topic_arn` through. Conditions on the
/// topic (`aws:SourceArn`) and its account (`aws:SourceAccount`) are evaluated;
/// any other one is not known to hold, so the statement does not count: the statement fanferro
/// adds instead is harmless, while counting a statement that does not allow the topic would make
/// SNS drop its messages.
fn condition_allows(condition: Option<&Value>, topic_arn: &str) -> bool {
    let Some(Value::Object(operators)) = condition else { return true };
    let account = topic_arn.split(':').nth(4).unwrap_or_default();
    operators.iter().all(|(operator, clauses)| {
        let Value::Object(clauses) = clauses else { return false };
        // SNS deliveries always carry these keys, so `...IfExists` is the operator itself.
        let equal: fn(&str, &str) -> bool = |expected, actual| expected == actual;
        let (negated, matches) = match operator.strip_suffix("IfExists").unwrap_or(operator) {
            "StringEquals" => (false, equal),
            "StringLike" => (false, glob_match as _),
            // IAM treats the ARN operators alike: ArnEquals takes wildcards too.
            "ArnEquals" | "ArnLike" => (false, arn_match as _),
            "StringNotEquals" => (true, equal),
            "StringNotLike" => (true, glob_match as _),
            "ArnNotEquals" | "ArnNotLike" => (true, arn_match as _),
            _ => return false,
        };
        clauses.iter().all(|(key, values)| {
            let actual = match key.to_ascii_lowercase().as_str() {
                "aws:sourcearn" => topic_arn,
                // Not with an ARN operator: an account id is no ARN.
                "aws:sourceaccount" if !operator.starts_with("Arn") => account,
                _ => return false,
            };
            // An account id written as a number excludes the account too.
            let Some(values) = as_list(values).into_iter().map(Value::as_str).collect::<Option<Vec<_>>>() else {
                return false;
            };
            values.iter().any(|value| matches(value, actual)) != negated
        })
    })
}

/// Whether `policy` already lets `topic_arn` send messages to `queue_arn`.
pub fn allows_topic(policy: &Value, queue_arn: &str, topic_arn: &str) -> bool {
    statements_allow(policy.get("Statement").map(as_list).unwrap_or_default(), queue_arn, topic_arn)
}

/// [`allows_topic`] for the text of a policy; `false` when it is not a JSON object.
pub fn policy_allows(policy: &str, queue_arn: &str, topic_arn: &str) -> bool {
    Document::parse(Some(policy)).is_some_and(|document| statements_allow(&document.statements, queue_arn, topic_arn))
}

fn statements_allow<'a>(statements: impl IntoIterator<Item = &'a Value>, queue_arn: &str, topic_arn: &str) -> bool {
    statements.into_iter().any(|statement| {
        statement.get("Effect").and_then(Value::as_str) == Some("Allow")
            && principal_allows_sns(statement.get("Principal"))
            && action_allows_send(statement.get("Action"))
            && resource_matches(statement.get("Resource"), queue_arn)
            && condition_allows(statement.get("Condition"), topic_arn)
    })
}

/// What this client's writes of a queue spec's `policy` set in the statements that are not
/// fanferro's: the spec's statements, and those its writes removed (see `recent_writes`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SpecStatements {
    /// The statements of the spec's policy, as written.
    pub kept: Vec<Value>,
    /// Statements the writes removed (that the spec's policy does not have), as compared
    /// (`canonical_policy`).
    pub removed: Vec<Value>,
}

/// The statements of a policy that are not fanferro's.
fn foreign_statements(policy: Option<&str>) -> Vec<Value> {
    let Some(document) = policy.and_then(|text| serde_json::from_str::<Value>(text).ok()) else { return Vec::new() };
    document
        .get("Statement")
        .map(as_list)
        .unwrap_or_default()
        .into_iter()
        .filter(|statement| !is_managed(statement))
        .cloned()
        .collect()
}

fn is_managed(statement: &Value) -> bool {
    statement_sid(statement).is_some_and(|sid| sid.starts_with(MANAGED_SID_PREFIX))
}

impl SpecStatements {
    /// Whether the statements that are not fanferro's are the same in `policy`.
    pub fn keeps_those_of(&self, policy: &str) -> bool {
        let canonical =
            |statements: &[Value]| -> Value { super::drift::canonical_policy(&Value::Array(statements.to_vec())) };
        canonical(&self.kept) == canonical(&foreign_statements(Some(policy)))
    }

    /// After a write of `after` over `before` (the policy as this client knew it), following the
    /// writes of `earlier` (if any, still propagating).
    pub fn after_write(earlier: Option<&Self>, before: Option<&str>, after: &str) -> Self {
        let kept = foreign_statements(Some(after));
        let compared: Vec<Value> = kept.iter().map(super::drift::canonical_policy).collect();
        let mut removed: Vec<Value> = earlier.map(|earlier| earlier.removed.clone()).unwrap_or_default();
        for statement in foreign_statements(before).iter().map(super::drift::canonical_policy) {
            if !removed.contains(&statement) {
                removed.push(statement);
            }
        }
        removed.retain(|statement| !compared.contains(statement));
        Self { kept, removed }
    }
}

/// The policy `read` from SQS with what this client wrote to it recently (see
/// `provision::recent_writes`): without the statements its spec writes removed and with the
/// spec's own (in place of those of the same `Sid`) when `spec` is given, without the topics
/// `removed` in fanferro's statements, and with those `added` that they lack. Other statements
/// are kept as read. `None` when that changes nothing, or when `read` is not a JSON object.
pub fn with_recent_writes(
    read: Option<&str>,
    queue_arn: &str,
    spec: Option<&SpecStatements>,
    added: &[&str],
    removed: &[&str],
) -> Option<String> {
    let mut document = Document::parse(read)?;
    let original = document.statements.clone();
    if let Some(spec) = spec {
        let kept: Vec<Value> = spec.kept.iter().map(super::drift::canonical_policy).collect();
        let statements = &mut document.statements;
        // The spec's statements replace those of the same id; what its writes removed goes.
        statements.retain(|statement| {
            is_managed(statement) || {
                let canonical = super::drift::canonical_policy(statement);
                !spec.removed.contains(&canonical)
                    && (kept.contains(&canonical)
                        || statement_sid(statement)
                            .is_none_or(|sid| !spec.kept.iter().any(|kept| statement_sid(kept) == Some(sid))))
            }
        });
        for (statement, canonical) in spec.kept.iter().zip(&kept) {
            if !statements.iter().any(|existing| super::drift::canonical_policy(existing) == *canonical) {
                statements.push(statement.clone());
            }
        }
    }
    if !removed.is_empty() {
        document.remove_topics(queue_arn, |topic| removed.contains(&topic));
    }
    document.add_topics(queue_arn, added.iter().copied());
    (document.statements != original).then(|| document.into_text())
}

/// Returns the policy with `topic_arn` allowed, or `None` if it already allows it.
pub fn with_topic_permission(policy: Option<&str>, queue_arn: &str, topic_arn: &str) -> Result<Option<String>> {
    if let Some(text) = policy.map(str::trim).filter(|text| !text.is_empty()) {
        serde_json::from_str::<Value>(text)
            .map_err(|err| Error::validation(format!("queue policy is not valid JSON: {err}")))?;
    }
    let mut document =
        Document::parse(policy).ok_or_else(|| Error::validation("queue policy must be a JSON object"))?;
    if statements_allow(&document.statements, queue_arn, topic_arn) {
        return Ok(None);
    }
    document.add_topics(queue_arn, [topic_arn]);
    Ok(Some(document.into_text()))
}

/// The policy as fanferro writes it: with one list of its topics, whatever statements they were in.
/// When SQS's quotas do not allow that, the list leaves out topics that other statements of the
/// policy allow, no more than it must (without that statement they would no longer be allowed),
/// which makes room for a statement with a pattern. Any other text than a JSON object is returned
/// as it is.
pub fn for_writing(policy: &str, queue_arn: &str) -> String {
    let Some(mut document) = Document::parse(Some(policy)) else { return policy.to_string() };
    document.merge_topics(queue_arn);
    let text = document.into_text();
    if over_quota(&text).is_none() {
        return text;
    }
    let Some(mut document) = Document::parse(Some(&text)) else { return text };
    let others: Vec<Value> =
        document.statements.iter().filter(|statement| topics_of(statement, queue_arn).is_none()).cloned().collect();
    let covered: Vec<String> = document
        .topics(queue_arn)
        .into_iter()
        .filter(|topic| is_plain_topic_arn(topic) && statements_allow(&others, queue_arn, topic))
        .collect();
    if document.statements.len() > MAX_STATEMENTS {
        // Only the whole list makes room for a statement.
        document.remove_topics(queue_arn, |topic| covered.iter().any(|known| known == topic));
        return document.into_text();
    }
    let mut excess = text.len().saturating_sub(MAX_BYTES);
    let mut left_out: Vec<String> = Vec::new();
    for topic in covered.into_iter().rev() {
        if excess == 0 {
            break;
        }
        excess = excess.saturating_sub(topic.len() + 3); // its quotes and a comma
        left_out.push(topic);
    }
    document.remove_topics(queue_arn, |topic| left_out.iter().any(|known| known == topic));
    document.into_text()
}

/// The topics that `policy` lists and `written`, what [`for_writing`] made of it, does not.
pub fn left_out(policy: &str, written: &str, queue_arn: &str) -> Vec<String> {
    let kept = listed_topics(written, queue_arn);
    listed_topics(policy, queue_arn).into_iter().filter(|topic| !kept.contains(topic)).collect()
}

/// What a report says when a write took the topics `left_out` of the list to make room: how many of
/// them `read` had, less those this client took out `earlier`, which only a stale read still shows.
/// `None` when it took none.
pub fn room_action(read: Option<&str>, earlier: &[String], left_out: &[String], queue_arn: &str) -> Option<String> {
    let left_out = listed_topics(read?, queue_arn)
        .iter()
        .filter(|topic| left_out.contains(topic) && !earlier.contains(topic))
        .count();
    let topics = if left_out == 1 { "topic" } else { "topics" };
    (left_out > 0).then(|| {
        format!(
            "took {left_out} {topics} that other statements allow out of fanferro's list in the policy of {queue_arn}, \
             to make room"
        )
    })
}

/// Whether two policies of `queue_arn` differ in nothing but the statements fanferro keeps its topics
/// in (one for each, up to 0.12, or a list) and their order: no reason to write one over the other.
pub fn same_but_for_grouping(one: &str, other: &str, queue_arn: &str) -> bool {
    let normal = |policy: &str| {
        let mut document = Document::parse(Some(policy))?;
        let mut topics = document.topics(queue_arn);
        topics.sort_unstable();
        document.statements.retain(|statement| topics_of(statement, queue_arn).is_none());
        document.object.remove("Statement");
        let mut rest: Vec<Value> = document.statements.iter().map(super::drift::canonical_policy).collect();
        rest.sort_by_cached_key(Value::to_string);
        Some((document.object, rest, topics))
    };
    normal(one).is_some_and(|one| normal(other) == Some(one))
}

/// The size of a queue policy that exceeds
/// [SQS's quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-policies.html)
/// of 20 statements and 8,192 bytes, in words.
pub fn over_quota(policy: &str) -> Option<String> {
    let statements = Document::parse(Some(policy))?.statements.len();
    (statements > MAX_STATEMENTS || policy.len() > MAX_BYTES)
        .then(|| format!("{statements} statements in {} bytes", policy.len()))
}

/// Returns the policy without `topic_arn` in fanferro's statements: `None` when they do not list it
/// (or it is not a JSON object), an empty string when no statement is left (which removes the
/// policy: SQS rejects one without statements).
pub fn without_topic_permission(policy: &str, queue_arn: &str, topic_arn: &str) -> Option<String> {
    let mut document = Document::parse(Some(policy))?;
    if !document.topics(queue_arn).iter().any(|topic| topic == topic_arn) {
        return None;
    }
    document.remove_topics(queue_arn, |topic| topic == topic_arn);
    Some(document.into_text())
}

/// The topics that statements of `policy` name which have an id of fanferro's but are not as it
/// writes them: somebody changed those.
pub fn topics_of_changed_statements(policy: &str, queue_arn: &str) -> Vec<String> {
    Document::parse(Some(policy)).map(|document| document.topics_of_changed_statements(queue_arn)).unwrap_or_default()
}

/// Everything fanferro's statements in the policy of `queue_arn` list.
pub fn listed_topics(policy: &str, queue_arn: &str) -> Vec<String> {
    Document::parse(Some(policy)).map(|document| document.topics(queue_arn)).unwrap_or_default()
}

/// The topics that fanferro's statements in the policy of `queue_arn` allow: what they list, but for
/// a pattern somebody added to the list, which is no topic that could be looked up.
pub fn managed_topics(policy: &str, queue_arn: &str) -> Vec<String> {
    listed_topics(policy, queue_arn).into_iter().filter(|topic| is_plain_topic_arn(topic)).collect()
}

/// What a report says when writing fanferro's list of topics merged the statements for each topic
/// that `read` had; `None` when it had none. Those of topics that this client's `last` write listed do
/// not count: that merged them, and the read is older.
pub fn merge_action(read: Option<&str>, last: Option<&[String]>, queue_arn: &str) -> Option<String> {
    let document = Document::parse(read)?;
    let count = document
        .statements
        .iter()
        .filter(|statement| !statement_sid(statement).is_some_and(is_topics_sid))
        .filter_map(|statement| topics_of(statement, queue_arn))
        .filter(|topics| !last.is_some_and(|last| topics.iter().all(|topic| last.contains(topic))))
        .count();
    let statements = if count == 1 { "statement" } else { "statements" };
    (count > 0).then(|| {
        format!("merged {count} single-topic {statements} in the policy of {queue_arn} into its list of topics")
    })
}

/// Refuses a policy that exceeds SQS's quotas before it is written, saying what to change: SQS
/// would refuse it. SQS decides when the queue's policy as `read` exceeds them too, since it took that
/// one, and when no topic of fanferro's is in it, since the policy is the application's then.
/// `added` is the topic the write is for, if it adds one.
pub fn check_quota(policy: &str, read: Option<&str>, queue_arn: &str, added: Option<&str>) -> Result<()> {
    match over_quota(policy) {
        Some(size) if read.and_then(over_quota).is_none() && !listed_topics(policy, queue_arn).is_empty() => {
            Err(Error::validation(format!(
                "{}{}",
                quota_note(policy, &size, queue_arn),
                remembered_note(policy, read, queue_arn, added)
            )))
        }
        _ => Ok(()),
    }
}

/// What to add when a `policy` that does not fit holds topics that are not in the `read` it was made
/// from, but for the one to be `added`: those of this client's last write.
fn remembered_note(policy: &str, read: Option<&str>, queue_arn: &str, added: Option<&str>) -> String {
    let known = read.map(|read| listed_topics(read, queue_arn)).unwrap_or_default();
    let remembered = listed_topics(policy, queue_arn)
        .iter()
        .filter(|topic| !known.contains(topic) && Some(topic.as_str()) != added)
        .count();
    if remembered == 0 {
        return String::new();
    }
    format!(
        ". {remembered} of the topics are not in the policy as SQS returned it, but this client wrote them in the last \
         two minutes: if another process has removed them since, try again two minutes from now"
    )
}

/// What to change about a `policy` of `size` that exceeds SQS's quotas.
pub fn quota_note(policy: &str, size: &str, queue_arn: &str) -> String {
    let topics = listed_topics(policy, queue_arn).len();
    format!(
        "the policy of {queue_arn} would have {size} (fanferro lists {topics} topics in one of them), and SQS allows \
         {MAX_STATEMENTS} statements and 8,192 bytes, so it was not written: allow the topics together in a statement of \
         the queue's own policy (an ArnLike condition with an aws:SourceArn pattern, or the topics' aws:SourceAccount), \
         and fanferro lists only those it does not allow; prune_topic_permissions() on the queue removes topics that no \
         longer deliver to it"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const QUEUE: &str = "arn:aws:sqs:us-east-1:111111111111:orders";
    const TOPIC: &str = "arn:aws:sns:us-east-1:111111111111:events";

    #[test]
    fn a_policy_read_in_another_order_is_the_one_written() {
        // Without an id, a statement is known by its content alone.
        let statement = |actions: [&str; 2]| json!({"Effect": "Allow", "Principal": "*", "Action": actions});
        let policy = |statements: &[Value]| json!({"Statement": statements}).to_string();
        let deny = json!({"Effect": "Deny", "Principal": "*", "Action": "sqs:DeleteQueue"});
        let written = policy(&[statement(["a", "b"]), deny.clone()]);
        let read = policy(&[deny, statement(["b", "a"])]);
        let spec = SpecStatements::after_write(None, None, &written);
        assert!(spec.keeps_those_of(&read));
        assert_eq!(with_recent_writes(Some(&read), QUEUE, Some(&spec), &[], &[]), None);
        assert!(same_but_for_grouping(&written, &read, QUEUE));
    }

    #[test]
    fn adds_statement_to_empty_policy() {
        let policy = with_topic_permission(None, QUEUE, TOPIC).unwrap().unwrap();
        let document: Value = serde_json::from_str(&policy).unwrap();
        assert!(allows_topic(&document, QUEUE, TOPIC));
        assert!(!allows_topic(&document, QUEUE, "arn:aws:sns:us-east-1:111111111111:other"));
        // Idempotent.
        assert!(with_topic_permission(Some(&policy), QUEUE, TOPIC).unwrap().is_none());
    }

    #[test]
    fn keeps_existing_statements() {
        let existing = r#"{"Version":"2012-10-17","Statement":{"Sid":"other","Effect":"Allow","Principal":{"AWS":"arn:aws:iam::1:root"},"Action":"sqs:*","Resource":"*"}}"#;
        let policy = with_topic_permission(Some(existing), QUEUE, TOPIC).unwrap().unwrap();
        let document: Value = serde_json::from_str(&policy).unwrap();
        assert_eq!(document["Statement"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn recognises_equivalent_permissions() {
        let wildcard = serde_json::json!({"Statement": [{
            "Effect": "Allow", "Principal": "*", "Action": ["sqs:SendMessage"], "Resource": "arn:aws:sqs:*:111111111111:*",
            "Condition": {"ArnLike": {"aws:SourceArn": "arn:aws:sns:us-east-1:111111111111:*"}}
        }]});
        assert!(allows_topic(&wildcard, QUEUE, TOPIC));
        let deny =
            serde_json::json!({"Statement": [{"Effect": "Deny", "Principal": "*", "Action": "sqs:SendMessage"}]});
        assert!(!allows_topic(&deny, QUEUE, TOPIC));
    }

    #[test]
    fn conditions_on_the_source_account_and_negations_are_evaluated() {
        let partner = "arn:aws:sns:us-east-1:222222222222:partner-orders";
        let with = |condition: Value| {
            serde_json::json!({"Statement": [{
                "Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"}, "Action": "sqs:SendMessage",
                "Resource": QUEUE, "Condition": condition
            }]})
        };
        let own_account = with(serde_json::json!({"StringEquals": {"aws:SourceAccount": "111111111111"}}));
        assert!(allows_topic(&own_account, QUEUE, TOPIC));
        assert!(!allows_topic(&own_account, QUEUE, partner), "a topic of another account is not allowed");
        let all_but_events = with(serde_json::json!({"ArnNotEquals": {"aws:SourceArn": TOPIC}}));
        assert!(!allows_topic(&all_but_events, QUEUE, TOPIC));
        assert!(allows_topic(&all_but_events, QUEUE, partner));
        let not_like = with(serde_json::json!({"ArnNotLike": {"aws:SourceArn": "arn:aws:sns:*:111111111111:*"}}));
        assert!(!allows_topic(&not_like, QUEUE, TOPIC));
        assert!(allows_topic(&not_like, QUEUE, partner));
        let if_exists = with(serde_json::json!({"ArnEqualsIfExists": {"aws:SourceArn": TOPIC}}));
        assert!(allows_topic(&if_exists, QUEUE, TOPIC));
        // A condition that cannot be evaluated here does not count as allowing the topic: the
        // statement fanferro adds instead is harmless.
        let organization = with(serde_json::json!({"StringEquals": {"aws:SourceOrgID": "o-1234567890"}}));
        assert!(!allows_topic(&organization, QUEUE, TOPIC));
        let unknown_operator = with(serde_json::json!({"ForAnyValue:StringEquals": {"aws:SourceArn": [TOPIC]}}));
        assert!(!allows_topic(&unknown_operator, QUEUE, TOPIC));
        let added = with_topic_permission(Some(&own_account.to_string()), QUEUE, partner).unwrap().unwrap();
        assert!(allows_topic(&serde_json::from_str(&added).unwrap(), QUEUE, partner));
    }

    #[test]
    fn arn_conditions_compare_component_by_component() {
        for (operator, pattern, allowed) in [
            // Both operators take wildcards: a statement counted as missing would be added again
            // and again, one counted as present though it does not match would lose messages.
            ("ArnEquals", "arn:aws:sns:*:111111111111:ev*", true),
            ("ArnLike", "arn:aws:sns:us-east-1:111111111111:*", true),
            ("ArnLike", "arn:aws:sns:*", false),
            ("ArnLike", "arn:aws:sns:*:events", false),
            ("StringLike", "arn:aws:sns:*:events", true),
            ("StringEquals", "arn:aws:sns:*:111111111111:events", false),
            ("ArnNotEquals", "arn:aws:sns:*:111111111111:*", false),
            ("ArnNotLike", "arn:aws:sns:*:222222222222:*", true),
        ] {
            let policy = json!({"Statement": [{
                "Effect": "Allow", "Principal": "*", "Action": "sqs:SendMessage", "Resource": QUEUE,
                "Condition": {operator: {"aws:SourceArn": pattern}}
            }]});
            assert_eq!(allows_topic(&policy, QUEUE, TOPIC), allowed, "{operator} {pattern}");
        }
        // SNS documents aws:SourceArn and aws:SourceAccount for its deliveries, not this one.
        let owner = json!({"Statement": [{
            "Effect": "Allow", "Principal": "*", "Action": "sqs:SendMessage", "Resource": QUEUE,
            "Condition": {"StringEquals": {"aws:SourceOwner": "111111111111"}}
        }]});
        assert!(!allows_topic(&owner, QUEUE, TOPIC));
    }

    #[test]
    fn statements_that_leave_the_topic_or_queue_out_do_not_count() {
        // These were taken to allow the topic, whose messages SNS then dropped.
        let statement = |part: &str, value: Value| {
            let mut statement = json!({"Effect": "Allow", "Principal": "*", "Action": "sqs:SendMessage"});
            statement[part] = value;
            if part != "NotResource" {
                statement["Resource"] = QUEUE.into();
            }
            json!({"Statement": [statement]})
        };
        for policy in [
            statement("NotResource", json!([QUEUE])),
            statement("Condition", json!({"StringNotEquals": {"aws:SourceAccount": 111_111_111_111_u64}})),
            statement("Condition", json!({"ArnLike": {"aws:SourceAccount": "*"}})),
            statement("Condition", json!({"ArnNotEquals": {"aws:SourceAccount": "111111111111"}})),
        ] {
            assert!(!allows_topic(&policy, QUEUE, TOPIC), "{policy}");
            let written = with_topic_permission(Some(&policy.to_string()), QUEUE, TOPIC).unwrap().unwrap();
            assert!(allows_topic(&serde_json::from_str(&written).unwrap(), QUEUE, TOPIC), "{written}");
        }
    }

    #[test]
    fn glob() {
        assert!(glob_match("arn:*:x", "arn:aws:x"));
        assert!(glob_match("a?c", "abc"));
        assert!(!glob_match("a*d", "abc"));
        assert!(glob_match("*", ""));
    }

    #[test]
    fn managed_statements_are_kept_in_desired_policies() {
        let desired = r#"{"Version":"2012-10-17","Statement":{"Sid":"other","Effect":"Allow","Principal":"*","Action":"sqs:ReceiveMessage","Resource":"*"}}"#;
        let actual = with_topic_permission(Some(desired), QUEUE, TOPIC).unwrap().unwrap();
        let merged = with_managed_statements(desired, &actual, QUEUE).unwrap();
        let document: Value = serde_json::from_str(&merged).unwrap();
        assert!(allows_topic(&document, QUEUE, TOPIC));
        assert_eq!(document["Statement"].as_array().unwrap().len(), 2);
        // Nothing to add: the desired policy has the statement already, or the queue has none.
        assert!(with_managed_statements(&merged, &actual, QUEUE).is_none());
        assert!(with_managed_statements(desired, desired, QUEUE).is_none());
        assert!(with_managed_statements("not json", &actual, QUEUE).is_none());
    }

    #[test]
    fn invalid_policy_is_rejected() {
        assert!(with_topic_permission(Some("not json"), QUEUE, TOPIC).is_err());
    }

    #[test]
    fn topics_are_revoked_from_fanferros_statements_only() {
        const OTHER: &str = "arn:aws:sns:us-east-1:111111111111:other";
        let own = r#"{"Sid":"mine","Effect":"Allow","Principal":"*","Action":"sqs:ReceiveMessage","Resource":"*"}"#;
        let policy =
            with_topic_permission(Some(&format!(r#"{{"Statement":[{own}]}}"#)), QUEUE, TOPIC).unwrap().unwrap();
        let policy = with_topic_permission(Some(&policy), QUEUE, OTHER).unwrap().unwrap();
        assert_eq!(managed_topics(&policy, QUEUE), [TOPIC, OTHER]);

        let revoked = without_topic_permission(&policy, QUEUE, TOPIC).unwrap();
        assert_eq!(managed_topics(&revoked, QUEUE), [OTHER]);
        assert!(revoked.contains(r#""Sid":"mine""#), "other statements are kept: {revoked}");
        assert_eq!(without_topic_permission(&revoked, QUEUE, TOPIC), None, "nothing left to revoke");
        let revoked = without_topic_permission(&revoked, QUEUE, OTHER).unwrap();
        assert!(managed_topics(&revoked, QUEUE).is_empty());
        assert_eq!(serde_json::from_str::<Value>(&revoked).unwrap()["Statement"].as_array().unwrap().len(), 1);

        // The last statement goes with the policy: SQS rejects one without statements.
        let only = with_topic_permission(None, QUEUE, TOPIC).unwrap().unwrap();
        assert_eq!(without_topic_permission(&only, QUEUE, TOPIC).as_deref(), Some(""));
        // A statement of the application that allows the topic is not fanferro's to revoke.
        let theirs = format!(
            r#"{{"Statement":{{"Sid":"x","Effect":"Allow","Principal":{{"Service":"sns.amazonaws.com"}},"Action":"sqs:SendMessage","Condition":{{"ArnEquals":{{"aws:SourceArn":"{TOPIC}"}}}}}}}}"#
        );
        assert!(managed_topics(&theirs, QUEUE).is_empty());
        assert_eq!(without_topic_permission(&theirs, QUEUE, TOPIC), None);
        assert_eq!(without_topic_permission("not json", QUEUE, TOPIC), None);
    }

    #[test]
    fn recent_writes_are_merged_into_stale_reads() {
        const OTHER: &str = "arn:aws:sns:us-east-1:111111111111:other";
        let granted = TOPIC;
        let parse = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        // A read from before the grant: the statement is added back, to no policy or to one.
        let merged = parse(&with_recent_writes(None, QUEUE, None, &[granted], &[]).unwrap());
        assert!(allows_topic(&merged, QUEUE, TOPIC));
        let theirs = r#"{"Version":"2012-10-17","Statement":{"Sid":"theirs","Effect":"Allow","Principal":"*","Action":"sqs:ReceiveMessage","Resource":"*"}}"#;
        let merged = with_recent_writes(Some(theirs), QUEUE, None, &[granted], &[]).unwrap();
        assert!(allows_topic(&parse(&merged), QUEUE, TOPIC) && merged.contains("theirs"), "{merged}");
        // A read that shows the writes, or nothing written: nothing to merge.
        assert_eq!(with_recent_writes(Some(&merged), QUEUE, None, &[granted], &[]), None);
        assert_eq!(with_recent_writes(Some(theirs), QUEUE, None, &[], &[]), None);
        assert_eq!(with_recent_writes(None, QUEUE, None, &[], &[]), None);
        assert_eq!(with_recent_writes(Some("not json"), QUEUE, None, &[granted], &[]), None);
        // Statements removed recently are left out.
        let both = with_topic_permission(Some(&merged), QUEUE, OTHER).unwrap().unwrap();
        let merged = parse(&with_recent_writes(Some(&both), QUEUE, None, &[], &[OTHER]).unwrap());
        assert!(!allows_topic(&merged, QUEUE, OTHER) && allows_topic(&merged, QUEUE, TOPIC));
    }

    #[test]
    fn spec_policies_replace_only_what_they_wrote() {
        let parse = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        let statement = |sid: &str, action: &str| {
            format!(
                r#"{{"Sid":"{sid}","Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::1:root"}},"Action":"{action}","Resource":"*"}}"#
            )
        };
        let policy =
            |statements: &[String]| format!(r#"{{"Version":"2012-10-17","Statement":[{}]}}"#, statements.join(","));
        let old = policy(&[statement("auditor", "sqs:GetQueueAttributes"), statement("legacy", "sqs:ListQueues")]);
        let new = policy(&[statement("auditor", "sqs:*")]);
        let first = SpecStatements::after_write(None, None, &old);
        let spec = SpecStatements::after_write(Some(&first), Some(&old), &new);
        assert_eq!(spec.kept.len(), 1);
        assert_eq!(spec.removed.len(), 2);

        // A stale read with the old statements, a topic's permission and another tool's statement.
        let tool = statement("tool", "sqs:SendMessage");
        let read = with_topic_permission(
            Some(&policy(&[
                statement("auditor", "sqs:GetQueueAttributes"),
                statement("legacy", "sqs:ListQueues"),
                tool.clone(),
            ])),
            QUEUE,
            TOPIC,
        )
        .unwrap()
        .unwrap();
        let merged = parse(&with_recent_writes(Some(&read), QUEUE, Some(&spec), &[], &[]).unwrap());
        let text = merged.to_string();
        assert!(text.contains("sqs:*") && !text.contains("GetQueueAttributes") && !text.contains("legacy"), "{text}");
        assert!(text.contains(r#""Sid":"tool""#), "another tool's statement stays: {text}");
        assert!(allows_topic(&merged, QUEUE, TOPIC));
        // A fresh read: the spec's statements are there, and so is the other tool's: nothing to do.
        let fresh = with_topic_permission(Some(&policy(&[statement("auditor", "sqs:*"), tool])), QUEUE, TOPIC)
            .unwrap()
            .unwrap();
        assert_eq!(with_recent_writes(Some(&fresh), QUEUE, Some(&spec), &[], &[]), None);
        // No policy read at all: the spec's.
        let merged = with_recent_writes(None, QUEUE, Some(&spec), &[], &[]).unwrap();
        assert!(merged.contains("sqs:*"), "{merged}");
    }

    /// Statements a queue's policy may hold: fanferro's in both forms, those that only look like
    /// them, and other people's.
    fn statements() -> impl proptest::strategy::Strategy<Value = Vec<Value>> {
        use proptest::prelude::*;
        let topic = (0..5_usize).prop_map(topic).boxed();
        let list = (proptest::sample::select(vec!["", "-2", "-3"]), proptest::collection::vec(topic.clone(), 0..5))
            .prop_map(|(suffix, topics)| statement_for(&format!("{TOPICS_SID}{suffix}"), QUEUE, &json!(topics)))
            .boxed();
        let single = topic.clone().prop_map(|topic| single_topic_statement(QUEUE, &topic)).boxed();
        let edits = proptest::sample::select(vec![
            ("Effect", json!("Deny")),
            ("Resource", json!("*")),
            ("Action", json!(["sqs:SendMessage", "sqs:GetQueueUrl"])),
            ("Principal", json!("*")),
            ("Sid", json!("fanferro-sns-by-hand")),
            ("Condition", json!({"ArnLike": {"aws:SourceArn": "arn:aws:sns:*:*:events-1"}})),
        ]);
        let edited = (prop_oneof![list.clone(), single.clone()], edits)
            .prop_map(|(mut statement, (key, value))| {
                statement[key] = value;
                statement
            })
            .boxed();
        proptest::collection::vec(prop_oneof![list, single, edited], 0..7).prop_map(|statements| {
            // Ids are unique in a policy.
            let mut known = std::collections::HashSet::new();
            statements.into_iter().filter(|statement| known.insert(statement["Sid"].to_string())).collect()
        })
    }

    fn topic(index: usize) -> String {
        format!("arn:aws:sns:us-east-1:111111111111:events-{index}")
    }

    proptest::proptest! {
        #[test]
        fn writes_change_nothing_but_the_topic_they_are_about(statements in statements(), about in 0..5_usize) {
            use proptest::{prop_assert, prop_assert_eq};
            let others = |policy: &str| -> Vec<Value> {
                let document = Document::parse(Some(policy)).unwrap();
                document.statements.into_iter().filter(|statement| topics_of(statement, QUEUE).is_none()).collect()
            };
            let allowed = |policy: &str| -> Vec<bool> {
                (0..5).map(|index| policy_allows(policy, QUEUE, &topic(index))).collect()
            };
            let listed = |policy: &str| -> std::collections::BTreeSet<String> {
                listed_topics(policy, QUEUE).into_iter().collect()
            };
            let policy = if statements.is_empty() { String::new() } else { json!({"Statement": statements}).to_string() };
            let written = for_writing(&policy, QUEUE);
            prop_assert_eq!(others(&written), others(&policy));
            prop_assert_eq!(allowed(&written), allowed(&policy));
            prop_assert_eq!(listed(&written), listed(&policy));
            prop_assert!(Document::parse(Some(&written)).unwrap().statements.len() <= others(&policy).len() + 1);
            prop_assert!(same_but_for_grouping(&written, &policy, QUEUE) || policy.is_empty() || written.is_empty());

            let about = topic(about);
            let granted = with_topic_permission(Some(&policy), QUEUE, &about).unwrap();
            let granted = granted.map_or_else(|| policy.clone(), |granted| for_writing(&granted, QUEUE));
            prop_assert!(policy_allows(&granted, QUEUE, &about));
            prop_assert_eq!(others(&granted), others(&policy));
            for (index, before) in allowed(&policy).into_iter().enumerate() {
                prop_assert!(!before || allowed(&granted)[index], "{} lost", topic(index));
            }

            let revoked = without_topic_permission(&granted, QUEUE, &about);
            let revoked = revoked.map_or_else(|| granted.clone(), |revoked| for_writing(&revoked, QUEUE));
            prop_assert_eq!(others(&revoked), others(&policy));
            let mut left = listed(&granted);
            left.remove(&about);
            prop_assert_eq!(listed(&revoked), left);
        }
    }
}
