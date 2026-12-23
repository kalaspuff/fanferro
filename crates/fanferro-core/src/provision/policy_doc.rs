//! Queue access policies that let SNS topics deliver to SQS queues.

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::error::{Error, Result};

/// Prefix of the ids of the statements fanferro adds for SNS subscriptions.
const MANAGED_SID_PREFIX: &str = "fanferro-sns-";

/// The statement id fanferro uses for the permission of `topic_arn`.
pub fn statement_id(topic_arn: &str) -> String {
    format!("{MANAGED_SID_PREFIX}{}", &hex::encode(Sha256::digest(topic_arn.as_bytes()))[..16])
}

fn statement_sid(statement: &Value) -> Option<&str> {
    statement.get("Sid").and_then(Value::as_str)
}

/// The policy `desired` (from a queue spec) plus the statements fanferro added to the queue's
/// `actual` policy for SNS subscriptions, so that provisioning the queue does not revoke them (SNS
/// drops messages a queue policy rejects). `None` when there is nothing to add, or when either
/// policy is not a JSON object.
pub fn with_managed_statements(desired: &str, actual: &str) -> Option<String> {
    let mut document = serde_json::from_str::<Value>(desired).ok()?;
    let actual = serde_json::from_str::<Value>(actual).ok()?;
    let object = document.as_object_mut()?;
    let mut statements: Vec<Value> =
        object.get("Statement").map(as_list).unwrap_or_default().into_iter().cloned().collect();
    let managed: Vec<Value> = actual
        .get("Statement")
        .map(as_list)
        .unwrap_or_default()
        .into_iter()
        .filter(|statement| {
            statement_sid(statement).is_some_and(|sid| {
                sid.starts_with(MANAGED_SID_PREFIX)
                    && !statements.iter().any(|existing| statement_sid(existing) == Some(sid))
            })
        })
        .cloned()
        .collect();
    if managed.is_empty() {
        return None;
    }
    statements.extend(managed);
    object.insert("Statement".into(), Value::Array(statements));
    Some(document.to_string())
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
    policy.get("Statement").map(as_list).unwrap_or_default().into_iter().any(|statement| {
        statement.get("Effect").and_then(Value::as_str) == Some("Allow")
            && principal_allows_sns(statement.get("Principal"))
            && action_allows_send(statement.get("Action"))
            && resource_matches(statement.get("Resource"), queue_arn)
            && condition_allows(statement.get("Condition"), topic_arn)
    })
}

/// The statement fanferro adds to the policy of `queue_arn` to let `topic_arn` send to it.
pub fn topic_statement(queue_arn: &str, topic_arn: &str) -> Value {
    json!({
        "Sid": statement_id(topic_arn),
        "Effect": "Allow",
        "Principal": {"Service": "sns.amazonaws.com"},
        "Action": "sqs:SendMessage",
        "Resource": queue_arn,
        "Condition": {"ArnEquals": {"aws:SourceArn": topic_arn}},
    })
}

/// The id (`Sid`) of a statement, if it has one.
pub fn sid_of(statement: &Value) -> Option<&str> {
    statement_sid(statement)
}

/// What this client's writes of a queue spec's `policy` set in the statements that are not
/// fanferro's: the spec's statements, and those its writes removed (see `recent_writes`).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SpecStatements {
    /// The statements of the spec's policy, as written.
    pub kept: Vec<Value>,
    /// Statements the writes removed (that the spec's policy does not have), as compared
    /// (`canonical_json`).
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
    /// After a write of `after` over `before` (the policy as this client knew it), following the
    /// writes of `earlier` (if any, still propagating).
    pub fn after_write(earlier: Option<&Self>, before: Option<&str>, after: &str) -> Self {
        let kept = foreign_statements(Some(after));
        let compared: Vec<Value> = kept.iter().map(super::drift::canonical_json).collect();
        let mut removed: Vec<Value> = earlier.map(|earlier| earlier.removed.clone()).unwrap_or_default();
        for statement in foreign_statements(before).iter().map(super::drift::canonical_json) {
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
/// spec's own (in place of those of the same `Sid`) when `spec` is given, without fanferro's
/// statements whose ids are `removed`, and with each of `added` (fanferro's statements) that it
/// lacks. Other statements are kept as read. `None` when that changes nothing, or when `read` is
/// not a JSON object.
pub fn with_recent_writes(
    read: Option<&str>,
    spec: Option<&SpecStatements>,
    added: &[&Value],
    removed: &[&str],
) -> Option<String> {
    let read = match read.map(str::trim).filter(|text| !text.is_empty()) {
        Some(text) => Some(serde_json::from_str::<Value>(text).ok().filter(Value::is_object)?),
        None => None,
    };
    let mut document = read.clone().unwrap_or_else(|| json!({"Version": "2012-10-17", "Statement": []}));
    let object = document.as_object_mut()?;
    let mut statements: Vec<Value> =
        object.get("Statement").map(as_list).unwrap_or_default().into_iter().cloned().collect();
    let original = statements.clone();
    if let Some(spec) = spec {
        let kept: Vec<Value> = spec.kept.iter().map(super::drift::canonical_json).collect();
        // The spec's statements replace those of the same id; what its writes removed goes.
        statements.retain(|statement| {
            is_managed(statement) || {
                let canonical = super::drift::canonical_json(statement);
                !spec.removed.contains(&canonical)
                    && (kept.contains(&canonical)
                        || statement_sid(statement)
                            .is_none_or(|sid| !spec.kept.iter().any(|kept| statement_sid(kept) == Some(sid))))
            }
        });
        for (statement, canonical) in spec.kept.iter().zip(&kept) {
            if !statements.iter().any(|existing| super::drift::canonical_json(existing) == *canonical) {
                statements.push(statement.clone());
            }
        }
    }
    statements.retain(|statement| statement_sid(statement).is_none_or(|sid| !removed.contains(&sid)));
    for statement in added {
        if !statements.iter().any(|existing| statement_sid(existing) == statement_sid(statement)) {
            statements.push((*statement).clone());
        }
    }
    if statements == original {
        return None;
    }
    if statements.is_empty() && read.is_none() {
        return None;
    }
    object.insert("Statement".into(), Value::Array(statements));
    Some(document.to_string())
}

/// Returns the policy with a statement allowing `topic_arn`, or `None` if it already allows it.
pub fn with_topic_permission(policy: Option<&str>, queue_arn: &str, topic_arn: &str) -> Result<Option<String>> {
    let mut document = match policy.map(str::trim).filter(|p| !p.is_empty()) {
        Some(text) => serde_json::from_str::<Value>(text)
            .map_err(|err| Error::validation(format!("queue policy is not valid JSON: {err}")))?,
        None => json!({"Version": "2012-10-17", "Statement": []}),
    };
    if allows_topic(&document, queue_arn, topic_arn) {
        return Ok(None);
    }
    let sid = statement_id(topic_arn);
    let statement = topic_statement(queue_arn, topic_arn);
    let object = document.as_object_mut().ok_or_else(|| Error::validation("queue policy must be a JSON object"))?;
    object.entry("Version").or_insert_with(|| json!("2012-10-17"));
    let mut statements: Vec<Value> =
        object.get("Statement").map(as_list).unwrap_or_default().into_iter().cloned().collect();
    statements.retain(|existing| statement_sid(existing) != Some(sid.as_str()));
    statements.push(statement);
    object.insert("Statement".into(), Value::Array(statements));
    Ok(Some(document.to_string()))
}

/// The size of a queue policy that exceeds
/// [SQS's quotas](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-policies.html)
/// of 20 statements and 8,192 bytes, in words.
pub fn over_quota(policy: &str) -> Option<String> {
    let document = serde_json::from_str::<Value>(policy).ok()?;
    let statements = document.get("Statement").map(as_list).unwrap_or_default().len();
    (statements > 20 || policy.len() > 8192).then(|| format!("{statements} statements in {} bytes", policy.len()))
}

/// Returns the policy without the statement fanferro added for `topic_arn` (by its id): `None`
/// when it has none (or is not a JSON object), an empty string when no statement is left (which
/// removes the policy: SQS rejects one without statements).
pub fn without_topic_permission(policy: &str, topic_arn: &str) -> Option<String> {
    let mut document = serde_json::from_str::<Value>(policy).ok()?;
    let object = document.as_object_mut()?;
    let sid = statement_id(topic_arn);
    let statements: Vec<&Value> = object.get("Statement").map(as_list).unwrap_or_default();
    if !statements.iter().any(|statement| statement_sid(statement) == Some(sid.as_str())) {
        return None;
    }
    let kept: Vec<Value> =
        statements.into_iter().filter(|statement| statement_sid(statement) != Some(sid.as_str())).cloned().collect();
    if kept.is_empty() {
        return Some(String::new());
    }
    object.insert("Statement".into(), Value::Array(kept));
    Some(document.to_string())
}

/// The topics whose statements fanferro added to `policy`: the `aws:SourceArn` of each statement
/// whose id is the one fanferro gives that topic's permission.
pub fn managed_topics(policy: &str) -> Vec<String> {
    let Ok(document) = serde_json::from_str::<Value>(policy) else { return Vec::new() };
    let mut topics: Vec<String> = document
        .get("Statement")
        .map(as_list)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|statement| {
            let sid = statement_sid(statement)?;
            let topic = statement.get("Condition")?.get("ArnEquals")?.get("aws:SourceArn")?.as_str()?;
            (sid.starts_with(MANAGED_SID_PREFIX) && sid == statement_id(topic)).then(|| topic.to_string())
        })
        .collect();
    topics.dedup();
    topics
}

#[cfg(test)]
mod tests {
    use super::*;

    const QUEUE: &str = "arn:aws:sqs:us-east-1:111111111111:orders";
    const TOPIC: &str = "arn:aws:sns:us-east-1:111111111111:events";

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
        let merged = with_managed_statements(desired, &actual).unwrap();
        let document: Value = serde_json::from_str(&merged).unwrap();
        assert!(allows_topic(&document, QUEUE, TOPIC));
        assert_eq!(document["Statement"].as_array().unwrap().len(), 2);
        // Nothing to add: the desired policy has the statement already, or the queue has none.
        assert!(with_managed_statements(&merged, &actual).is_none());
        assert!(with_managed_statements(desired, desired).is_none());
        assert!(with_managed_statements("not json", &actual).is_none());
    }

    #[test]
    fn invalid_policy_is_rejected() {
        assert!(with_topic_permission(Some("not json"), QUEUE, TOPIC).is_err());
    }

    #[test]
    fn topic_permissions_are_revoked_by_their_statement_id() {
        const OTHER: &str = "arn:aws:sns:us-east-1:111111111111:other";
        let own = r#"{"Sid":"mine","Effect":"Allow","Principal":"*","Action":"sqs:ReceiveMessage","Resource":"*"}"#;
        let policy =
            with_topic_permission(Some(&format!(r#"{{"Statement":[{own}]}}"#)), QUEUE, TOPIC).unwrap().unwrap();
        let policy = with_topic_permission(Some(&policy), QUEUE, OTHER).unwrap().unwrap();
        assert_eq!(managed_topics(&policy), [TOPIC, OTHER]);

        let revoked = without_topic_permission(&policy, TOPIC).unwrap();
        assert_eq!(managed_topics(&revoked), [OTHER]);
        assert!(revoked.contains(r#""Sid":"mine""#), "other statements are kept: {revoked}");
        assert_eq!(without_topic_permission(&revoked, TOPIC), None, "nothing left to revoke");
        let revoked = without_topic_permission(&revoked, OTHER).unwrap();
        assert!(managed_topics(&revoked).is_empty());
        assert_eq!(serde_json::from_str::<Value>(&revoked).unwrap()["Statement"].as_array().unwrap().len(), 1);

        // The last statement goes with the policy: SQS rejects one without statements.
        let only = with_topic_permission(None, QUEUE, TOPIC).unwrap().unwrap();
        assert_eq!(without_topic_permission(&only, TOPIC).as_deref(), Some(""));
        // A statement of the application that allows the topic is not fanferro's to revoke.
        let theirs = format!(
            r#"{{"Statement":{{"Sid":"x","Effect":"Allow","Principal":{{"Service":"sns.amazonaws.com"}},"Action":"sqs:SendMessage","Condition":{{"ArnEquals":{{"aws:SourceArn":"{TOPIC}"}}}}}}}}"#
        );
        assert!(managed_topics(&theirs).is_empty());
        assert_eq!(without_topic_permission(&theirs, TOPIC), None);
        assert_eq!(without_topic_permission("not json", TOPIC), None);
    }

    #[test]
    fn recent_writes_are_merged_into_stale_reads() {
        const OTHER: &str = "arn:aws:sns:us-east-1:111111111111:other";
        let granted = topic_statement(QUEUE, TOPIC);
        let parse = |text: &str| serde_json::from_str::<Value>(text).unwrap();
        // A read from before the grant: the statement is added back, to no policy or to one.
        let merged = parse(&with_recent_writes(None, None, &[&granted], &[]).unwrap());
        assert!(allows_topic(&merged, QUEUE, TOPIC));
        let theirs = r#"{"Version":"2012-10-17","Statement":{"Sid":"theirs","Effect":"Allow","Principal":"*","Action":"sqs:ReceiveMessage","Resource":"*"}}"#;
        let merged = with_recent_writes(Some(theirs), None, &[&granted], &[]).unwrap();
        assert!(allows_topic(&parse(&merged), QUEUE, TOPIC) && merged.contains("theirs"), "{merged}");
        // A read that shows the writes, or nothing written: nothing to merge.
        assert_eq!(with_recent_writes(Some(&merged), None, &[&granted], &[]), None);
        assert_eq!(with_recent_writes(Some(theirs), None, &[], &[]), None);
        assert_eq!(with_recent_writes(None, None, &[], &[]), None);
        assert_eq!(with_recent_writes(Some("not json"), None, &[&granted], &[]), None);
        // Statements removed recently are left out.
        let both = with_topic_permission(Some(&merged), QUEUE, OTHER).unwrap().unwrap();
        let sid = statement_id(OTHER);
        let merged = parse(&with_recent_writes(Some(&both), None, &[], &[&sid]).unwrap());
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
        let merged = parse(&with_recent_writes(Some(&read), Some(&spec), &[], &[]).unwrap());
        let text = merged.to_string();
        assert!(text.contains("sqs:*") && !text.contains("GetQueueAttributes") && !text.contains("legacy"), "{text}");
        assert!(text.contains(r#""Sid":"tool""#), "another tool's statement stays: {text}");
        assert!(allows_topic(&merged, QUEUE, TOPIC));
        // A fresh read: the spec's statements are there, and so is the other tool's: nothing to do.
        let fresh = with_topic_permission(Some(&policy(&[statement("auditor", "sqs:*"), tool])), QUEUE, TOPIC)
            .unwrap()
            .unwrap();
        assert_eq!(with_recent_writes(Some(&fresh), Some(&spec), &[], &[]), None);
        // No policy read at all: the spec's.
        let merged = with_recent_writes(None, Some(&spec), &[], &[]).unwrap();
        assert!(merged.contains("sqs:*"), "{merged}");
    }
}
