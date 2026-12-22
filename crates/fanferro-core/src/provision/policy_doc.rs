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
    match resource {
        None => true,
        Some(resource) => as_list(resource).iter().any(|r| r.as_str().is_some_and(|r| glob_match(r, queue_arn))),
    }
}

/// Whether a statement's `Condition` lets SNS deliveries of `topic_arn` through. Conditions on the
/// topic (`aws:SourceArn`) and its account (`aws:SourceAccount`, `aws:SourceOwner`) are evaluated;
/// any other one is not known to hold, so the statement does not count: the statement fanferro
/// adds instead is harmless, while counting a statement that does not allow the topic would make
/// SNS drop its messages.
fn condition_allows(condition: Option<&Value>, topic_arn: &str) -> bool {
    let Some(Value::Object(operators)) = condition else { return true };
    let account = topic_arn.split(':').nth(4).unwrap_or_default();
    operators.iter().all(|(operator, clauses)| {
        let Value::Object(clauses) = clauses else { return false };
        // SNS deliveries always carry these keys, so `...IfExists` is the operator itself.
        let (negated, wildcard) = match operator.strip_suffix("IfExists").unwrap_or(operator) {
            "ArnEquals" | "StringEquals" => (false, false),
            "ArnLike" | "StringLike" => (false, true),
            "ArnNotEquals" | "StringNotEquals" => (true, false),
            "ArnNotLike" | "StringNotLike" => (true, true),
            _ => return false,
        };
        clauses.iter().all(|(key, values)| {
            let actual = match key.to_ascii_lowercase().as_str() {
                "aws:sourcearn" => topic_arn,
                "aws:sourceaccount" | "aws:sourceowner" => account,
                _ => return false,
            };
            let matched = as_list(values)
                .iter()
                .any(|v| v.as_str().is_some_and(|v| if wildcard { glob_match(v, actual) } else { v == actual }));
            matched != negated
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

/// Removes the statements with the id `sid` from a policy document.
pub fn remove_statement(policy: &mut Value, sid: &str) {
    let Some(object) = policy.as_object_mut() else { return };
    let Some(statements) = object.get("Statement") else { return };
    let kept: Vec<Value> =
        as_list(statements).into_iter().filter(|statement| statement_sid(statement) != Some(sid)).cloned().collect();
    object.insert("Statement".into(), Value::Array(kept));
}

/// The policy `read` from SQS with what this client wrote to it recently (see
/// `provision::recent_writes`): `written`, the policy the queue's spec set, in place of the
/// statements that are not fanferro's (fanferro's statements of both are kept), without the
/// statements whose ids are `removed`, then with each of `added` (statements fanferro added) that
/// it lacks. `None` when that changes nothing, or when `read` is not a JSON object.
pub fn with_recent_writes(
    read: Option<&str>,
    written: Option<&Value>,
    added: &[&Value],
    removed: &[&str],
) -> Option<String> {
    let read = match read.map(str::trim).filter(|text| !text.is_empty()) {
        Some(text) => Some(serde_json::from_str::<Value>(text).ok().filter(Value::is_object)?),
        None => None,
    };
    let mut document = match (written, &read) {
        (Some(written), _) => {
            let mut document = written.clone();
            let mut statements: Vec<Value> =
                document.get("Statement").map(as_list).unwrap_or_default().into_iter().cloned().collect();
            let theirs = read.as_ref().and_then(|read| read.get("Statement")).map(as_list).unwrap_or_default();
            for statement in theirs {
                let managed = statement_sid(statement).is_some_and(|sid| sid.starts_with(MANAGED_SID_PREFIX));
                if managed && !statements.iter().any(|existing| statement_sid(existing) == statement_sid(statement)) {
                    statements.push(statement.clone());
                }
            }
            document.as_object_mut()?.insert("Statement".into(), Value::Array(statements));
            document
        }
        (None, Some(read)) => read.clone(),
        (None, None) => json!({"Version": "2012-10-17", "Statement": []}),
    };
    let object = document.as_object_mut()?;
    let mut statements: Vec<Value> =
        object.get("Statement").map(as_list).unwrap_or_default().into_iter().cloned().collect();
    let before = statements.len();
    statements.retain(|statement| statement_sid(statement).is_none_or(|sid| !removed.contains(&sid)));
    let stripped = statements.len() != before;
    let before = statements.len();
    for statement in added {
        if !statements.iter().any(|existing| statement_sid(existing) == statement_sid(statement)) {
            statements.push((*statement).clone());
        }
    }
    if stripped || statements.len() != before || written.is_some() {
        object.insert("Statement".into(), Value::Array(statements));
    }
    let empty = object.get("Statement").map(as_list).is_none_or(|statements| statements.is_empty());
    match &read {
        Some(read) if *read == document => None,
        None if empty => None,
        _ => Some(document.to_string()),
    }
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
        let other = topic_statement(QUEUE, OTHER);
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

        // The spec's own policy as written replaces what is not fanferro's, fanferro's statements
        // of the read stay.
        let read = with_topic_permission(Some(theirs), QUEUE, OTHER).unwrap().unwrap();
        let written = parse(&theirs.replace("sqs:ReceiveMessage", "sqs:GetQueueAttributes"));
        let merged = parse(&with_recent_writes(Some(&read), Some(&written), &[&granted], &[]).unwrap());
        assert!(allows_topic(&merged, QUEUE, TOPIC) && allows_topic(&merged, QUEUE, OTHER), "{merged}");
        assert!(
            merged.to_string().contains("sqs:GetQueueAttributes") && !merged.to_string().contains("ReceiveMessage")
        );
        assert_eq!(merged["Statement"].as_array().unwrap().len(), 3);
        // ...and those it was written with, which a read from before it lacks.
        let mut written = parse(&with_topic_permission(Some(&written.to_string()), QUEUE, OTHER).unwrap().unwrap());
        let merged = parse(&with_recent_writes(Some(theirs), Some(&written), &[], &[]).unwrap());
        assert!(allows_topic(&merged, QUEUE, OTHER) && !allows_topic(&merged, QUEUE, TOPIC));
        assert!(with_recent_writes(Some(&written.to_string()), Some(&written), &[&other], &[]).is_none());
        // Statements removed recently are left out, from the read and from the spec's policy.
        let read = with_topic_permission(Some(&written.to_string()), QUEUE, TOPIC).unwrap().unwrap();
        let sid = statement_id(OTHER);
        let merged = parse(&with_recent_writes(Some(&read), None, &[], &[&sid]).unwrap());
        assert!(!allows_topic(&merged, QUEUE, OTHER) && allows_topic(&merged, QUEUE, TOPIC));
        let merged = parse(&with_recent_writes(Some(theirs), Some(&written), &[], &[&sid]).unwrap());
        assert!(!allows_topic(&merged, QUEUE, OTHER));
        remove_statement(&mut written, &statement_id(OTHER));
        assert!(!allows_topic(&written, QUEUE, OTHER));
        assert_eq!(written["Statement"].as_array().unwrap().len(), 1);
    }
}
