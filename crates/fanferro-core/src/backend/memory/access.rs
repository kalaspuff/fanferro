//! Access policies of the memory broker's queues and topics, evaluated as IAM documents it.
//!
//! The broker knows accounts, not the users and roles in them: what an account does with its own
//! queues and topics is not checked (its IAM policies decide that on AWS), while another account
//! and SNS itself need the `Allow` of the queue's or topic's policy, and no `Deny`.
//!
//! A policy is parsed when it is set and evaluated for every call that needs it. fanferro's own
//! reading of policies (`provision::policy_doc`) is separate on purpose: this one checks it.
//!
//! What cannot be known here is not guessed: a condition on a key the broker has no value for
//! (`aws:PrincipalOrgID`, `aws:SourceIp`, ...) is evaluated as IAM evaluates a key missing from the
//! request, and policy variables (`${...}`) are compared as they are written.

use std::borrow::Cow;

use serde_json::Value;

/// Who makes a request, as policies name them.
#[derive(Clone, Copy, Debug)]
pub(super) enum Caller<'a> {
    /// Someone in an account.
    Account(&'a str),
    /// SNS, delivering for the topic `source_arn` of the account `source_account`.
    Sns { source_arn: &'a str, source_account: &'a str },
}

/// The service principal of SNS.
const SNS_PRINCIPAL: &str = "sns.amazonaws.com";

/// A request to a queue or topic, as its policy sees it.
#[derive(Clone, Copy, Debug)]
pub(super) struct Request<'a> {
    pub(super) caller: Caller<'a>,
    /// The action as IAM spells it (`sqs:SendMessage`), compared without regard to case.
    pub(super) action: &'a str,
    /// The ARN of the queue or topic.
    pub(super) resource: &'a str,
    /// Condition keys of the service (`sns:Endpoint`, `sns:Protocol`), in lower case.
    pub(super) keys: &'a [(&'a str, &'a str)],
}

impl Request<'_> {
    /// The value of a condition key (in lower case), or `None` when the request has none.
    fn value(&self, key: &str) -> Option<Cow<'_, str>> {
        if key == "aws:securetransport" {
            return Some("true".into());
        }
        let known = match self.caller {
            Caller::Account(account) => match key {
                // SNS's own key for the account of the caller, which its default policy uses.
                "aws:principalaccount" | "aws:sourceowner" => Some(account.into()),
                "aws:principalarn" => Some(root_arn(account).into()),
                "aws:principalisawsservice" => Some("false".into()),
                _ => None,
            },
            Caller::Sns { source_arn, source_account } => match key {
                "aws:sourcearn" => Some(source_arn.into()),
                "aws:sourceaccount" => Some(source_account.into()),
                "aws:principalisawsservice" => Some("true".into()),
                "aws:principalservicename" => Some(SNS_PRINCIPAL.into()),
                _ => None,
            },
        };
        known.or_else(|| self.keys.iter().find(|(name, _)| *name == key).map(|(_, value)| (*value).into()))
    }
}

/// The ARN by which policies and errors name an account as a whole.
pub(super) fn root_arn(account: &str) -> String {
    format!("arn:aws:iam::{account}:root")
}

/// What a policy says about a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Decision {
    /// A statement allows it, and none denies it.
    Allowed,
    /// No statement allows it.
    NotAllowed,
    /// A statement denies it, whatever others allow.
    Denied,
}

/// A parsed policy document.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Policy {
    statements: Vec<Statement>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Statement {
    allow: bool,
    principals: Except<Principals>,
    /// In lower case.
    actions: Except<Vec<String>>,
    /// The whole queue or topic when the statement names no resource.
    resources: Option<Except<Vec<String>>>,
    conditions: Vec<Condition>,
}

/// A list a statement gives (`Action`), or whose complement it gives (`NotAction`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Except<T> {
    listed: T,
    except: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Principals {
    /// `"*"` or `{"AWS": "*"}`: anyone, AWS services included.
    anyone: bool,
    /// Account ids, and ARNs of accounts, users and roles.
    aws: Vec<String>,
    services: Vec<String>,
}

impl Policy {
    /// Parses a policy document. The error says what is wrong with it.
    pub(super) fn parse(document: &str) -> Result<Self, String> {
        let document: Value = serde_json::from_str(document).map_err(|_| "the policy is not valid JSON".to_string())?;
        let document = document.as_object().ok_or("the policy is not a JSON object")?;
        let statements = match document.get("Statement") {
            // Without a statement, a policy is refused rather than one that allows nothing.
            Some(Value::Array(statements)) if !statements.is_empty() => {
                statements.iter().map(Statement::parse).collect::<Result<_, _>>()?
            }
            Some(statement @ Value::Object(_)) => vec![Statement::parse(statement)?],
            _ => return Err("the policy has no Statement".into()),
        };
        Ok(Self { statements })
    }

    /// What the policy says about `request`.
    pub(super) fn decide(&self, request: &Request<'_>) -> Decision {
        let mut decision = Decision::NotAllowed;
        for statement in &self.statements {
            if statement.applies(request) {
                if !statement.allow {
                    return Decision::Denied;
                }
                decision = Decision::Allowed;
            }
        }
        decision
    }
}

impl Statement {
    fn parse(statement: &Value) -> Result<Self, String> {
        let statement = statement.as_object().ok_or("a statement is not a JSON object")?;
        let allow = match statement.get("Effect").and_then(Value::as_str) {
            Some("Allow") => true,
            Some("Deny") => false,
            _ => return Err("the Effect of a statement must be Allow or Deny".into()),
        };
        let either = |name: &str, not: &str| match (statement.get(name), statement.get(not)) {
            (Some(value), None) => Ok(Some((value.clone(), false))),
            (None, Some(value)) => Ok(Some((value.clone(), true))),
            (None, None) => Ok(None),
            (Some(_), Some(_)) => Err(format!("a statement has both {name} and {not}")),
        };
        let (principals, except) =
            either("Principal", "NotPrincipal")?.ok_or("a statement of a resource's policy needs a Principal")?;
        let principals = Except { listed: Principals::parse(&principals)?, except };
        let (actions, except) = either("Action", "NotAction")?.ok_or("a statement has no Action")?;
        let actions = strings(&actions).ok_or("an Action is not a string")?;
        let actions = Except { listed: actions.iter().map(|action| action.to_ascii_lowercase()).collect(), except };
        let resources = either("Resource", "NotResource")?
            .map(|(resources, except)| {
                strings(&resources).map(|listed| Except { listed, except }).ok_or("a Resource is not a string")
            })
            .transpose()?;
        let mut conditions = Vec::new();
        match statement.get("Condition") {
            None => {}
            Some(Value::Object(operators)) => {
                for (operator, keys) in operators {
                    let keys = keys.as_object().ok_or("a Condition's operator has no keys")?;
                    for (key, values) in keys {
                        conditions.push(Condition::parse(operator, key, values)?);
                    }
                }
            }
            Some(_) => return Err("a Condition is not a JSON object".into()),
        }
        Ok(Self { allow, principals, actions, resources, conditions })
    }

    fn applies(&self, request: &Request<'_>) -> bool {
        let action = request.action.to_ascii_lowercase();
        self.actions.listed.iter().any(|pattern| wildcard_match(pattern, &action)) != self.actions.except
            && self.resources.as_ref().is_none_or(|resources| {
                resources.listed.iter().any(|pattern| wildcard_match(pattern, request.resource)) != resources.except
            })
            // A policy that names a user or role of an account gives (or leaves) the access to the
            // account's clients, since the broker cannot tell its users and roles apart.
            && self.principals.listed.name(request.caller, self.allow != self.principals.except)
                != self.principals.except
            && self.conditions.iter().all(|condition| condition.holds(request))
    }
}

impl Principals {
    fn parse(value: &Value) -> Result<Self, String> {
        let mut principals = Self::default();
        match value {
            Value::String(anyone) if anyone == "*" => principals.anyone = true,
            Value::Object(kinds) => {
                for (kind, names) in kinds {
                    let names = strings(names).ok_or("a Principal is not a string")?;
                    match kind.as_str() {
                        "AWS" => {
                            principals.anyone |= names.iter().any(|name| name == "*");
                            principals.aws = names;
                        }
                        "Service" => principals.services = names,
                        "Federated" | "CanonicalUser" => {}
                        _ => return Err(format!("unknown kind of Principal {kind}")),
                    }
                }
            }
            _ => return Err("a Principal must be \"*\" or an object".into()),
        }
        Ok(principals)
    }

    /// Whether the principals name `caller`; `identities` says whether a user or role of an
    /// account stands for the account.
    fn name(&self, caller: Caller<'_>, identities: bool) -> bool {
        self.anyone
            || match caller {
                Caller::Sns { .. } => self.services.iter().any(|service| service == SNS_PRINCIPAL),
                Caller::Account(account) => self.aws.iter().any(|name| {
                    if name == account {
                        return true;
                    }
                    let mut parts = name.splitn(6, ':');
                    let (Some("arn"), Some(_), Some("iam" | "sts"), Some(_), Some(owner), Some(identity)) =
                        (parts.next(), parts.next(), parts.next(), parts.next(), parts.next(), parts.next())
                    else {
                        return false;
                    };
                    owner == account && (identity == "root" || identities)
                }),
            }
    }
}

/// How a condition compares a value of the request with one of the policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Comparison {
    Equals,
    EqualsIgnoreCase,
    Like,
    /// `ArnEquals` and `ArnLike`, which IAM treats alike.
    Arn,
    Bool,
    /// Whether the request lacks the key.
    Null,
    /// Numbers, dates, addresses and binary values, which no key of the broker holds.
    Other,
}

/// How a condition treats a key with several values. The broker's keys have one or none.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Quantifier {
    None,
    Any,
    All,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Condition {
    comparison: Comparison,
    negated: bool,
    if_exists: bool,
    quantifier: Quantifier,
    /// In lower case.
    key: String,
    values: Vec<String>,
}

impl Condition {
    fn parse(operator: &str, key: &str, values: &Value) -> Result<Self, String> {
        let (quantifier, name) = match operator.split_once(':') {
            Some(("ForAnyValue", name)) => (Quantifier::Any, name),
            Some(("ForAllValues", name)) => (Quantifier::All, name),
            Some(_) => return Err(format!("unknown Condition operator {operator}")),
            None => (Quantifier::None, operator),
        };
        let (name, if_exists) = name.strip_suffix("IfExists").map_or((name, false), |name| (name, true));
        let (comparison, negated) = match name {
            "StringEquals" => (Comparison::Equals, false),
            "StringNotEquals" => (Comparison::Equals, true),
            "StringEqualsIgnoreCase" => (Comparison::EqualsIgnoreCase, false),
            "StringNotEqualsIgnoreCase" => (Comparison::EqualsIgnoreCase, true),
            "StringLike" => (Comparison::Like, false),
            "StringNotLike" => (Comparison::Like, true),
            "ArnEquals" | "ArnLike" => (Comparison::Arn, false),
            "ArnNotEquals" | "ArnNotLike" => (Comparison::Arn, true),
            "Bool" => (Comparison::Bool, false),
            "Null" if !if_exists => (Comparison::Null, false),
            "NumericEquals"
            | "NumericLessThan"
            | "NumericLessThanEquals"
            | "NumericGreaterThan"
            | "NumericGreaterThanEquals"
            | "DateEquals"
            | "DateLessThan"
            | "DateLessThanEquals"
            | "DateGreaterThan"
            | "DateGreaterThanEquals"
            | "BinaryEquals"
            | "IpAddress" => (Comparison::Other, false),
            "NumericNotEquals" | "DateNotEquals" | "NotIpAddress" => (Comparison::Other, true),
            _ => return Err(format!("unknown Condition operator {operator}")),
        };
        let values = strings(values).ok_or_else(|| format!("the value of the Condition key {key} is not a string"))?;
        Ok(Self { comparison, negated, if_exists, quantifier, key: key.to_ascii_lowercase(), values })
    }

    fn holds(&self, request: &Request<'_>) -> bool {
        let value = request.value(&self.key);
        if self.comparison == Comparison::Null {
            return self.values.iter().any(|missing| missing.eq_ignore_ascii_case("true") == value.is_none());
        }
        match value {
            None => match self.quantifier {
                Quantifier::All => true,
                Quantifier::Any => self.if_exists,
                Quantifier::None => self.negated || self.if_exists,
            },
            Some(value) => self.values.iter().any(|expected| self.matches(expected, &value)) != self.negated,
        }
    }

    fn matches(&self, expected: &str, value: &str) -> bool {
        match self.comparison {
            Comparison::Equals => expected == value,
            Comparison::EqualsIgnoreCase | Comparison::Bool => expected.eq_ignore_ascii_case(value),
            Comparison::Like => wildcard_match(expected, value),
            Comparison::Arn => arn_match(expected, value),
            Comparison::Null | Comparison::Other => false,
        }
    }
}

/// A string, number or boolean, or a list of them, as strings.
fn strings(value: &Value) -> Option<Vec<String>> {
    let scalar = |value: &Value| match value {
        Value::String(text) => Some(text.clone()),
        Value::Bool(_) | Value::Number(_) => Some(value.to_string()),
        _ => None,
    };
    match value {
        Value::Array(values) => values.iter().map(scalar).collect(),
        value => Some(vec![scalar(value)?]),
    }
}

/// Whether `value` matches `pattern`, ARN component by component: a `*` does not span a colon,
/// except in the last component.
fn arn_match(pattern: &str, value: &str) -> bool {
    if pattern == value {
        return true;
    }
    let (mut patterns, mut values) = (pattern.splitn(6, ':'), value.splitn(6, ':'));
    let mut components = 0;
    loop {
        match (patterns.next(), values.next()) {
            (Some(pattern), Some(value)) if wildcard_match(pattern, value) => components += 1,
            (None, None) => return components == 6,
            _ => return false,
        }
    }
}

/// Whether `value` matches `pattern`, in which `*` stands for any characters and `?` for one.
fn wildcard_match(pattern: &str, value: &str) -> bool {
    let (pattern, value) = (pattern.as_bytes(), value.as_bytes());
    let (mut p, mut v) = (0, 0);
    // Where to go on when a comparison fails: after the last `*`, one more character later.
    let mut retry: Option<(usize, usize)> = None;
    while v < value.len() {
        match pattern.get(p) {
            Some(b'*') => {
                retry = Some((p + 1, v));
                p += 1;
            }
            Some(&expected) if expected == b'?' || expected == value[v] => {
                p += 1;
                v += 1;
            }
            _ => match &mut retry {
                Some((after, from)) => {
                    *from += 1;
                    (p, v) = (*after, *from);
                }
                None => return false,
            },
        }
    }
    pattern[p..].iter().all(|byte| *byte == b'*')
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const TOPIC: &str = "arn:aws:sns:us-east-1:222222222222:orders";
    const QUEUE: &str = "arn:aws:sqs:us-east-1:111111111111:work";
    const DELIVERY: Request<'static> = Request {
        caller: Caller::Sns { source_arn: TOPIC, source_account: "222222222222" },
        action: "sqs:SendMessage",
        resource: QUEUE,
        keys: &[],
    };
    const PARTNER: Request<'static> = Request { caller: Caller::Account("222222222222"), ..DELIVERY };

    fn decide(statements: &Value, request: &Request<'_>) -> Decision {
        let document = json!({"Version": "2012-10-17", "Statement": statements}).to_string();
        Policy::parse(&document).unwrap().decide(request)
    }

    /// An `Allow` for SNS to send, under `condition`.
    fn sns_if(condition: &Value) -> Value {
        json!({
            "Effect": "Allow", "Principal": {"Service": "sns.amazonaws.com"}, "Action": "sqs:SendMessage",
            "Resource": QUEUE, "Condition": condition,
        })
    }

    #[test]
    fn the_policies_aws_documents_for_topics_let_sns_deliver() {
        // "Subscribing an Amazon SQS queue to an Amazon SNS topic", "Sending Amazon SNS messages to
        // an Amazon SQS queue in a different account" and the confused deputy variant.
        for statement in [
            sns_if(&json!({"ArnEquals": {"aws:SourceArn": TOPIC}})),
            sns_if(&json!({"StringEquals": {"aws:SourceAccount": "222222222222"}})),
            json!({"Effect": "Allow", "Principal": "*", "Action": "SQS:SendMessage", "Resource": QUEUE,
                   "Condition": {"ArnEquals": {"AWS:SourceArn": TOPIC}}}),
            json!({"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": ["sqs:Receive*", "sqs:Send*"],
                   "Resource": "arn:aws:sqs:*:111111111111:*",
                   "Condition": {"ArnLike": {"aws:SourceArn": "arn:aws:sns:*:222222222222:*"}}}),
        ] {
            assert_eq!(decide(&statement, &DELIVERY), Decision::Allowed, "{statement}");
        }
    }

    #[test]
    fn sns_needs_an_allow_for_its_topic() {
        for statement in [
            sns_if(&json!({"ArnEquals": {"aws:SourceArn": "arn:aws:sns:us-east-1:222222222222:other"}})),
            sns_if(&json!({"StringEquals": {"aws:SourceAccount": "333333333333"}})),
            // SNS is no principal of the topic's account.
            json!({"Effect": "Allow", "Principal": {"AWS": "222222222222"}, "Action": "sqs:*", "Resource": QUEUE}),
            json!({"Effect": "Allow", "Principal": {"Service": "s3.amazonaws.com"}, "Action": "sqs:*", "Resource": "*"}),
            json!({"Effect": "Allow", "Principal": "*", "Action": "sqs:ReceiveMessage", "Resource": QUEUE}),
            json!({"Effect": "Allow", "Principal": "*", "Action": "sqs:*", "Resource": format!("{QUEUE}-other")}),
            json!({"Effect": "Allow", "Principal": "*", "NotAction": "sqs:Send*", "Resource": "*"}),
            json!({"Effect": "Allow", "Principal": "*", "Action": "*", "NotResource": QUEUE}),
        ] {
            assert_eq!(decide(&statement, &DELIVERY), Decision::NotAllowed, "{statement}");
        }
    }

    #[test]
    fn a_deny_outweighs_every_allow() {
        let allow = json!({"Effect": "Allow", "Principal": "*", "Action": "sqs:*", "Resource": "*"});
        let deny = |condition: Value| json!({"Effect": "Deny", "Principal": "*", "Action": "sqs:*", "Resource": "*", "Condition": condition});
        let other_accounts = deny(json!({"StringNotEquals": {"aws:SourceAccount": "111111111111"}}));
        assert_eq!(decide(&json!([other_accounts, allow]), &DELIVERY), Decision::Denied);
        assert_eq!(decide(&json!([allow, other_accounts]), &DELIVERY), Decision::Denied);
        // The statement AWS recommends for encryption in transit: calls and deliveries use TLS.
        let plain_text = deny(json!({"Bool": {"aws:SecureTransport": "false"}}));
        assert_eq!(decide(&json!([allow, plain_text]), &DELIVERY), Decision::Allowed);
        assert_eq!(decide(&json!([allow, plain_text]), &PARTNER), Decision::Allowed);
    }

    #[test]
    fn accounts_are_named_by_id_arn_or_anyone_in_them() {
        let allow = |principal: Value| json!({"Effect": "Allow", "Principal": principal, "Action": "sqs:SendMessage", "Resource": QUEUE});
        for principal in [
            json!("*"),
            json!({"AWS": "222222222222"}),
            json!({"AWS": ["333333333333", "arn:aws:iam::222222222222:root"]}),
            json!({"AWS": "arn:aws:iam::222222222222:role/publisher"}),
        ] {
            assert_eq!(decide(&allow(principal.clone()), &PARTNER), Decision::Allowed, "{principal}");
        }
        for principal in [json!({"AWS": "333333333333"}), json!({"Service": "sns.amazonaws.com"})] {
            assert_eq!(decide(&allow(principal.clone()), &PARTNER), Decision::NotAllowed, "{principal}");
        }
        // Denying one role leaves the account's others alone; denying the account denies it all.
        let deny =
            |principal: Value| json!({"Effect": "Deny", "Principal": principal, "Action": "sqs:*", "Resource": "*"});
        let role = deny(json!({"AWS": "arn:aws:iam::222222222222:role/intern"}));
        assert_eq!(decide(&json!([allow(json!("*")), role]), &PARTNER), Decision::Allowed);
        let account = deny(json!({"AWS": "222222222222"}));
        assert_eq!(decide(&json!([allow(json!("*")), account]), &PARTNER), Decision::Denied);
        let all_but =
            |principal: Value| json!({"Effect": "Deny", "NotPrincipal": principal, "Action": "sqs:*", "Resource": "*"});
        let spared = all_but(json!({"AWS": "arn:aws:iam::222222222222:role/publisher"}));
        assert_eq!(decide(&json!([allow(json!("*")), spared]), &PARTNER), Decision::Allowed);
        let others = all_but(json!({"AWS": "333333333333"}));
        assert_eq!(decide(&json!([allow(json!("*")), others]), &PARTNER), Decision::Denied);
    }

    #[test]
    fn conditions_follow_iam() {
        for (condition, holds) in [
            // Condition keys ignore case, values don't.
            (json!({"StringEquals": {"AWS:SOURCEARN": TOPIC}}), true),
            (json!({"StringEquals": {"aws:SourceArn": TOPIC.to_uppercase()}}), false),
            (json!({"StringEqualsIgnoreCase": {"aws:SourceArn": TOPIC.to_uppercase()}}), true),
            // Any of a key's values, all of the keys.
            (json!({"StringEquals": {"aws:SourceAccount": ["333333333333", "222222222222"]}}), true),
            (json!({"StringEquals": {"aws:SourceAccount": "222222222222", "aws:SourceArn": "x"}}), false),
            // Wildcards: in StringLike and both ARN operators, by component; not in StringEquals.
            (json!({"StringEquals": {"aws:SourceArn": "arn:aws:sns:*"}}), false),
            (json!({"StringLike": {"aws:SourceArn": "arn:aws:sns:*"}}), true),
            (json!({"ArnEquals": {"aws:SourceArn": "arn:aws:sns:*:*:ord?rs"}}), true),
            (json!({"ArnLike": {"aws:SourceArn": "arn:aws:sns:*"}}), false),
            (json!({"ArnLike": {"aws:SourceArn": "arn:aws:sns:*:orders"}}), false),
            (json!({"ArnNotEquals": {"aws:SourceArn": "arn:aws:sns:*:*:other"}}), true),
            (json!({"ArnNotLike": {"aws:SourceArn": TOPIC}}), false),
            (json!({"StringNotLike": {"aws:SourceArn": "*orders"}}), false),
            (json!({"StringNotEqualsIgnoreCase": {"aws:SourceAccount": "1"}}), true),
            (json!({"Bool": {"aws:PrincipalIsAWSService": true}}), true),
            (json!({"StringEquals": {"aws:PrincipalServiceName": "sns.amazonaws.com"}}), true),
            // A key the request lacks: only negated operators and IfExists hold.
            (json!({"StringEquals": {"aws:SourceOwner": "222222222222"}}), false),
            (json!({"StringNotEquals": {"aws:PrincipalOrgID": "o-1"}}), true),
            (json!({"StringEqualsIfExists": {"aws:PrincipalOrgID": "o-1"}}), true),
            (json!({"StringEqualsIfExists": {"aws:SourceAccount": "1"}}), false),
            (json!({"ForAnyValue:StringEquals": {"aws:PrincipalOrgPaths": "o-1"}}), false),
            (json!({"ForAllValues:StringEquals": {"aws:PrincipalOrgPaths": "o-1"}}), true),
            (json!({"ForAnyValue:StringEquals": {"aws:SourceArn": TOPIC}}), true),
            (json!({"IpAddress": {"aws:SourceIp": "10.0.0.0/8"}}), false),
            (json!({"NotIpAddress": {"aws:SourceIp": "10.0.0.0/8"}}), true),
            (json!({"Null": {"aws:SourceArn": "true"}}), false),
            (json!({"Null": {"aws:SourceArn": false}}), true),
            (json!({"Null": {"aws:SourceVpc": "true"}}), true),
        ] {
            let expected = if holds { Decision::Allowed } else { Decision::NotAllowed };
            assert_eq!(decide(&sns_if(&condition), &DELIVERY), expected, "{condition}");
        }
    }

    #[test]
    fn requests_carry_the_keys_of_their_service() {
        let subscribe = Request {
            caller: Caller::Account("222222222222"),
            action: "SNS:Subscribe",
            resource: TOPIC,
            keys: &[("sns:protocol", "sqs"), ("sns:endpoint", QUEUE)],
        };
        let allow = |condition: Value| {
            json!({"Effect": "Allow", "Principal": {"AWS": "222222222222"}, "Action": "sns:Subscribe",
                   "Resource": TOPIC, "Condition": condition})
        };
        let to = |endpoint: &str| {
            allow(json!({"StringLike": {"sns:Endpoint": endpoint}, "StringEquals": {"sns:Protocol": "sqs"}}))
        };
        assert_eq!(decide(&to("arn:aws:sqs:*:111111111111:*"), &subscribe), Decision::Allowed);
        assert_eq!(decide(&to("*@example.com"), &subscribe), Decision::NotAllowed);
        // SNS's default policy: the caller's account is the topic's.
        let owned_by = |owner: &str| allow(json!({"StringEquals": {"AWS:SourceOwner": owner}}));
        assert_eq!(decide(&owned_by("222222222222"), &subscribe), Decision::Allowed);
        assert_eq!(decide(&owned_by("111111111111"), &subscribe), Decision::NotAllowed);
    }

    #[test]
    fn malformed_policies_are_refused() {
        for document in [
            json!("text"),
            json!({"Version": "2012-10-17"}),
            json!({"Version": "2012-10-17", "Statement": []}),
            json!({"Statement": ["text"]}),
            json!({"Statement": {"Principal": "*", "Action": "sqs:*"}}),
            json!({"Statement": {"Effect": "Allow", "Action": "sqs:*"}}),
            json!({"Statement": {"Effect": "Allow", "Principal": "222222222222", "Action": "sqs:*"}}),
            json!({"Statement": {"Effect": "Allow", "Principal": {"Aws": "*"}, "Action": "sqs:*"}}),
            json!({"Statement": {"Effect": "Allow", "Principal": "*"}}),
            json!({"Statement": {"Effect": "Allow", "Principal": "*", "Action": "a", "NotAction": "b"}}),
            json!({"Statement": {"Effect": "Allow", "Principal": "*", "Action": "a", "Condition": {"Equals": {"a": "b"}}}}),
            json!({"Statement": {"Effect": "Allow", "Principal": "*", "Action": "a", "Condition": {"StringEquals": "b"}}}),
        ] {
            assert!(Policy::parse(&document.to_string()).is_err(), "{document}");
        }
        assert!(Policy::parse("{").is_err());
    }

    #[test]
    fn wildcards_match_any_part() {
        for (pattern, value, matches) in [
            ("*", "", true),
            ("a*c", "abbbc", true),
            ("a*b*c", "a-b-b-c", true),
            ("a*b", "abc", false),
            ("a?c", "abc", true),
            ("a?c", "ac", false),
            ("abc", "abcd", false),
            ("", "a", false),
            ("a**", "a", true),
        ] {
            assert_eq!(wildcard_match(pattern, value), matches, "{pattern} {value}");
        }
    }
}
