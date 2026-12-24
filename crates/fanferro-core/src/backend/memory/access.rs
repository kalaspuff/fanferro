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
//! (`aws:PrincipalOrgID`, `aws:SourceIp`, `aws:PrincipalType`, ...) is evaluated as IAM evaluates a
//! key missing from the request, and policy variables (`${...}`) are compared as they are written.
//! A client may be any user or role of its account: one that a policy names has the access the
//! statement gives, and is the one that a `Deny` spares.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashSet;

use serde_json::Value;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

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
        let of_resource = |component| self.resource.split(':').nth(component).map(Cow::from);
        match key {
            "aws:securetransport" => return Some("true".into()),
            "aws:currenttime" => return OffsetDateTime::now_utc().format(&Rfc3339).ok().map(Cow::from),
            "aws:epochtime" => return Some(OffsetDateTime::now_utc().unix_timestamp().to_string().into()),
            "aws:requestedregion" => return of_resource(3),
            "aws:resourceaccount" => return of_resource(4),
            _ => {}
        }
        let known = match self.caller {
            Caller::Account(account) => match key {
                // SNS's own key for the account of the caller, which its default policy uses.
                "aws:principalaccount" | "aws:sourceowner" => Some(account.into()),
                "aws:principalarn" => Some(unnamed_identity(account).into()),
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

/// How a refusal calls a client: as a user of its account, whom a policy that names them allows
/// ([`names_identity`](Condition::names_identity)), unlike the root user.
pub(super) fn client_arn(account: &str) -> String {
    format!("arn:aws:iam::{account}:user/any")
}

/// The ARN of a user or role of an account that no policy names: a pattern of all of them matches it,
/// while the ARN of the root user or a pattern of some roles does not.
fn unnamed_identity(account: &str) -> String {
    format!("arn:aws:iam::{account}:-")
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

/// The service whose resource a policy is of: they refuse different documents.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Service {
    Sqs,
    Sns,
}

/// SNS's actions as IAM lists them ([service reference](https://servicereference.us-east-1.amazonaws.com/v1/sns/sns.json)),
/// in lower case, and `Receive`, which its default policy once named.
const SNS_ACTIONS: [&str; 41] = [
    "addpermission",
    "checkifphonenumberisoptedout",
    "confirmsubscription",
    "createplatformapplication",
    "createplatformendpoint",
    "createsmssandboxphonenumber",
    "createtopic",
    "deleteendpoint",
    "deleteplatformapplication",
    "deletesmssandboxphonenumber",
    "deletetopic",
    "getdataprotectionpolicy",
    "getendpointattributes",
    "getplatformapplicationattributes",
    "getsmsattributes",
    "getsmssandboxaccountstatus",
    "getsubscriptionattributes",
    "gettopicattributes",
    "listendpointsbyplatformapplication",
    "listoriginationnumbers",
    "listphonenumbersoptedout",
    "listplatformapplications",
    "listsmssandboxphonenumbers",
    "listsubscriptions",
    "listsubscriptionsbytopic",
    "listtagsforresource",
    "listtopics",
    "optinphonenumber",
    "publish",
    "putdataprotectionpolicy",
    "receive",
    "removepermission",
    "setendpointattributes",
    "setplatformapplicationattributes",
    "setsmsattributes",
    "setsubscriptionattributes",
    "settopicattributes",
    "subscribe",
    "tagresource",
    "untagresource",
    "verifysmssandboxphonenumber",
];

/// Whether SNS takes `action` (in lower case) in a topic's policy. A run showed that it refuses `*`,
/// `sns:*`, `sns:Unsubscribe` and actions it does not have (docs/parity X7). It documents
/// [11 valid ones](https://docs.aws.amazon.com/sns/latest/dg/sns-access-policy-language-api-permissions-reference.html#sns-valid-policy-actions);
/// whether it refuses its other actions (`sns:CreateTopic`) and patterns of some (`sns:Get*`) too was not
/// asked, so they pass.
fn topic_policy_may_name(action: &str) -> bool {
    action.strip_prefix("sns:").is_some_and(|name| {
        SNS_ACTIONS.contains(&name) || (name.contains(['*', '?']) && !name.bytes().all(|byte| byte == b'*'))
    })
}

/// Why a policy is refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    /// It is not a policy document. AWS does not say what is wrong with it, nor does the broker's
    /// answer: the reason is for tests and debugging.
    Malformed(String),
    /// A statement of a queue's policy has no `Resource`, the only missing part that SQS names.
    NoResource,
    /// It is this many bytes long, more than the quota.
    Bytes { count: usize, quota: usize },
    /// It has this many statements, more than the quota.
    Statements { count: usize, quota: usize },
    /// SNS refuses it, in these words.
    Sns(&'static str),
    /// It breaks another rule: which, in the broker's words.
    Rule(String),
}

impl From<String> for Refusal {
    fn from(reason: String) -> Self {
        Self::Malformed(reason)
    }
}

impl From<&str> for Refusal {
    fn from(reason: &str) -> Self {
        Self::Malformed(reason.into())
    }
}

/// What SQS or SNS allows in the policy of a queue or topic, besides what IAM does.
#[derive(Clone, Copy, Debug)]
pub(super) struct Quotas {
    bytes: usize,
    statements: usize,
    /// Per statement.
    principals: usize,
    /// Per statement.
    actions: Option<usize>,
    /// Per statement (AWS does not say whether it counts them per statement or per policy).
    conditions: Option<usize>,
}

/// [Quotas of a queue's policy](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-policies.html).
const QUEUE_QUOTAS: Quotas =
    Quotas { bytes: 8192, statements: 20, principals: 50, actions: Some(7), conditions: Some(10) };

/// [Quotas of a topic's policy](https://docs.aws.amazon.com/sns/latest/dg/sns-access-policy-language-api-permissions-reference.html#sns-policy-quotas).
const TOPIC_QUOTAS: Quotas =
    Quotas { bytes: 30 * 1024, statements: 100, principals: 200, actions: None, conditions: None };

/// SNS's answer to a statement without a resource, and here to one with several.
const SINGLE_RESOURCE: &str = "Policy statement must apply to a single resource!";

/// A parsed policy document.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Policy {
    statements: Vec<Statement>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Statement {
    /// Empty without a `Sid`.
    id: String,
    allow: bool,
    principals: Except<Principals>,
    /// In lower case.
    actions: Except<Vec<String>>,
    resources: Except<Vec<String>>,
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
    count: usize,
}

impl Policy {
    /// Parses the policy of a queue. The error says what is wrong with it.
    pub(super) fn of_queue(document: &str) -> Result<Self, Refusal> {
        let policy = Self::parse(document, Service::Sqs)?;
        policy.check(document, QUEUE_QUOTAS)?;
        Ok(policy)
    }

    /// Parses the policy of the topic `topic_arn`, each statement of which must be about that topic.
    /// The error says what is wrong with it.
    pub(super) fn of_topic(document: &str, topic_arn: &str) -> Result<Self, Refusal> {
        let policy = Self::parse(document, Service::Sns)?;
        // What a `NotAction` may name was not asked.
        let in_scope = |Except { listed, except }: &Except<Vec<String>>| {
            listed.iter().all(|action| {
                if *except { action == "*" || action.starts_with("sns:") } else { topic_policy_may_name(action) }
            })
        };
        if !policy.statements.iter().all(|statement| in_scope(&statement.actions)) {
            return Err(Refusal::Sns("Policy statement action out of service scope!"));
        }
        policy.check(document, TOPIC_QUOTAS)?;
        // Only one statement can do without an id.
        let ids: HashSet<&str> = policy.statements.iter().map(|statement| statement.id.as_str()).collect();
        if ids.len() < policy.statements.len() {
            return Err(Refusal::Sns("Every policy statement must have a unique ID"));
        }
        for Statement { resources, .. } in &policy.statements {
            match resources.listed.as_slice() {
                [resource] if !resources.except && wildcard_match(resource, topic_arn) => {}
                [_, _, ..] if !resources.except => return Err(Refusal::Sns(SINGLE_RESOURCE)),
                _ => {
                    return Err(Refusal::Rule(format!("the Resource of a statement must be the topic, {topic_arn}")));
                }
            }
        }
        Ok(policy)
    }

    fn check(&self, document: &str, quotas: Quotas) -> Result<(), Refusal> {
        let within = |what: &str, count: usize, quota: usize| {
            if count > quota {
                Err(Refusal::Rule(format!("{count} {what}, of which {quota} are allowed")))
            } else {
                Ok(())
            }
        };
        if document.len() > quotas.bytes {
            return Err(Refusal::Bytes { count: document.len(), quota: quotas.bytes });
        }
        if self.statements.len() > quotas.statements {
            return Err(Refusal::Statements { count: self.statements.len(), quota: quotas.statements });
        }
        for statement in &self.statements {
            within("principals of a statement", statement.principals.listed.count, quotas.principals)?;
            within("actions of a statement", statement.actions.listed.len(), quotas.actions.unwrap_or(usize::MAX))?;
            let conditions = statement.conditions.len();
            within("conditions of a statement", conditions, quotas.conditions.unwrap_or(usize::MAX))?;
        }
        Ok(())
    }

    /// Parses a policy document, whatever the size.
    fn parse(document: &str, service: Service) -> Result<Self, Refusal> {
        let document: Value = serde_json::from_str(document).map_err(|_| "the policy is not valid JSON".to_string())?;
        let document = document.as_object().ok_or("the policy is not a JSON object")?;
        // Without a version, a policy is of the first.
        if !matches!(document.get("Version").map(Value::as_str), None | Some(Some("2008-10-17" | "2012-10-17"))) {
            return Err("the Version must be 2012-10-17 or 2008-10-17".into());
        }
        let statements = match document.get("Statement") {
            // Without a statement, a policy is refused rather than one that allows nothing.
            Some(Value::Array(statements)) if !statements.is_empty() => {
                statements.iter().map(|statement| Statement::parse(statement, service)).collect::<Result<_, _>>()?
            }
            Some(statement @ Value::Object(_)) => vec![Statement::parse(statement, service)?],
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
    /// Parses a statement. SQS takes one without a `Principal` or an `Action`, and SNS does not
    /// (docs/parity X7). Such a statement is about nobody or nothing here, whatever its `Effect`: what
    /// SQS makes of it was not asked.
    fn parse(statement: &Value, service: Service) -> Result<Self, Refusal> {
        let statement = statement.as_object().ok_or("a statement is not a JSON object")?;
        let either = |name: &str, not: &str| match (statement.get(name), statement.get(not)) {
            (Some(value), None) => Ok(Some((value.clone(), false))),
            (None, Some(value)) => Ok(Some((value.clone(), true))),
            (None, None) => Ok(None),
            (Some(_), Some(_)) => Err(format!("a statement has both {name} and {not}")),
        };
        let resources = match either("Resource", "NotResource")? {
            Some((resources, except)) => {
                let listed = strings(&resources).ok_or("a Resource is not a string")?;
                if listed.is_empty() {
                    return Err("the Resource of a statement is an empty list".into());
                }
                Some(Except { listed, except })
            }
            // SQS names this one also when more is missing.
            None if service == Service::Sqs => return Err(Refusal::NoResource),
            None => None,
        };
        let allow = match statement.get("Effect").and_then(Value::as_str) {
            Some("Allow") => true,
            Some("Deny") => false,
            _ => return Err("the Effect of a statement must be Allow or Deny".into()),
        };
        let principals = match either("Principal", "NotPrincipal")? {
            Some((_, true)) if allow => return Err("NotPrincipal is not supported with the Effect Allow".into()),
            Some((principals, except)) => Except { listed: Principals::parse(&principals)?, except },
            None if service == Service::Sqs => Except { listed: Principals::default(), except: false },
            None => return Err("a statement of a topic's policy needs a Principal".into()),
        };
        let actions = match either("Action", "NotAction")? {
            Some((actions, except)) => {
                let actions = strings(&actions).ok_or("an Action is not a string")?;
                if actions.is_empty() {
                    return Err("the Action of a statement is an empty list".into());
                }
                Except { listed: actions.iter().map(|action| action.to_ascii_lowercase()).collect(), except }
            }
            None if service == Service::Sqs => Except { listed: Vec::new(), except: false },
            None => return Err(Refusal::Sns("Policy statement must specify an action")),
        };
        let resources = resources.ok_or(Refusal::Sns(SINGLE_RESOURCE))?;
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
        let id = statement.get("Sid").and_then(Value::as_str).unwrap_or_default().to_string();
        Ok(Self { id, allow, principals, actions, resources, conditions })
    }

    fn applies(&self, request: &Request<'_>) -> bool {
        let action = request.action.to_ascii_lowercase();
        self.actions.listed.iter().any(|pattern| wildcard_match(pattern, &action)) != self.actions.except
            && self.resources.listed.iter().any(|pattern| wildcard_match(pattern, request.resource))
                != self.resources.except
            // A statement that names a user or role of an account gives the access to the account's
            // clients, since the broker cannot tell its users and roles apart. (`NotPrincipal` must
            // name the account too, or it "might deny access to the entire account".)
            && self.principals.listed.name(request.caller, self.allow) != self.principals.except
            && self.conditions.iter().all(|condition| condition.holds(request, self.allow))
    }
}

impl Principals {
    fn parse(value: &Value) -> Result<Self, String> {
        let mut principals = Self::default();
        match value {
            Value::String(anyone) if anyone == "*" => (principals.anyone, principals.count) = (true, 1),
            Value::Object(kinds) => {
                for (kind, names) in kinds {
                    let names = strings(names).ok_or("a Principal is not a string")?;
                    if names.iter().any(|name| name != "*" && name.contains('*')) {
                        return Err("a Principal cannot have a wildcard for a part of a name or ARN".into());
                    }
                    principals.count += names.len();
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
        if principals.count == 0 {
            return Err("a Principal is an empty list".into());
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
                    name == account
                        || principal_of(name)
                            .is_some_and(|(owner, identity)| owner == account && (identity == "root" || identities))
                }),
            }
    }
}

/// The account and the name of an account, user or role in its ARN (or in a pattern of one).
fn principal_of(arn: &str) -> Option<(&str, &str)> {
    let mut parts = arn.splitn(6, ':');
    match (parts.next()?, parts.next()?, parts.next()?, parts.next()?, parts.next()?, parts.next()?) {
        ("arn", _, "iam" | "sts", _, account, identity) => Some((account, identity)),
        _ => None,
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
    /// The value of the request is less than, equal to or greater than that of the policy, as listed.
    Number(&'static [Ordering]),
    /// The same for dates (ISO 8601, or seconds since the epoch).
    Date(&'static [Ordering]),
    /// Whether the request lacks the key.
    Null,
    /// Addresses and binary values, which no key of the broker holds.
    Other,
}

const LESS: &[Ordering] = &[Ordering::Less];
const AT_MOST: &[Ordering] = &[Ordering::Less, Ordering::Equal];
const EQUAL: &[Ordering] = &[Ordering::Equal];
const AT_LEAST: &[Ordering] = &[Ordering::Greater, Ordering::Equal];
const GREATER: &[Ordering] = &[Ordering::Greater];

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
            "NumericEquals" => (Comparison::Number(EQUAL), false),
            "NumericNotEquals" => (Comparison::Number(EQUAL), true),
            "NumericLessThan" => (Comparison::Number(LESS), false),
            "NumericLessThanEquals" => (Comparison::Number(AT_MOST), false),
            "NumericGreaterThan" => (Comparison::Number(GREATER), false),
            "NumericGreaterThanEquals" => (Comparison::Number(AT_LEAST), false),
            "DateEquals" => (Comparison::Date(EQUAL), false),
            "DateNotEquals" => (Comparison::Date(EQUAL), true),
            "DateLessThan" => (Comparison::Date(LESS), false),
            "DateLessThanEquals" => (Comparison::Date(AT_MOST), false),
            "DateGreaterThan" => (Comparison::Date(GREATER), false),
            "DateGreaterThanEquals" => (Comparison::Date(AT_LEAST), false),
            "BinaryEquals" | "IpAddress" => (Comparison::Other, false),
            "NotIpAddress" => (Comparison::Other, true),
            _ => return Err(format!("unknown Condition operator {operator}")),
        };
        let values = strings(values).ok_or_else(|| format!("the value of the Condition key {key} is not a string"))?;
        Ok(Self { comparison, negated, if_exists, quantifier, key: key.to_ascii_lowercase(), values })
    }

    /// Whether the condition holds for `request`, in a statement that allows (or denies).
    fn holds(&self, request: &Request<'_>, allow: bool) -> bool {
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
            // Nothing compares with what is no ARN, not even a negated operator: `ArnNotEquals` on
            // `aws:SourceAccount` lets no account send (docs/parity X1).
            Some(value) if self.comparison == Comparison::Arn && !is_arn(&value) => false,
            Some(value) => {
                // The caller may be any user or role of its account, so the one the policy means:
                // whom it allows, or whom it leaves out of a denial.
                let identity = match request.caller {
                    Caller::Account(account) if self.key == "aws:principalarn" && allow != self.negated => {
                        Some(account)
                    }
                    _ => None,
                };
                self.values.iter().any(|expected| {
                    self.matches(expected, &value)
                        || identity.is_some_and(|account| self.names_identity(expected, account))
                }) != self.negated
            }
        }
    }

    /// Whether `expected` is the ARN (or a pattern of ARNs) of users or roles of `account`, as
    /// `aws:PrincipalArn` holds them: the root ARN is the root user's there, not the account's, and a
    /// role is itself, not a session of it.
    fn names_identity(&self, expected: &str, account: &str) -> bool {
        let wildcards = matches!(self.comparison, Comparison::Like | Comparison::Arn);
        (wildcards || !expected.contains(['*', '?']))
            && principal_of(expected).is_some_and(|(owner, identity)| {
                wildcard_match(owner, account) && identity != "root" && !identity.starts_with("assumed-role/")
            })
    }

    fn matches(&self, expected: &str, value: &str) -> bool {
        match self.comparison {
            Comparison::Equals => expected == value,
            Comparison::EqualsIgnoreCase | Comparison::Bool => expected.eq_ignore_ascii_case(value),
            Comparison::Like => wildcard_match(expected, value),
            Comparison::Arn => arn_match(expected, value),
            Comparison::Number(orders) => {
                let number = |text: &str| text.parse::<f64>().ok();
                number(value)
                    .zip(number(expected))
                    .and_then(|(value, expected)| value.partial_cmp(&expected))
                    .is_some_and(|order| orders.contains(&order))
            }
            Comparison::Date(orders) => {
                date(value).zip(date(expected)).is_some_and(|(value, expected)| orders.contains(&value.cmp(&expected)))
            }
            Comparison::Null | Comparison::Other => false,
        }
    }
}

/// A date as IAM reads it: ISO 8601 (to the day, minute, second or less), or seconds since the epoch.
fn date(text: &str) -> Option<OffsetDateTime> {
    if let Ok(seconds) = text.parse::<i64>() {
        return OffsetDateTime::from_unix_timestamp(seconds).ok();
    }
    let parse = |text: &str| OffsetDateTime::parse(text, &Rfc3339).ok();
    parse(text)
        .or_else(|| parse(&format!("{text}T00:00:00Z")))
        .or_else(|| parse(&format!("{}:00Z", text.strip_suffix('Z')?)))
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

/// Whether `value` has the six components of an ARN.
fn is_arn(value: &str) -> bool {
    value.starts_with("arn:") && value.splitn(6, ':').count() == 6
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
        Policy::parse(&document, Service::Sqs).unwrap().decide(request)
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
        // "Otherwise, the policy might deny access to the entire account containing the principal."
        let role = "arn:aws:iam::222222222222:role/publisher";
        assert_eq!(decide(&json!([allow(json!("*")), all_but(json!({"AWS": role}))]), &PARTNER), Decision::Denied);
        let spared = all_but(json!({"AWS": [role, "arn:aws:iam::222222222222:root"]}));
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
            // An account id is no ARN: no ARN operator holds, negated or not (docs/parity X1).
            (json!({"ArnEquals": {"aws:SourceAccount": "222222222222"}}), false),
            (json!({"ArnLike": {"aws:SourceAccount": "*"}}), false),
            (json!({"ArnNotEquals": {"aws:SourceAccount": "222222222222"}}), false),
            (json!({"ArnNotEquals": {"aws:SourceAccount": "333333333333"}}), false),
            (json!({"ArnNotLikeIfExists": {"aws:SourceAccount": "333333333333"}}), false),
            // Without the key, a negated one does.
            (json!({"ArnNotEquals": {"aws:SourceOwner": "333333333333"}}), true),
            (json!({"Null": {"aws:SourceArn": "true"}}), false),
            (json!({"Null": {"aws:SourceArn": false}}), true),
            (json!({"Null": {"aws:SourceVpc": "true"}}), true),
        ] {
            let expected = if holds { Decision::Allowed } else { Decision::NotAllowed };
            assert_eq!(decide(&sns_if(&condition), &DELIVERY), expected, "{condition}");
        }
    }

    #[test]
    fn a_role_named_by_a_condition_is_the_caller_as_in_a_principal() {
        let role = "arn:aws:iam::222222222222:role/publisher";
        let anyone = |effect: &str, condition: Value| json!({"Effect": effect, "Principal": "*", "Action": "sqs:*", "Resource": "*", "Condition": condition});
        let client = client_arn("222222222222");
        for (operator, arn, allowed) in [
            ("ArnEquals", role, true),
            // What a refusal calls the client, copied from there.
            ("ArnEquals", client.as_str(), true),
            ("ArnLike", "arn:aws:iam::222222222222:role/*", true),
            ("StringLike", "arn:aws:iam::222222222222:*", true),
            ("ArnEquals", "arn:aws:sts::222222222222:federated-user/ann", true),
            ("ArnEquals", "arn:aws:iam::333333333333:role/publisher", false),
            // All but one role: the client is another.
            ("ArnNotEquals", role, true),
            // Here, unlike in a Principal, the root ARN means the root user alone, and no user or role.
            ("ArnEquals", "arn:aws:iam::222222222222:root", false),
            ("StringLike", "arn:aws:iam::222222222222:root", false),
            ("ArnNotEquals", "arn:aws:iam::222222222222:root", true),
            // The key holds the ARN of the role, not that of a session of it.
            ("ArnLike", "arn:aws:sts::222222222222:assumed-role/publisher/*", false),
            // StringEquals takes no wildcards.
            ("StringEquals", role, true),
            ("StringEquals", "arn:aws:iam::222222222222:role/*", false),
        ] {
            let decision = if allowed { Decision::Allowed } else { Decision::NotAllowed };
            let statement = anyone("Allow", json!({operator: {"aws:PrincipalArn": arn}}));
            assert_eq!(decide(&statement, &PARTNER), decision, "{statement}");
        }
        let allow =
            json!({"Effect": "Allow", "Principal": {"AWS": "222222222222"}, "Action": "sqs:*", "Resource": "*"});
        for (operator, arn, denied) in [
            // What IAM recommends instead of NotPrincipal: all are denied but the role.
            ("ArnNotEquals", role, false),
            ("ArnNotEquals", "arn:aws:iam::333333333333:role/publisher", true),
            ("ArnEquals", role, false),
            ("ArnLike", "arn:aws:iam::222222222222:*", true),
            // Users and roles are not the root user: spared by the one, denied by the other.
            ("ArnEquals", "arn:aws:iam::222222222222:root", false),
            ("ArnNotEquals", "arn:aws:iam::222222222222:root", true),
        ] {
            let statement = anyone("Deny", json!({operator: {"aws:PrincipalArn": arn}}));
            let decision = if denied { Decision::Denied } else { Decision::Allowed };
            assert_eq!(decide(&json!([allow, statement]), &PARTNER), decision, "{statement}");
        }
    }

    #[test]
    fn keys_every_request_has_are_known() {
        for (condition, holds) in [
            (json!({"DateGreaterThan": {"aws:CurrentTime": "2020-01-01"}}), true),
            (json!({"DateLessThan": {"aws:CurrentTime": "2020-01-01T00:00Z"}}), false),
            (json!({"DateLessThanEquals": {"aws:CurrentTime": "2999-12-31T23:59:59Z"}}), true),
            (json!({"DateGreaterThanEquals": {"aws:EpochTime": "1577836800"}}), true),
            (json!({"DateEquals": {"aws:CurrentTime": "2020-01-01"}}), false),
            (json!({"DateNotEquals": {"aws:CurrentTime": "2020-01-01"}}), true),
            (json!({"DateLessThan": {"aws:CurrentTime": "tomorrow"}}), false),
            (json!({"NumericGreaterThan": {"aws:EpochTime": 1_577_836_800}}), true),
            (json!({"NumericLessThan": {"aws:EpochTime": "1577836800"}}), false),
            (json!({"StringEquals": {"aws:RequestedRegion": "us-east-1"}}), true),
            (json!({"StringNotEquals": {"aws:RequestedRegion": "us-east-1"}}), false),
            (json!({"StringEquals": {"aws:ResourceAccount": "111111111111"}}), true),
        ] {
            let expected = if holds { Decision::Allowed } else { Decision::NotAllowed };
            for request in [DELIVERY, PARTNER] {
                let statement = json!({"Effect": "Allow", "Principal": "*", "Action": "sqs:*", "Resource": "*", "Condition": condition});
                assert_eq!(decide(&statement, &request), expected, "{condition}");
            }
        }
    }

    #[test]
    fn policies_keep_to_the_quotas_of_their_service() {
        let document = |statements: Vec<Value>| json!({"Version": "2012-10-17", "Statement": statements}).to_string();
        let statement = |actions: usize, principals: usize| {
            json!({
                "Effect": "Allow", "Resource": TOPIC,
                "Principal": {"AWS": (0..principals).map(|i| format!("{i:012}")).collect::<Vec<_>>()},
                "Action": SNS_ACTIONS[..actions].iter().map(|name| format!("sns:{name}")).collect::<Vec<_>>(),
            })
        };
        let statements = |count: usize| {
            document(
                (0..count)
                    .map(|i| {
                        let mut statement = statement(1, 1);
                        statement["Sid"] = json!(i.to_string());
                        statement
                    })
                    .collect(),
            )
        };
        assert!(Policy::of_queue(&statements(20)).is_ok() && Policy::of_topic(&statements(100), TOPIC).is_ok());
        assert_eq!(Policy::of_queue(&statements(21)).unwrap_err(), Refusal::Statements { count: 21, quota: 20 });
        assert_eq!(
            Policy::of_topic(&statements(101), TOPIC).unwrap_err(),
            Refusal::Statements { count: 101, quota: 100 }
        );
        assert!(Policy::of_queue(&document(vec![statement(7, 50)])).is_ok());
        assert!(Policy::of_queue(&document(vec![statement(8, 1)])).is_err());
        assert!(Policy::of_queue(&document(vec![statement(1, 51)])).is_err());
        assert!(Policy::of_topic(&document(vec![statement(20, 200)]), TOPIC).is_ok());
        assert!(Policy::of_topic(&document(vec![statement(1, 201)]), TOPIC).is_err());
        let padded = |length: usize| format!("{:<length$}", statements(1));
        assert!(Policy::of_queue(&padded(8192)).is_ok());
        assert_eq!(Policy::of_queue(&padded(8193)).unwrap_err(), Refusal::Bytes { count: 8193, quota: 8192 });
        assert!(Policy::of_topic(&padded(30_720), TOPIC).is_ok() && Policy::of_topic(&padded(30_721), TOPIC).is_err());
        let conditions = |count: usize| {
            let keys: serde_json::Map<_, _> = (0..count).map(|i| (format!("aws:Key{i}"), json!("x"))).collect();
            let mut statement = statement(1, 1);
            statement["Condition"] = json!({"StringEquals": keys});
            document(vec![statement])
        };
        assert!(Policy::of_queue(&conditions(10)).is_ok() && Policy::of_queue(&conditions(11)).is_err());
    }

    #[test]
    fn the_policy_of_a_topic_is_about_that_topic() {
        let document = |resource: Value| {
            json!({"Statement": {"Effect": "Allow", "Principal": "*", "Action": "sns:Publish", "Resource": resource}})
                .to_string()
        };
        for resource in [json!(TOPIC), json!([TOPIC]), json!("*"), json!("arn:aws:sns:*:222222222222:orders")] {
            assert!(Policy::of_topic(&document(resource.clone()), TOPIC).is_ok(), "{resource}");
        }
        let statement = |id: &str| json!({"Sid": id, "Effect": "Allow", "Principal": "*", "Action": "sns:Publish", "Resource": TOPIC});
        let two = |second: &str| {
            Policy::of_topic(&json!({"Statement": [statement("1"), statement(second)]}).to_string(), TOPIC)
        };
        assert!(two("2").is_ok());
        assert_eq!(two("1").unwrap_err(), Refusal::Sns("Every policy statement must have a unique ID"));
        assert_eq!(
            Policy::of_topic(&document(json!([TOPIC, "*"])), TOPIC).unwrap_err(),
            Refusal::Sns("Policy statement must apply to a single resource!")
        );
        for resource in [json!(format!("{TOPIC}-2")), json!([TOPIC, "*"]), json!([])] {
            assert!(Policy::of_topic(&document(resource.clone()), TOPIC).is_err(), "{resource}");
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
        let complete = json!({"Effect": "Allow", "Principal": "*", "Action": "a", "Resource": "*"});
        let parse = |document: Value| Policy::parse(&document.to_string(), Service::Sns);
        assert!(parse(json!({"Statement": complete})).is_ok());
        for document in [
            json!("text"),
            json!({"Version": "2012-10-17"}),
            json!({"Version": "2012-10-17", "Statement": []}),
            json!({"Statement": ["text"]}),
            json!({"Version": "2020-01-01", "Statement": complete}),
            json!({"Version": 2012, "Statement": complete}),
        ] {
            assert!(parse(document.clone()).is_err(), "{document}");
        }
        // `null` leaves the element out.
        for change in [
            json!({"Effect": null}),
            json!({"Effect": "allow"}),
            json!({"Principal": null}),
            json!({"Principal": "222222222222"}),
            json!({"Principal": {"Aws": "*"}}),
            json!({"Principal": {"AWS": []}}),
            json!({"Principal": {"AWS": "arn:aws:iam::222222222222:role/*"}}),
            json!({"Principal": null, "NotPrincipal": {"AWS": "222222222222"}}),
            json!({"Action": null}),
            json!({"Action": []}),
            json!({"Action": null, "NotAction": []}),
            json!({"NotAction": "b"}),
            json!({"Resource": null}),
            json!({"Resource": []}),
            json!({"Condition": {"Equals": {"a": "b"}}}),
            json!({"Condition": {"StringEquals": "b"}}),
        ] {
            let mut statement = complete.as_object().unwrap().clone();
            statement.extend(change.as_object().unwrap().clone());
            statement.retain(|_, value| !value.is_null());
            assert!(parse(json!({"Statement": statement})).is_err(), "{change}");
        }
        assert!(Policy::parse("{", Service::Sns).is_err());
    }

    #[test]
    fn a_statement_of_a_queue_without_a_principal_or_an_action_allows_nothing() {
        // SQS takes both (docs/parity X7).
        let whole = json!({"Effect": "Allow", "Principal": "*", "Action": "sqs:*", "Resource": QUEUE});
        assert_eq!(decide(&whole, &DELIVERY), Decision::Allowed);
        for missing in ["Principal", "Action"] {
            for effect in ["Allow", "Deny"] {
                let mut statement = whole.clone();
                statement["Effect"] = json!(effect);
                statement.as_object_mut().unwrap().remove(missing);
                assert_eq!(decide(&statement, &DELIVERY), Decision::NotAllowed, "{statement}");
                assert_eq!(decide(&json!([statement, whole]), &DELIVERY), Decision::Allowed, "{statement}");
            }
        }
    }

    #[test]
    fn the_policy_of_a_topic_names_actions_that_topics_have() {
        // docs/parity X7
        for (action, accepted) in [
            (json!("sns:Publish"), true),
            (json!("SNS:Subscribe"), true),
            (json!(["sns:GetTopicAttributes", "sns:Receive"]), true),
            // Not asked: SNS may refuse these too.
            (json!("sns:TagResource"), true),
            (json!("sns:Get*"), true),
            (json!("*"), false),
            (json!("sns:*"), false),
            (json!("sns:Unsubscribe"), false),
            (json!("sns:NoSuchAction"), false),
            (json!("sqs:SendMessage"), false),
            (json!(["sns:Publish", "sns:Unsubscribe"]), false),
        ] {
            let document =
                json!({"Statement": {"Effect": "Allow", "Principal": "*", "Action": action, "Resource": TOPIC}});
            let refusal = Policy::of_topic(&document.to_string(), TOPIC).err();
            let expected = Refusal::Sns("Policy statement action out of service scope!");
            assert_eq!(refusal, (!accepted).then_some(expected), "{action}");
        }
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

    /// Statements built of the parts a queue's policy may have, right and wrong ones for `DELIVERY`.
    fn statements() -> impl proptest::strategy::Strategy<Value = Value> {
        use proptest::prelude::*;
        let part = |options: &[Value]| proptest::sample::select(options.to_vec());
        let sns = "sns.amazonaws.com";
        let principals = part(&[
            json!("*"),
            json!({"AWS": "*"}),
            json!({"Service": sns}),
            json!({"Service": ["events.amazonaws.com", sns]}),
            json!({"Service": "events.amazonaws.com"}),
            json!({"AWS": "222222222222"}),
            json!({"AWS": "arn:aws:iam::222222222222:root"}),
        ]);
        let actions = part(&[
            json!("*"),
            json!("sqs:*"),
            json!("SQS:SendMessage"),
            json!("sqs:Send*"),
            json!("sqs:ReceiveMessage"),
            json!(["sqs:ReceiveMessage", "sqs:SendMessage"]),
        ]);
        let resources = part(&[
            json!("*"),
            json!(QUEUE),
            json!("arn:aws:sqs:*:111111111111:*"),
            json!("arn:aws:sqs:us-east-1:111111111111:wor?"),
            json!("arn:aws:sqs:us-east-1:111111111111:other"),
            json!(["arn:aws:sqs:us-east-1:111111111111:other", QUEUE]),
        ]);
        let operators = proptest::sample::select(vec![
            "StringEquals",
            "StringNotEquals",
            "StringEqualsIgnoreCase",
            "StringLike",
            "StringNotLike",
            "ArnEquals",
            "ArnLike",
            "ArnNotEquals",
            "ArnNotLike",
            "ArnEqualsIfExists",
            "StringNotLikeIfExists",
            "Null",
            "Bool",
            "ForAnyValue:ArnLike",
            "ForAllValues:StringEquals",
        ]);
        let keys = proptest::sample::select(vec![
            "aws:SourceArn",
            "AWS:SourceArn",
            "aws:sourceaccount",
            "aws:SourceOwner",
            "aws:PrincipalArn",
            "aws:SecureTransport",
            "aws:SourceOrgID",
        ]);
        let values = part(&[
            json!(TOPIC),
            json!("*"),
            json!("arn:aws:sns:*:222222222222:*"),
            json!("arn:aws:sns:*"),
            json!("arn:aws:sns:us-east-1:222222222222:order?"),
            json!("arn:aws:sns:us-east-1:222222222222:other"),
            json!("222222222222"),
            json!(222_222_222_222_u64),
            json!("111111111111"),
            json!("true"),
            json!(false),
            json!([]),
            json!(["111111111111", "222222222222"]),
            json!(["arn:aws:sns:us-east-1:222222222222:other", TOPIC]),
        ]);
        let conditions = proptest::collection::vec((operators, keys, values), 0..3);
        let rarely = || proptest::bool::weighted(0.1);
        let nots = (rarely(), rarely());
        let missing = (rarely(), rarely());
        (principals, actions, resources, conditions, nots, missing).prop_map(
            |(principal, action, resource, conditions, (not_action, not_resource), (no_principal, no_action))| {
                let mut statement = json!({"Effect": "Allow", "Principal": principal});
                statement[if not_action { "NotAction" } else { "Action" }] = action;
                statement[if not_resource { "NotResource" } else { "Resource" }] = resource;
                for (operator, key, value) in conditions {
                    statement["Condition"][operator][key] = value;
                }
                for (name, missing) in [("Principal", no_principal), ("Action", no_action)] {
                    if missing {
                        statement.as_object_mut().unwrap().remove(name);
                    }
                }
                statement
            },
        )
    }

    proptest::proptest! {
        /// Provisioning adds no statement for a topic that it takes a queue's policy to allow, so what
        /// it takes for allowed must be: SNS drops the messages of a topic that is not.
        #[test]
        fn provisioning_takes_no_topic_for_allowed_that_is_not(
            statements in proptest::collection::vec(statements(), 1..3),
        ) {
            use crate::provision::policy_doc::allows_topic;
            let document = json!({"Version": "2012-10-17", "Statement": statements});
            let policy = Policy::parse(&document.to_string(), Service::Sqs).unwrap();
            if allows_topic(&document, QUEUE, TOPIC) {
                proptest::prop_assert_eq!(policy.decide(&DELIVERY), Decision::Allowed);
            }
        }
    }
}
