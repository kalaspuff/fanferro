//! SNS filter policies of the memory broker: any policy parses or is refused without a panic, and
//! the operators match what a straightforward model of SNS's rules says.

use proptest::prelude::*;
use serde_json::{Value, json};

use super::{any_attributes, any_body, any_json};
use crate::backend::memory::filter_policy::{FilterPolicy, FilterScope};
use crate::types::{AttributeValue, MessageAttributes};

/// Short strings over a small alphabet, so that values and patterns often overlap.
fn word() -> impl Strategy<Value = String> {
    "[ab*\\\\é]{0,6}"
}

fn plain_word() -> impl Strategy<Value = String> {
    "[abé]{0,5}"
}

/// A message with the string attribute `key` (and another one, so that it is never without any).
fn with_key(value: Option<AttributeValue>) -> MessageAttributes {
    let mut attributes = MessageAttributes::from([("other".to_string(), AttributeValue::string("x"))]);
    if let Some(value) = value {
        attributes.insert("key".into(), value);
    }
    attributes
}

fn policy(policy: &Value) -> FilterPolicy {
    FilterPolicy::parse(&policy.to_string(), FilterScope::MessageAttributes).unwrap()
}

/// Reference glob matching: `*` matches any characters (no escapes).
fn glob(pattern: &[char], text: &[char]) -> bool {
    match pattern.split_first() {
        None => text.is_empty(),
        Some(('*', rest)) => (0..=text.len()).any(|skip| glob(rest, &text[skip..])),
        Some((c, rest)) => text.first() == Some(c) && glob(rest, &text[1..]),
    }
}

proptest! {
    #[test]
    fn any_policy_parses_and_matches_without_panicking(
        document in any_json(),
        attributes in any_attributes(),
        body in any_body(),
    ) {
        let text = document.to_string();
        let body = String::from_utf8_lossy(&body);
        for scope in [FilterScope::MessageAttributes, FilterScope::MessageBody] {
            if let Ok(policy) = FilterPolicy::parse(&text, scope) {
                let _ = policy.matches(&attributes, &body);
                let _ = policy.matches(&attributes, &text);
            }
        }
    }

    #[test]
    fn operator_policies_parse_and_match_without_panicking(
        key in "[a-z]{1,3}",
        operator in proptest::sample::select(&[
            "prefix", "suffix", "equals-ignore-case", "wildcard", "cidr", "numeric", "exists", "anything-but", "other",
        ][..]),
        argument in any_json(),
        attributes in any_attributes(),
        body in any_json(),
    ) {
        let text = json!({ key: [{ operator: argument }] }).to_string();
        let body = body.to_string();
        for scope in [FilterScope::MessageAttributes, FilterScope::MessageBody] {
            if let Ok(policy) = FilterPolicy::parse(&text, scope) {
                let _ = policy.matches(&attributes, &body);
            }
        }
    }

    #[test]
    fn exact_values_match_equal_strings(values in proptest::collection::vec(plain_word(), 1..4), value in plain_word()) {
        let matches = policy(&json!({ "key": values })).matches(&with_key(Some(AttributeValue::string(&value))), "");
        prop_assert_eq!(matches, values.contains(&value));
        let absent = policy(&json!({ "key": values })).matches(&with_key(None), "");
        prop_assert!(!absent);
    }

    #[test]
    fn anything_but_matches_other_strings(values in proptest::collection::vec(plain_word(), 1..4), value in plain_word()) {
        let policy = policy(&json!({ "key": [{ "anything-but": values }] }));
        prop_assert_eq!(policy.matches(&with_key(Some(AttributeValue::string(&value))), ""), !values.contains(&value));
        prop_assert!(!policy.matches(&with_key(None), ""), "anything-but needs the key");
    }

    #[test]
    fn prefix_and_suffix_match_like_str(affix in plain_word(), value in plain_word()) {
        let attributes = with_key(Some(AttributeValue::string(&value)));
        prop_assert_eq!(policy(&json!({ "key": [{ "prefix": affix }] })).matches(&attributes, ""), value.starts_with(&affix));
        prop_assert_eq!(policy(&json!({ "key": [{ "suffix": affix }] })).matches(&attributes, ""), value.ends_with(&affix));
        prop_assert_eq!(
            policy(&json!({ "key": [{ "anything-but": { "prefix": affix } }] })).matches(&attributes, ""),
            !value.starts_with(&affix)
        );
        prop_assert_eq!(
            policy(&json!({ "key": [{ "equals-ignore-case": affix.to_uppercase() }] })).matches(&attributes, ""),
            value.to_lowercase() == affix.to_lowercase()
        );
    }

    #[test]
    fn wildcards_match_like_a_glob(pattern in word(), value in "[abé]{0,8}") {
        let parsed = FilterPolicy::parse(&json!({ "key": [{ "wildcard": pattern }] }).to_string(), FilterScope::MessageAttributes);
        let Ok(parsed) = parsed else { return Ok(()) };
        // Escapes as the reference does not know them: `\*` is a literal star, `\\` a backslash.
        if pattern.contains('\\') {
            return Ok(());
        }
        let matches = parsed.matches(&with_key(Some(AttributeValue::string(&value))), "");
        let pattern: Vec<char> = pattern.chars().collect();
        let value: Vec<char> = value.chars().collect();
        prop_assert_eq!(matches, glob(&pattern, &value));
    }

    #[test]
    fn numeric_ranges_match_numbers_between_their_bounds(
        low in -1000i64..1000,
        width in 1i64..1000,
        low_inclusive in any::<bool>(),
        high_inclusive in any::<bool>(),
        value in -2000i64..2000,
        scale in proptest::sample::select(&[1.0, 0.001, 0.00001, 1000.0][..]),
    ) {
        let (lower, upper) = (low as f64 * scale, (low + width) as f64 * scale);
        let range = json!([
            if low_inclusive { ">=" } else { ">" }, lower, if high_inclusive { "<=" } else { "<" }, upper,
        ]);
        let number = value as f64 * scale;
        let attributes = with_key(Some(AttributeValue::number(number.to_string())));
        let matches = policy(&json!({ "key": [{ "numeric": range }] })).matches(&attributes, "");
        let above = value > low || (low_inclusive && value == low);
        let below = value < low + width || (high_inclusive && value == low + width);
        prop_assert_eq!(matches, above && below, "{} in {}", number, range);
        let equal = policy(&json!({ "key": [{ "numeric": ["=", lower] }] })).matches(&attributes, "");
        prop_assert_eq!(equal, value == low);
    }

    #[test]
    fn exists_sees_present_keys(value in proptest::option::of(plain_word()), expected in any::<bool>()) {
        let attributes = with_key(value.clone().map(AttributeValue::string));
        let matches = policy(&json!({ "key": [{ "exists": expected }] })).matches(&attributes, "");
        let present = value.is_some_and(|value| !value.is_empty());
        prop_assert_eq!(matches, present == expected);
    }

    #[test]
    fn or_matches_when_an_alternative_does(
        first in proptest::collection::vec(plain_word(), 1..3),
        second in proptest::collection::vec(plain_word(), 1..3),
        value in plain_word(),
        other in plain_word(),
    ) {
        let mut attributes = with_key(Some(AttributeValue::string(&value)));
        attributes.insert("second".into(), AttributeValue::string(&other));
        let either = policy(&json!({ "$or": [{ "key": first }, { "second": second }] })).matches(&attributes, "");
        prop_assert_eq!(either, first.contains(&value) || second.contains(&other));
    }

    #[test]
    fn body_scope_matches_like_attribute_scope(values in proptest::collection::vec(plain_word(), 1..3), value in plain_word(), nested in any::<bool>()) {
        let attributes = with_key(Some(AttributeValue::string(&value)));
        let in_attributes = policy(&json!({ "key": values })).matches(&attributes, "");
        let (policy_text, body) = if nested {
            (json!({ "outer": { "key": values } }), json!({ "outer": { "key": value } }))
        } else {
            (json!({ "key": values }), json!({ "key": value, "other": "x" }))
        };
        let in_body = FilterPolicy::parse(&policy_text.to_string(), FilterScope::MessageBody).unwrap();
        prop_assert_eq!(in_body.matches(&MessageAttributes::new(), &body.to_string()), in_attributes);
        // An array in the body matches when one of its elements does.
        let array = json!({ "key": ["zzz", value], "other": "x" });
        if !nested {
            prop_assert_eq!(in_body.matches(&MessageAttributes::new(), &array.to_string()), in_attributes);
        }
    }
}
