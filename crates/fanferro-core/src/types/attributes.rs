//! Message attributes shared by SQS and SNS.
//!
//! SQS and SNS both allow at most [`MAX_ATTRIBUTES`] message attributes per message. Each
//! attribute has a data type (`String`, `Number` or `Binary`, optionally followed by a
//! custom label such as `Number.int`) and a value. Attribute names, types and values all
//! count towards the message size limit.

use std::borrow::Cow;
use std::collections::BTreeMap;

use bytes::Bytes;
use md5::{Digest, Md5};

use crate::error::{Error, Result};
use crate::types::text::is_sqs_safe_text;

/// Maximum number of message attributes per message (SQS and SNS; docs/parity M13).
pub const MAX_ATTRIBUTES: usize = 100;

/// Maximum length of an attribute name.
pub const MAX_ATTRIBUTE_NAME_LEN: usize = 256;

/// Message attributes keyed by name. A `BTreeMap` keeps them sorted, which is what the
/// SQS MD5 algorithm and deterministic size calculations need.
pub type MessageAttributes = BTreeMap<String, AttributeValue>;

/// The base data type of an attribute.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BaseType {
    /// UTF-8 text.
    String,
    /// A number transported as text.
    Number,
    /// Arbitrary bytes.
    Binary,
}

impl BaseType {
    /// The AWS name of the base type.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::String => "String",
            Self::Number => "Number",
            Self::Binary => "Binary",
        }
    }
}

/// The value of an attribute: text for `String`/`Number`, bytes for `Binary`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum AttributeData {
    /// Text value (used by `String` and `Number` types).
    Text(String),
    /// Binary value (used by `Binary` types).
    Binary(Bytes),
}

/// A single message attribute value with its data type.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AttributeValue {
    /// The plain base types are static strings: creating and cloning them allocates nothing.
    data_type: Cow<'static, str>,
    data: AttributeData,
}

/// `data_type` without an allocation of its own when it is a plain base type.
fn shared_data_type(data_type: String) -> Cow<'static, str> {
    match data_type.as_str() {
        "String" => Cow::Borrowed("String"),
        "Number" => Cow::Borrowed("Number"),
        "Binary" => Cow::Borrowed("Binary"),
        _ => Cow::Owned(data_type),
    }
}

impl AttributeValue {
    /// Creates a `String` attribute.
    pub fn string(value: impl Into<String>) -> Self {
        Self { data_type: Cow::Borrowed("String"), data: AttributeData::Text(value.into()) }
    }

    /// Creates a `Number` attribute from its textual representation.
    pub fn number(value: impl Into<String>) -> Self {
        Self { data_type: Cow::Borrowed("Number"), data: AttributeData::Text(value.into()) }
    }

    /// Creates a `Binary` attribute.
    pub fn binary(value: impl Into<Bytes>) -> Self {
        Self { data_type: Cow::Borrowed("Binary"), data: AttributeData::Binary(value.into()) }
    }

    /// Creates an attribute with an explicit (possibly custom) data type, e.g. `Number.int`.
    ///
    /// The data must match the base type: text for `String`/`Number`, bytes for `Binary`.
    pub fn with_type(data_type: impl Into<String>, data: AttributeData) -> Result<Self> {
        let data_type = shared_data_type(data_type.into());
        let base = parse_base_type(&data_type)?;
        match (base, &data) {
            (BaseType::Binary, AttributeData::Binary(_))
            | (BaseType::String | BaseType::Number, AttributeData::Text(_)) => Ok(Self { data_type, data }),
            (BaseType::Binary, AttributeData::Text(_)) => {
                Err(Error::validation(format!("attribute data type {data_type:?} requires a binary value")))
            }
            _ => Err(Error::validation(format!("attribute data type {data_type:?} requires a text value"))),
        }
    }

    /// The full data type, e.g. `String` or `Number.float`.
    pub fn data_type(&self) -> &str {
        &self.data_type
    }

    /// The base data type.
    pub fn base_type(&self) -> BaseType {
        parse_base_type(&self.data_type).unwrap_or(BaseType::String)
    }

    /// The value.
    pub fn data(&self) -> &AttributeData {
        &self.data
    }

    /// The data type and the value.
    pub fn into_parts(self) -> (String, AttributeData) {
        (self.data_type.into_owned(), self.data)
    }

    /// The text value, if this is a `String` or `Number` attribute.
    pub fn as_text(&self) -> Option<&str> {
        match &self.data {
            AttributeData::Text(text) => Some(text),
            AttributeData::Binary(_) => None,
        }
    }

    /// The binary value, if this is a `Binary` attribute.
    pub fn as_binary(&self) -> Option<&Bytes> {
        match &self.data {
            AttributeData::Binary(bytes) => Some(bytes),
            AttributeData::Text(_) => None,
        }
    }

    /// Number of bytes this value contributes to the message size (type plus value).
    pub fn encoded_len(&self) -> usize {
        self.data_type.len()
            + match &self.data {
                AttributeData::Text(text) => text.len(),
                AttributeData::Binary(bytes) => bytes.len(),
            }
    }

    /// Validates the value against SQS/SNS rules.
    pub fn validate(&self, name: &str) -> Result<()> {
        parse_base_type(&self.data_type)?;
        match &self.data {
            AttributeData::Text(text) => {
                if text.is_empty() {
                    return Err(Error::validation(format!("attribute {name:?} must have a non-empty value")));
                }
                if !is_sqs_safe_text(text) {
                    return Err(Error::validation(format!(
                        "attribute {name:?} contains characters that SQS/SNS do not accept"
                    )));
                }
                if self.base_type() == BaseType::Number && !is_valid_number(text) {
                    return Err(Error::validation(format!("attribute {name:?} is not a valid number: {text:?}")));
                }
                if self.base_type() == BaseType::Number {
                    match sendable_number(text) {
                        Ok(_) => {}
                        Err(NumberRefusal::Precision) => {
                            return Err(Error::validation(format!(
                                "attribute {name:?} has {} significant digits; SQS and SNS accept numbers of at most {MAX_NUMBER_DIGITS} (send it as a String attribute)",
                                significant_digits(text).unwrap_or_default()
                            )));
                        }
                        Err(NumberRefusal::Range) => {
                            return Err(Error::validation(format!(
                                "attribute {name:?} is out of the range of numbers SQS and SNS accept: zero, or an absolute value from 10^{MIN_NUMBER_EXPONENT} to below 10^{MAX_NUMBER_MAGNITUDE} (send it as a String attribute)"
                            )));
                        }
                    }
                }
            }
            AttributeData::Binary(bytes) => {
                if bytes.is_empty() {
                    return Err(Error::validation(format!("attribute {name:?} must have a non-empty value")));
                }
            }
        }
        Ok(())
    }
}

/// Parses the base type out of a data type such as `Number.int`.
pub fn parse_base_type(data_type: &str) -> Result<BaseType> {
    let (base, label) = match data_type.split_once('.') {
        Some((base, label)) => (base, Some(label)),
        None => (data_type, None),
    };
    if let Some(label) = label
        && (label.is_empty() || label.len() > 256)
    {
        return Err(Error::validation(format!("invalid attribute data type {data_type:?}")));
    }
    match base {
        "String" => Ok(BaseType::String),
        "Number" => Ok(BaseType::Number),
        "Binary" => Ok(BaseType::Binary),
        _ => Err(Error::validation(format!(
            "invalid attribute data type {data_type:?}; must start with String, Number or Binary"
        ))),
    }
}

/// The most digits SQS and SNS accept in a `Number` value, trailing zeros included (docs/parity M11).
pub const MAX_NUMBER_DIGITS: usize = 38;

/// 10^-128 is the smallest absolute value SQS and SNS accept in a `Number` value, other than zero
/// (docs/parity M12).
pub const MIN_NUMBER_EXPONENT: i64 = -128;

/// `Number` values must be below 10^126 in absolute value (docs/parity M12).
pub const MAX_NUMBER_MAGNITUDE: i64 = 126;

/// Why SQS and SNS refuse a `Number` value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumberRefusal {
    /// More than [`MAX_NUMBER_DIGITS`] digits, counted from the first that is not zero to the last
    /// one written.
    Precision,
    /// 10^126 or more in absolute value, or less than 10^-128; for zero, an exponent as far out.
    Range,
}

/// A decimal number as SQS and SNS read it, which is how Java's `BigDecimal` does: an integer of
/// `digits`, zeros at its end included, times 10^-`scale`.
struct Decimal<'a> {
    negative: bool,
    /// The digits before and after the decimal point, as written.
    whole: &'a str,
    fraction: &'a str,
    scale: i64,
}

impl<'a> Decimal<'a> {
    fn parse(text: &'a str) -> Option<Self> {
        let unsigned = text.strip_prefix(['-', '+']).unwrap_or(text);
        let (mantissa, exponent_text) = match unsigned.split_once(['e', 'E']) {
            Some((mantissa, exponent)) => (mantissa, Some(exponent)),
            None => (unsigned, None),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let is_digits = |part: &str| part.bytes().all(|byte| byte.is_ascii_digit());
        if (whole.is_empty() && fraction.is_empty()) || !is_digits(whole) || !is_digits(fraction) {
            return None;
        }
        let exponent = match exponent_text {
            None => 0,
            Some(exponent) => {
                let digits = exponent.strip_prefix(['-', '+']).unwrap_or(exponent);
                if digits.is_empty() || !is_digits(digits) {
                    return None;
                }
                // Exponents beyond any range saturate: 10^18 is as far out as 10^999.
                let value = digits.parse::<i64>().unwrap_or(i64::MAX).min(i64::MAX / 4);
                if exponent.starts_with('-') { -value } else { value }
            }
        };
        Some(Self { negative: text.starts_with('-'), whole, fraction, scale: fraction.len() as i64 - exponent })
    }

    /// The digits without the zeros in front; empty for zero.
    fn digits(&self) -> String {
        format!("{}{}", self.whole, self.fraction).trim_start_matches('0').to_owned()
    }
}

/// Whether `digits` times 10^-`scale` is a number SQS and SNS take.
fn refusal(digits: usize, scale: i64) -> Option<NumberRefusal> {
    let precision = digits.max(1); // of zero, too
    // Of the first digit: 1.5E-128 is within range, though it has 129 decimal places.
    let exponent = precision as i64 - scale - 1;
    if precision > MAX_NUMBER_DIGITS {
        Some(NumberRefusal::Precision)
    } else if !(MIN_NUMBER_EXPONENT..MAX_NUMBER_MAGNITUDE).contains(&exponent) {
        Some(NumberRefusal::Range)
    } else {
        None
    }
}

/// Why SQS and SNS refuse the `Number` value `text` as it is written; `None` when they take it, or
/// when it is no decimal number.
///
/// The rule fits every value probed on AWS (docs/parity M11, M12). It is on the text rather than on
/// the value: 10^40 passes as `1E+40` and not with 40 zeros, `0` passes and `0E-200` does not.
/// [`sendable_number`] finds a form that passes.
pub fn number_refusal(text: &str) -> Option<NumberRefusal> {
    let number = Decimal::parse(text)?;
    refusal(number.digits().len(), number.scale)
}

/// The `Number` value `text` in a form SQS and SNS take: as it is where they take it so and it is
/// written with at most 38 digits, or else an equal value without the zeros at its end, with an
/// exponent when it takes more than 38 digits without one (10^40 as `1E+40`, `0E-200` as `0`). The
/// refusal when there is none.
///
/// Borrowed when `text` stays as it is, as does text that is no decimal number.
pub fn sendable_number(text: &str) -> std::result::Result<Cow<'_, str>, NumberRefusal> {
    let Some(number) = Decimal::parse(text) else { return Ok(Cow::Borrowed(text)) };
    let digits = number.digits();
    // SQS returns 1E-128 written out: kept so, a copy of a received message would outgrow it.
    let short = number.whole.len() + number.fraction.len() <= MAX_NUMBER_DIGITS;
    if short && refusal(digits.len(), number.scale).is_none() {
        return Ok(Cow::Borrowed(text));
    }
    if digits.is_empty() {
        return Ok(Cow::Owned("0".to_owned()));
    }
    let significant = digits.trim_end_matches('0');
    let scale = number.scale - (digits.len() - significant.len()) as i64;
    if let Some(refusal) = refusal(significant.len(), scale) {
        return Err(refusal);
    }
    let sign = if number.negative { "-" } else { "" };
    let length = significant.len() as i64;
    // Plain notation where it takes no more than 38 digits. The cast is of 0..=38.
    let plain = |count: i64| "0".repeat(count as usize);
    Ok(Cow::Owned(if (-(MAX_NUMBER_DIGITS as i64 - length)..=0).contains(&scale) {
        format!("{sign}{significant}{}", plain(-scale))
    } else if (1..length).contains(&scale) {
        let (whole, fraction) = significant.split_at((length - scale) as usize);
        format!("{sign}{whole}.{fraction}")
    } else if (length..MAX_NUMBER_DIGITS as i64).contains(&scale) {
        format!("{sign}0.{}{significant}", plain(scale - length))
    } else {
        format!("{sign}{significant}E{:+}", -scale)
    }))
}

/// How many significant digits a decimal number has (leading and trailing zeros do not count);
/// `None` when `text` is no decimal number.
pub fn significant_digits(text: &str) -> Option<usize> {
    Decimal::parse(text).map(|number| number.digits().trim_end_matches('0').len().max(1))
}

/// Rewrites the `Number` values that SQS and SNS would refuse as they are written to equal ones
/// they take (see [`sendable_number`]); those without one stay, for [`validate_attributes`] to
/// refuse.
///
/// For every message sent, received ones that are sent on included: SQS writes numbers out in full,
/// so what it returns for `1E+40` it would not take back.
pub fn make_numbers_sendable(attributes: &mut MessageAttributes) {
    for value in attributes.values_mut() {
        if value.base_type() == BaseType::Number
            && let AttributeData::Text(text) = &value.data
            && let Ok(Cow::Owned(sendable)) = sendable_number(text)
        {
            value.data = AttributeData::Text(sendable);
        }
    }
}

fn is_valid_number(text: &str) -> bool {
    let trimmed = text.trim();
    !trimmed.is_empty() && trimmed.len() == text.len() && trimmed.parse::<f64>().is_ok_and(f64::is_finite)
}

/// Validates an attribute name against SQS/SNS rules.
pub fn validate_attribute_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > MAX_ATTRIBUTE_NAME_LEN {
        return Err(Error::validation(format!(
            "attribute name {name:?} must be 1-{MAX_ATTRIBUTE_NAME_LEN} characters"
        )));
    }
    if !name.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.')) {
        return Err(Error::validation(format!(
            "attribute name {name:?} may only contain letters, digits, '_', '-' and '.'"
        )));
    }
    if name.starts_with('.') || name.ends_with('.') || name.contains("..") {
        return Err(Error::validation(format!(
            "attribute name {name:?} must not start or end with '.' or contain '..'"
        )));
    }
    let lower = name.to_ascii_lowercase();
    if lower.starts_with("aws.") || lower.starts_with("amazon.") {
        return Err(Error::validation(format!("attribute name {name:?} uses a reserved prefix (AWS. / Amazon.)")));
    }
    Ok(())
}

/// Validates a full attribute map (names, values and count).
pub fn validate_attributes(attributes: &MessageAttributes) -> Result<()> {
    if attributes.len() > MAX_ATTRIBUTES {
        return Err(Error::validation(format!(
            "a message can carry at most {MAX_ATTRIBUTES} attributes, fanferro's own included, got {} (SQS refuses more, and SNS drops the message for raw subscriptions); send the data in the body",
            attributes.len(),
        )));
    }
    validate_each_attribute(attributes)
}

/// Validates the names and values of attributes, however many there are.
pub fn validate_each_attribute(attributes: &MessageAttributes) -> Result<()> {
    for (name, value) in attributes {
        validate_attribute_name(name)?;
        value.validate(name)?;
    }
    Ok(())
}

/// Number of bytes the attributes contribute to the message size (names, types and values).
pub fn attributes_encoded_len(attributes: &MessageAttributes) -> usize {
    attributes.iter().map(|(name, value)| name.len() + value.encoded_len()).sum()
}

/// Computes the MD5 digest SQS reports as `MD5OfMessageAttributes`.
///
/// Algorithm (from the SQS developer guide): for each attribute sorted by name, append the
/// big-endian `u32` length and bytes of the name, the data type, a transport type byte
/// (1 for String/Number, 2 for Binary) and the length-prefixed value.
pub fn md5_of_attributes(attributes: &MessageAttributes) -> String {
    let mut hasher = Md5::new();
    for (name, value) in attributes {
        update_length_prefixed(&mut hasher, name.as_bytes());
        update_length_prefixed(&mut hasher, value.data_type.as_bytes());
        match &value.data {
            AttributeData::Text(text) => {
                hasher.update([1u8]);
                update_length_prefixed(&mut hasher, text.as_bytes());
            }
            AttributeData::Binary(bytes) => {
                hasher.update([2u8]);
                update_length_prefixed(&mut hasher, bytes);
            }
        }
    }
    hex::encode(hasher.finalize())
}

/// Computes the MD5 digest SQS reports as `MD5OfMessageBody`.
pub fn md5_of_body(body: impl AsRef<[u8]>) -> String {
    hex::encode(Md5::digest(body.as_ref()))
}

fn update_length_prefixed(hasher: &mut Md5, bytes: &[u8]) {
    let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
    hasher.update(len.to_be_bytes());
    hasher.update(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_validated() {
        assert!(validate_attribute_name("tenant").is_ok());
        assert!(validate_attribute_name("fanferro.type").is_ok());
        assert!(validate_attribute_name("content-type").is_ok());
        assert!(validate_attribute_name("").is_err());
        assert!(validate_attribute_name(".x").is_err());
        assert!(validate_attribute_name("x.").is_err());
        assert!(validate_attribute_name("a..b").is_err());
        assert!(validate_attribute_name("AWS.trace").is_err());
        assert!(validate_attribute_name("amazon.x").is_err());
        assert!(validate_attribute_name("with space").is_err());
        assert!(validate_attribute_name(&"a".repeat(257)).is_err());
    }

    #[test]
    fn values_are_validated() {
        assert!(AttributeValue::string("x").validate("a").is_ok());
        assert!(AttributeValue::string("").validate("a").is_err());
        assert!(AttributeValue::number("12.5").validate("a").is_ok());
        assert!(AttributeValue::number("-3e5").validate("a").is_ok());
        assert!(AttributeValue::number("nope").validate("a").is_err());
        assert!(AttributeValue::number(" 1").validate("a").is_err());
        assert!(AttributeValue::binary(vec![1, 2]).validate("a").is_ok());
        assert!(AttributeValue::binary(Vec::<u8>::new()).validate("a").is_err());
        assert!(AttributeValue::string("bad\u{0}char").validate("a").is_err());
    }

    #[test]
    fn custom_types() {
        let value = AttributeValue::with_type("Number.int", AttributeData::Text("5".into())).unwrap();
        assert_eq!(value.base_type(), BaseType::Number);
        assert!(AttributeValue::with_type("Binary.png", AttributeData::Text("x".into())).is_err());
        assert!(AttributeValue::with_type("Strange", AttributeData::Text("x".into())).is_err());
        assert!(AttributeValue::with_type("String.", AttributeData::Text("x".into())).is_err());
    }

    #[test]
    fn too_many_attributes() {
        let mut attrs: MessageAttributes = (0..101).map(|i| (format!("a{i}"), AttributeValue::string("v"))).collect();
        let err = validate_attributes(&attrs).unwrap_err();
        assert!(err.to_string().contains("at most 100 attributes, fanferro's own included, got 101"), "{err}");
        attrs.remove("a0");
        validate_attributes(&attrs).unwrap();
    }

    #[test]
    fn encoded_len_counts_names_types_and_values() {
        let mut attrs = MessageAttributes::new();
        attrs.insert("ab".into(), AttributeValue::string("xyz"));
        attrs.insert("n".into(), AttributeValue::binary(vec![0u8; 4]));
        // "ab" + "String" + "xyz" + "n" + "Binary" + 4 bytes
        assert_eq!(attributes_encoded_len(&attrs), 2 + 6 + 3 + 1 + 6 + 4);
    }

    #[test]
    fn md5_of_body_matches_known_value() {
        assert_eq!(md5_of_body("hello"), "5d41402abc4b2a76b9719d911017c592");
    }

    #[test]
    fn md5_of_attributes_matches_aws_reference() {
        // Reference value produced by the AWS SDK algorithm for a single String attribute.
        let mut attrs = MessageAttributes::new();
        attrs.insert("attr".into(), AttributeValue::string("value"));
        let mut hasher = Md5::new();
        hasher.update(4u32.to_be_bytes());
        hasher.update(b"attr");
        hasher.update(6u32.to_be_bytes());
        hasher.update(b"String");
        hasher.update([1u8]);
        hasher.update(5u32.to_be_bytes());
        hasher.update(b"value");
        assert_eq!(md5_of_attributes(&attrs), hex::encode(hasher.finalize()));
    }

    #[test]
    fn numbers_have_at_most_38_significant_digits() {
        // docs/parity M11: SQS refuses more, after the network.
        for (text, digits) in
            [("1.50", 2), ("007", 1), ("100", 1), ("0.000", 1), ("-0.0012", 2), ("1.0E2", 1), ("ten", 0)]
        {
            assert_eq!(significant_digits(text).unwrap_or(0), digits, "{text}");
        }
        let mut attributes = MessageAttributes::new();
        attributes.insert("n".into(), AttributeValue::number("9".repeat(38)));
        validate_attributes(&attributes).unwrap();
        attributes.insert("n".into(), AttributeValue::number(format!("1.{}", "2".repeat(38))));
        let error = validate_attributes(&attributes).unwrap_err().to_string();
        assert!(error.contains("\"n\" has 39 significant digits"), "{error}");
        assert!(error.contains("at most 38"), "{error}");
    }

    #[test]
    fn numbers_are_refused_as_aws_refused_them() {
        // Every value probed on AWS, on SQS and most on SNS, on 2026-10-31 and 2026-12-22
        // (docs/parity M1, M11, M12).
        for text in [
            "007",
            "-0.50",
            "1.0E2",
            "+5",
            "0.000",
            "100",
            ".5",
            "-0",
            "1e-3",
            "12345678901234567890123456789012345678",
            "1E-128",
            "-1E-128",
            "1e+16",
        ] {
            assert_eq!(number_refusal(text), None, "{text}");
            assert_eq!(sendable_number(text), Ok(Cow::Borrowed(text)), "sent as written");
        }
        // The probe of 2026-12-23: the range is one of values, whatever the decimal places, and zeros in
        // front do not count as digits.
        let nines = format!("9.{}E+125", "9".repeat(37));
        let written_out = [
            format!("1{}", "0".repeat(37)),
            format!("1.{}", "0".repeat(37)),
            format!("0.{}1", "0".repeat(127)),
            format!("0.{}15", "0".repeat(127)),
            format!("{}1", "0".repeat(40)),
            format!("0.{}", "0".repeat(40)),
        ];
        let short = ["1E+40", "1E+125", "9.9E+125", &nines, "1.5E-127", "1.5E-128", "0E+40", "0E-128"];
        for text in short.into_iter().chain(written_out.iter().map(String::as_str)) {
            assert_eq!(number_refusal(text), None, "{text}");
        }
        for text in short {
            assert_eq!(sendable_number(text), Ok(Cow::Borrowed(text)), "sent as written");
        }
        for text in ["0E+126", "0E+127", "0E+200", "0E-129"] {
            assert_eq!(number_refusal(text), Some(NumberRefusal::Range), "{text}");
        }
        for text in ["1E+126", "-1E+126", "1E+127", "-1E+127", "1E-129", "0E-200", "1e+300", "1e-300"] {
            assert_eq!(number_refusal(text), Some(NumberRefusal::Range), "{text}");
        }
        let precision = Some(NumberRefusal::Precision);
        assert_eq!(number_refusal("123456789012345678901234567890123456789"), precision);
        for zeros in [38, 39, 125, 126, 127] {
            assert_eq!(number_refusal(&format!("1{}", "0".repeat(zeros))), precision, "trailing zeros count");
        }
        assert_eq!(number_refusal(&format!("1.{}", "0".repeat(38))), precision, "also after the point");
        // No decimal numbers: other checks refuse them.
        for text in ["ten", "", "-", ".", "1e", "1e+", "1.2.3", "1e5e5", "Infinity"] {
            assert_eq!(number_refusal(text), None, "{text}");
            assert_eq!(sendable_number(text), Ok(Cow::Borrowed(text)), "{text}");
        }
    }

    #[test]
    fn numbers_get_an_equal_form_that_aws_takes() {
        let ones = "1".repeat(38);
        for (text, sent) in [
            // Python's str(10**40), and what SQS returns for 1E+40.
            (format!("1{}", "0".repeat(40)), "1E+40"),
            (format!("-1230{}", "0".repeat(40)), "-123E+41"),
            (format!("1{}", "0".repeat(125)), "1E+125"),
            (format!("{ones}0"), &format!("{ones}E+1")),
            ("0E-200".into(), "0"),
            ("-0E+999999999999999999999".into(), "0"),
            (format!("0.{}", "0".repeat(200)), "0"),
            (format!("1.5{}", "0".repeat(40)), "1.5"),
            (format!("0.0015{}", "0".repeat(40)), "0.0015"),
            (format!("20.{}", "0".repeat(40)), "20"),
            (format!("{}7", "0".repeat(40)), "7"),
            (format!("0.{}1", "0".repeat(38)), "1E-39"),
            (format!("-0.{}1", "0".repeat(127)), "-1E-128"),
            (format!("0.{}15", "0".repeat(127)), "15E-129"),
            (format!("0.00{}0000", "7".repeat(35)), &format!("0.00{}", "7".repeat(35))),
        ] {
            assert_eq!(sendable_number(&text).as_deref(), Ok(sent), "{text}");
            assert_eq!(number_refusal(sent), None, "{sent}");
            let mut attributes = MessageAttributes::from([("n".to_owned(), AttributeValue::number(text.clone()))]);
            validate_attributes(&attributes).unwrap();
            make_numbers_sendable(&mut attributes);
            assert_eq!(attributes["n"], AttributeValue::number(sent));
        }
        // The data type stays, and so do other attributes.
        let long = format!("1{}", "0".repeat(40));
        let custom = AttributeValue::with_type("Number.int", AttributeData::Text(long.clone())).unwrap();
        let mut attributes =
            MessageAttributes::from([("n".to_owned(), custom), ("s".to_owned(), AttributeValue::string(long.clone()))]);
        make_numbers_sendable(&mut attributes);
        assert_eq!(attributes["n"].data_type(), "Number.int");
        assert_eq!(attributes["n"].as_text(), Some("1E+40"));
        assert_eq!(attributes["s"].as_text(), Some(long.as_str()));
    }

    #[test]
    fn numbers_without_a_form_that_aws_takes_are_refused() {
        let beyond = format!("1{}", "0".repeat(126));
        for text in ["1E+126", "-10E+125", "1E+127", "1e+300", "1E-129", "9.9E-129", "1e-300", &beyond] {
            assert_eq!(sendable_number(text), Err(NumberRefusal::Range), "{text}");
            let mut attributes = MessageAttributes::from([("n".to_owned(), AttributeValue::number(text))]);
            make_numbers_sendable(&mut attributes);
            assert_eq!(attributes["n"], AttributeValue::number(text), "left for the check to refuse");
            let error = validate_attributes(&attributes).unwrap_err().to_string();
            assert!(error.contains("attribute \"n\" is out of the range"), "{error}");
            assert!(error.contains("from 10^-128 to below 10^126 (send"), "{error}");
            assert!(error.contains("send it as a String attribute"), "{error}");
            assert!(!error.contains(text), "the value is not quoted: {error}");
        }
    }
}
