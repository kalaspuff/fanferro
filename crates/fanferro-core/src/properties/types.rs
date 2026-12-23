//! Text and attribute rules, and the parsers of names and timestamps the envelopes use.

use proptest::prelude::*;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::{any_attribute, any_time};
use crate::envelope::decode_tomodachi_topic;
use crate::types::arn::{Arn, parse_queue_url};
use crate::types::attributes::{number_refusal, sendable_number, significant_digits, validate_attribute_name};
use crate::types::text::{as_sqs_safe_text, is_sqs_safe_char, is_sqs_safe_text};

/// Text with the characters SQS refuses mixed in.
fn awkward_text() -> impl Strategy<Value = String> {
    proptest::collection::vec(
        prop_oneof![
            4 => any::<char>(),
            1 => proptest::sample::select(&['\0', '\u{1}', '\u{1f}', '\t', '\n', '\r', '\u{fffe}', '\u{ffff}', '\u{fffd}', '\u{d7ff}', '\u{e000}'][..]),
        ],
        0..150,
    )
    .prop_map(|chars| chars.into_iter().collect())
}

/// The exact value of a decimal number: sign, digits without zeros around them, decimal places.
fn exact(text: &str) -> (bool, String, i64) {
    let unsigned = text.trim_start_matches(['-', '+']);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let written = format!("{whole}{fraction}");
    let digits = written.trim_end_matches('0');
    let scale = fraction.len() as i64 - (written.len() - digits.len()) as i64 - exponent.parse::<i64>().unwrap();
    let digits = digits.trim_start_matches('0');
    if digits.is_empty() { (false, String::new(), 0) } else { (text.starts_with('-'), digits.to_owned(), scale) }
}

proptest! {
    #[test]
    fn sqs_safe_text_is_text_of_safe_characters(text in awkward_text()) {
        prop_assert_eq!(is_sqs_safe_text(&text), text.chars().all(is_sqs_safe_char));
        prop_assert_eq!(as_sqs_safe_text(text.as_bytes()).is_some(), text.chars().all(is_sqs_safe_char));
    }

    #[test]
    fn any_bytes_are_checked_without_panicking(bytes in proptest::collection::vec(any::<u8>(), 0..200)) {
        if let Some(text) = as_sqs_safe_text(&bytes) {
            prop_assert!(text.chars().all(is_sqs_safe_char));
        }
    }

    #[test]
    fn attributes_validate_without_panicking(name in ".{0,12}", value in any_attribute()) {
        let _ = validate_attribute_name(&name);
        let _ = value.validate(&name);
        let _ = significant_digits(&name);
        let _ = number_refusal(&name);
        let _ = sendable_number(&name);
    }

    #[test]
    fn significant_digits_ignore_zeros_around_them(digits in "[1-9]([0-9]{0,40}[1-9])?", zeros in 0usize..5, point in any::<bool>()) {
        let padded = format!("{}{}{}", "0".repeat(zeros), digits, if point { format!(".{}", "0".repeat(zeros)) } else { String::new() });
        prop_assert_eq!(significant_digits(&padded), Some(digits.len()));
    }

    #[test]
    fn sendable_numbers_keep_their_value_and_are_accepted(
        sign in "[-+]?",
        whole in "0{0,3}[0-9]{0,45}",
        fraction in "(0{0,140})?[0-9]{0,45}0{0,45}",
        exponent in proptest::option::of(-200i64..200),
    ) {
        prop_assume!(!whole.is_empty() || !fraction.is_empty());
        let point = if fraction.is_empty() { "" } else { "." };
        let text = format!(
            "{sign}{whole}{point}{fraction}{}",
            exponent.map(|exponent| format!("E{exponent}")).unwrap_or_default()
        );
        match sendable_number(&text) {
            Ok(sendable) => {
                prop_assert_eq!(exact(&sendable), exact(&text), "{} sent as {}", text, sendable);
                prop_assert_eq!(number_refusal(&sendable), None, "{} sent as {}", text, sendable);
                let mantissa = sendable.split(['e', 'E']).next().unwrap();
                prop_assert!(mantissa.bytes().filter(u8::is_ascii_digit).count() <= 38, "{}", sendable);
                let again = sendable_number(&sendable);
                prop_assert_eq!(again.as_deref(), Ok(&*sendable));
            }
            Err(_) => {
                // Neither the text nor the shortest equal one passes.
                let (_, digits, scale) = exact(&text);
                prop_assert!(number_refusal(&text).is_some(), "{}", text);
                prop_assert!(
                    digits.len() > 38 || !(-128..126).contains(&(digits.len() as i64 - scale - 1)),
                    "{} refused", text
                );
            }
        }
    }

    #[test]
    fn tomodachi_topics_decode_what_tomodachi_encodes(name in "[a-zA-Z0-9.:/ é-]{0,24}") {
        // tomodachi replaces characters SNS does not allow by `___`, their UTF-8 bytes in hex and `_`.
        let encoded: String = name
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' {
                    c.to_string()
                } else {
                    format!("___{}_", hex::encode(c.to_string()))
                }
            })
            .collect();
        prop_assert_eq!(decode_tomodachi_topic(&encoded), name.as_str());
    }

    #[test]
    fn tomodachi_topics_decode_any_text_without_panicking(name in "([a-z_é]|___|[0-9a-f]{2})*") {
        let _ = decode_tomodachi_topic(&name);
    }

    #[test]
    fn timestamps_parse_in_every_layout_aws_writes(time in any_time(), offset_minutes in -720i16..840) {
        let offset = time::UtcOffset::from_whole_seconds(i32::from(offset_minutes) * 60).unwrap();
        let local = time.to_offset(offset);
        let rfc3339 = local.format(&Rfc3339).unwrap();
        prop_assert_eq!(crate::envelope::aws_parse_timestamp(&rfc3339), Some(time));
        // SES and CloudWatch write the offset without a colon.
        let (hours, minutes) = (offset_minutes.abs() / 60, offset_minutes.abs() % 60);
        let sign = if offset_minutes < 0 { '-' } else { '+' };
        let stamp = local.format(time::macros::format_description!(
            "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:6]"
        )).unwrap();
        let without_colon = format!("{stamp}{sign}{hours:02}{minutes:02}");
        prop_assert_eq!(crate::envelope::aws_parse_timestamp(&without_colon), Some(time));
        let spaced = format!("{stamp} {sign}{hours:02}{minutes:02}");
        prop_assert_eq!(crate::envelope::aws_parse_timestamp(&spaced), Some(time));
    }

    #[test]
    fn any_text_parses_as_names_without_panicking(text in ".{0,40}") {
        let _ = crate::envelope::aws_parse_timestamp(&text);
        let snake = crate::envelope::aws_snake_case(&text);
        prop_assert!(!snake.starts_with('_') && !snake.ends_with('_'), "{snake:?}");
        prop_assert!(!snake.contains("__"), "{snake:?}");
        let _ = Arn::parse(&text);
        let _ = parse_queue_url(&text);
        let _ = OffsetDateTime::parse(&text, &Rfc3339);
    }

    #[test]
    fn arns_parse_what_they_print(
        partition in "aws(-cn|-us-gov)?",
        service in "[a-z0-9]{1,8}",
        region in "[a-z0-9-]{0,12}",
        account in "[0-9]{0,12}",
        resource in "[a-zA-Z0-9:/_.-]{1,24}",
    ) {
        let text = format!("arn:{partition}:{service}:{region}:{account}:{resource}");
        let arn = Arn::parse(&text).unwrap();
        prop_assert_eq!(arn.to_string(), text);
        prop_assert_eq!(arn.resource, resource);
    }
}
