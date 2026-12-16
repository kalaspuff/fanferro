//! Text and attribute rules, and the parsers of names and timestamps the envelopes use.

use proptest::prelude::*;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use super::{any_attribute, any_time};
use crate::envelope::decode_tomodachi_topic;
use crate::types::arn::{Arn, parse_queue_url};
use crate::types::attributes::{number_within_range, significant_digits, validate_attribute_name};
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
        let _ = number_within_range(&name);
    }

    #[test]
    fn significant_digits_ignore_zeros_around_them(digits in "[1-9]([0-9]{0,40}[1-9])?", zeros in 0usize..5, point in any::<bool>()) {
        let padded = format!("{}{}{}", "0".repeat(zeros), digits, if point { format!(".{}", "0".repeat(zeros)) } else { String::new() });
        prop_assert_eq!(significant_digits(&padded), Some(digits.len()));
    }

    #[test]
    fn numbers_within_range_agree_with_their_float_value(
        digits in "[1-9][0-9]{0,37}",
        exponent in -200i64..200,
        negative in any::<bool>(),
        leading in 0usize..3,
        point in 0usize..40,
    ) {
        // #361: away from the bounds, a float tells the order of magnitude well enough.
        let point = point.min(digits.len());
        let text = format!(
            "{}{}{}.{}E{}",
            if negative { "-" } else { "" },
            "0".repeat(leading),
            &digits[..point],
            &digits[point..],
            exponent
        );
        let magnitude = text.parse::<f64>().unwrap().abs().log10().floor();
        prop_assume!(magnitude.is_finite() && (magnitude - 126.0).abs() > 1.0 && (magnitude + 128.0).abs() > 1.0);
        prop_assert_eq!(number_within_range(&text), (-128.0..126.0).contains(&magnitude), "{}", text);
    }

    #[test]
    fn numbers_at_the_bounds_are_within_range(zeros in 0usize..4, negative in any::<bool>()) {
        let sign = if negative { "-" } else { "" };
        let zeros = "0".repeat(zeros);
        for (text, within) in [
            (format!("{sign}1.{zeros}E+126"), true),
            (format!("{sign}{zeros}1E-128"), true),
            (format!("{sign}1.{zeros}1E+126"), false),
            (format!("{sign}9.{zeros}9E-129"), false),
            (format!("{sign}0.{zeros}E+9999"), true),
        ] {
            prop_assert_eq!(number_within_range(&text), within, "{}", text);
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
