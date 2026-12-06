use std::collections::BTreeMap;

use history_domain::{
    Notification, NotificationId, OccurredAt, OwnerId, ParameterKind, ParameterValue, Parameters,
    TypeCode,
};
use uuid::Uuid;

use super::{CodecError, decode, encode};

fn notification(parameters: BTreeMap<String, ParameterValue>, at: &str) -> Notification {
    Notification {
        id: NotificationId::new(Uuid::from_u128(7)),
        owner: OwnerId::new("user-1".to_owned()).unwrap(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse(at.to_owned()).unwrap(),
        parameters: Parameters::new(parameters).unwrap(),
        read: false,
        event_id: None,
        project_id: None,
    }
}

fn kinds(parameters: &Parameters) -> Vec<(String, String)> {
    parameters
        .members()
        .map(|(name, value)| {
            let shown = match value.kind() {
                ParameterKind::Text(text) => format!("s{text}"),
                ParameterKind::Number(text) => format!("n{text}"),
                ParameterKind::Flag(flag) => format!("b{flag}"),
            };
            (name.to_owned(), shown)
        })
        .collect()
}

fn mixed() -> Notification {
    notification(
        BTreeMap::from([
            (
                "amount".to_owned(),
                ParameterValue::number("12.50e1".to_owned()).unwrap(),
            ),
            ("paid".to_owned(), ParameterValue::flag(true)),
            ("late".to_owned(), ParameterValue::flag(false)),
            (
                "note".to_owned(),
                ParameterValue::text("a:b\n12:\u{e9}\u{1f600}".to_owned()).unwrap(),
            ),
            (
                "empty".to_owned(),
                ParameterValue::text(String::new()).unwrap(),
            ),
        ]),
        "2026-11-14T12:00:00.123456789Z",
    )
}

#[test]
fn a_body_reads_back_to_what_was_written() {
    let original = mixed();

    let body = decode(&encode(&original)).unwrap();

    assert_eq!(body.type_code, original.type_code);
    assert_eq!(
        body.occurred_at.unix_millis(),
        original.occurred_at.unix_millis()
    );
    assert_eq!(body.occurred_at.as_str(), "2026-11-14T12:00:00.123Z");
    assert_eq!(kinds(&body.parameters), kinds(&original.parameters));
}

#[test]
fn a_notification_without_parameters_round_trips() {
    let original = notification(BTreeMap::new(), "2026-11-14T12:00:00Z");

    let body = decode(&encode(&original)).unwrap();

    assert_eq!(body.parameters.len(), 0);
}

#[test]
fn the_body_starts_with_its_version_and_holds_no_owner() {
    let bytes = encode(&mixed());
    let text = String::from_utf8(bytes).unwrap();

    assert!(text.starts_with("1:1"));
    assert!(!text.contains("user-1"));
}

/// A small deterministic generator: the same notifications on every run.
struct Generator(u64);

impl Generator {
    fn next(&mut self, bound: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33).checked_rem(bound).unwrap_or(0)
    }

    fn text(&mut self) -> String {
        const ALPHABET: [char; 8] = ['a', 'Z', '0', ':', '\n', '\u{e9}', '\u{4e2d}', '\u{1f600}'];
        let length = self.next(12);
        (0..length)
            .map(|_| ALPHABET[usize::try_from(self.next(8)).unwrap()])
            .collect()
    }

    fn value(&mut self) -> ParameterValue {
        match self.next(3) {
            0 => ParameterValue::text(self.text()).unwrap(),
            1 => {
                ParameterValue::number(format!("-{}.{}", self.next(1000), self.next(1000))).unwrap()
            }
            _ => ParameterValue::flag(self.next(2) == 1),
        }
    }
}

#[test]
fn generated_notifications_round_trip() {
    let mut generator = Generator(42);
    for round in 0..300 {
        let mut parameters = BTreeMap::new();
        for index in 0..generator.next(6) {
            parameters.insert(format!("p{index}"), generator.value());
        }
        let seconds = 1_700_000_000 + generator.next(100_000_000);
        let at = OccurredAt::from_instant(
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds),
        );
        let original = notification(parameters, at.as_str());

        let body = decode(&encode(&original)).unwrap();

        assert_eq!(
            kinds(&body.parameters),
            kinds(&original.parameters),
            "round {round}"
        );
        assert_eq!(body.occurred_at, at, "round {round}");
    }
}

#[test]
fn every_truncation_of_a_body_is_refused() {
    let bytes = encode(&mixed());

    for end in 0..bytes.len() {
        assert!(decode(&bytes[..end]).is_err(), "prefix of {end} bytes");
    }
}

#[test]
fn the_tombstone_is_no_body() {
    assert_eq!(decode(b""), Err(CodecError::Shape));
}

#[test]
fn trailing_bytes_are_refused() {
    let mut bytes = encode(&mixed());
    bytes.push(b'x');

    assert_eq!(decode(&bytes), Err(CodecError::Shape));
}

#[test]
fn another_version_is_refused() {
    assert_eq!(decode(b"1:21:0"), Err(CodecError::Version));
}

#[test]
fn a_length_that_is_no_number_is_refused() {
    assert_eq!(decode(b"x:1"), Err(CodecError::Shape));
    assert_eq!(decode(b":1"), Err(CodecError::Shape));
    assert_eq!(decode(b"-1:1"), Err(CodecError::Shape));
    assert_eq!(decode(b"1"), Err(CodecError::Shape));
}

#[test]
fn a_length_with_a_sign_is_refused_even_when_it_parses() {
    let mut bytes = b"+".to_vec();
    bytes.extend(encode(&mixed()));

    assert_eq!(decode(&bytes), Err(CodecError::Shape));
}

#[test]
fn a_length_beyond_the_body_or_the_digits_is_refused() {
    assert_eq!(decode(b"9:1"), Err(CodecError::Shape));
    assert_eq!(decode(b"123456789:1"), Err(CodecError::Shape));
    assert_eq!(decode(b"99999999:1"), Err(CodecError::Shape));
}

#[test]
fn a_field_that_is_no_utf8_is_refused() {
    assert_eq!(decode(b"1:1\x31:\xff"), Err(CodecError::Value));
}

#[test]
fn a_time_that_is_no_number_is_refused() {
    assert_eq!(decode(b"1:11:x10:order.paid1:0"), Err(CodecError::Value));
}

#[test]
fn a_time_beyond_the_calendar_is_clamped_by_the_domain() {
    let body = decode(b"1:120:1844674407370955161510:order.paid1:0").unwrap();

    assert_eq!(body.occurred_at.as_str(), "9999-12-31T23:59:59.999Z");
}

#[test]
fn a_type_code_the_domain_refuses_is_refused() {
    assert_eq!(decode(b"1:11:05:Order1:0"), Err(CodecError::Value));
}

#[test]
fn a_parameter_the_domain_refuses_is_refused() {
    let valid = b"1:11:010:order.paid1:1";
    let with = |parameter: &[u8]| [valid.as_slice(), parameter].concat();

    assert!(decode(&with(b"1:a1:s1:x")).is_ok());
    assert_eq!(decode(&with(b"1:A1:s1:x")), Err(CodecError::Value));
    assert_eq!(decode(&with(b"1:a1:q1:x")), Err(CodecError::Value));
    assert_eq!(decode(&with(b"1:a1:n3:abc")), Err(CodecError::Value));
    assert_eq!(decode(&with(b"1:a1:b1:2")), Err(CodecError::Value));
    assert_eq!(decode(&with(b"1:a1:s1:\x00")), Err(CodecError::Value));
}

#[test]
fn a_parameter_count_beyond_the_fields_is_refused() {
    assert_eq!(decode(b"1:11:010:order.paid1:2"), Err(CodecError::Shape));
}

#[test]
fn a_count_that_is_no_number_is_refused() {
    assert_eq!(decode(b"1:11:010:order.paid1:x"), Err(CodecError::Value));
}
