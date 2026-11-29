use rstest::rstest;

use super::TraceParent;

const VALID: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[test]
fn a_valid_traceparent_is_kept_as_written() {
    let parent = TraceParent::parse(VALID.as_bytes()).unwrap();

    assert_eq!(parent.as_str(), VALID);
    assert_eq!(parent.to_string(), VALID);
}

#[test]
fn the_unsampled_flag_is_valid_too() {
    assert!(
        TraceParent::parse(b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00").is_some()
    );
}

#[rstest]
#[case::empty("")]
#[case::free_text("hello world")]
#[case::too_short("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0")]
#[case::too_long("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-011")]
#[case::future_version("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")]
#[case::forbidden_version("ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")]
#[case::upper_case("00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01")]
#[case::not_hex_trace("00-4bf92f3577b34da6a3ce929d0e0e473g-00f067aa0ba902b7-01")]
#[case::not_hex_parent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902bz-01")]
#[case::not_hex_flags("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0g")]
#[case::zero_trace("00-00000000000000000000000000000000-00f067aa0ba902b7-01")]
#[case::zero_parent("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01")]
#[case::missing_part("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7")]
#[case::extra_part("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-")]
#[case::wrong_separator("00_4bf92f3577b34da6a3ce929d0e0e4736_00f067aa0ba902b7_01")]
fn anything_else_is_not_a_traceparent(#[case] value: &str) {
    assert_eq!(TraceParent::parse(value.as_bytes()), None);
}

#[test]
fn bytes_that_are_not_utf8_are_not_a_traceparent() {
    assert_eq!(TraceParent::parse(&[0xff, 0xfe, 0x00]), None);
}

#[test]
fn a_multi_byte_character_cannot_pass_for_a_hex_digit() {
    assert_eq!(
        TraceParent::parse("00-4bf92f3577b34da6a3ce929d0e0e47é-00f067aa0ba902b7-01".as_bytes()),
        None
    );
}
