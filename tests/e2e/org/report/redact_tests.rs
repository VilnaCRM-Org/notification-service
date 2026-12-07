//! Tests of the redaction of the report (story 3.3b): one test per pattern, and the boundaries of each.

use crate::report::redact::{DATA, MIN_SECRET, Redactor, SECRET, TOKEN, UUID};

/// A token with the shape of a JWT (never a real credential).
fn token() -> String {
    format!(
        "{}.{}.{}",
        "eyJhbGciOiJSUzI1NiJ9", "eyJzdWIiOiJvcmctYWRtaW4ifQ", "c2lnbmF0dXJl-_x"
    )
}

const USER: &str = "0194f0aa-1b2c-7d3e-8f40-5a6b7c8d9e0f";
const PASSWORD: &str = "s3cr3t-scram-password-of-the-run";

fn redactor() -> Redactor {
    Redactor::new([PASSWORD.to_owned()])
}

#[test]
fn a_token_is_redacted_from_every_text_and_every_excerpt() {
    let line = format!("gateway: Authorization: Bearer {} was refused", token());
    for output in [redactor().text(&line), redactor().excerpt(&line)] {
        assert_eq!(
            output,
            format!("gateway: Authorization: Bearer {TOKEN} was refused")
        );
    }
    assert_eq!(
        redactor().text(&token()),
        TOKEN,
        "the whole token, to its end"
    );
}

#[test]
fn only_a_token_shaped_text_is_taken_for_a_token() {
    for plain in [
        "eyJ",
        "eyJabc",
        "eyJabc.def",
        "eyJabc..ghi",
        "xeyJabc.def.ghi",
        "a text about eyJ and nothing else",
    ] {
        assert_eq!(redactor().text(plain), plain, "{plain}");
    }
    assert_eq!(redactor().text("eyJa.b.c next"), format!("{TOKEN} next"));
}

#[test]
fn the_id_of_a_user_is_redacted_from_an_excerpt_and_kept_in_a_field() {
    let line = format!("subject {USER} opened a stream");
    assert_eq!(
        redactor().excerpt(&line),
        format!("subject {UUID} opened a stream")
    );
    assert_eq!(
        redactor().text(&line),
        line,
        "an expected id of a step stays readable"
    );
}

#[test]
fn a_uuid_needs_its_whole_shape_and_stands_alone() {
    for plain in [
        "0194f0aa-1b2c-7d3e-8f40-5a6b7c8d9e0",
        "0194f0aa_1b2c_7d3e_8f40_5a6b7c8d9e0f",
        "0194f0aa-1b2c-7d3e-8f40-5a6b7c8d9e0fa",
        "a0194f0aa-1b2c-7d3e-8f40-5a6b7c8d9e0f",
        "0194f0aa-1b2c-7d3e-8f40-5a6b7c8d9e0g",
    ] {
        assert_eq!(redactor().excerpt(plain), plain, "{plain}");
    }
    assert_eq!(
        redactor().excerpt(&format!("[{USER}]")),
        format!("[{UUID}]"),
        "a bracket is not part of a word"
    );
    assert_eq!(
        redactor().excerpt(&format!("{USER}{USER}")),
        format!("{USER}{USER}"),
        "two ids glued together are one longer word"
    );
}

#[test]
fn the_scram_password_of_the_run_is_redacted_everywhere() {
    let line = format!("sasl password={PASSWORD} rejected");
    for output in [redactor().text(&line), redactor().excerpt(&line)] {
        assert_eq!(output, format!("sasl password={SECRET} rejected"));
    }
    assert_eq!(
        redactor().text(&format!("{PASSWORD}{PASSWORD}")),
        format!("{SECRET}{SECRET}")
    );
}

#[test]
fn a_secret_shorter_than_the_minimum_is_ignored() {
    let short = "x".repeat(MIN_SECRET - 1);
    let long = "x".repeat(MIN_SECRET);
    assert_eq!(
        Redactor::new([short.clone()]).text(&format!("a {short} b")),
        format!("a {short} b")
    );
    assert_eq!(
        Redactor::new([long.clone()]).text(&format!("a {long} b")),
        format!("a {SECRET} b")
    );
    assert_eq!(
        Redactor::new([String::new(), "none".to_owned()]).text("none"),
        "none"
    );
}

#[test]
fn the_data_member_of_an_event_is_redacted_from_an_excerpt_whatever_its_shape() {
    for (line, expected) in [
        (
            r#"{"id":"e1","data":{"message":"a } in a \"string\"","n":[1,{"x":2}]},"type":"crm.broadcast"}"#,
            format!(r#"{{"id":"e1",{DATA},"type":"crm.broadcast"}}"#),
        ),
        (
            r#"event {"data" : "secret text, with a comma","type":"x"}"#,
            format!(r#"event {{{DATA},"type":"x"}}"#),
        ),
        (r#"{"data":[1,2,3]}"#, format!("{{{DATA}}}")),
        (r#"{"data":42,"x":1}"#, format!(r#"{{{DATA},"x":1}}"#)),
        (r#"{"data":null}"#, format!("{{{DATA}}}")),
    ] {
        assert_eq!(redactor().excerpt(line), expected, "{line}");
    }
}

#[test]
fn text_that_only_mentions_data_is_left_alone() {
    for plain in [
        r#"the "database" answered"#,
        r#"{"metadata":{"a":1}}"#,
        "data: not a json member",
        r#""data" without a colon"#,
    ] {
        assert_eq!(redactor().excerpt(plain), plain, "{plain}");
    }
    let field = r#"expected {"data":{"a":1}}"#;
    assert_eq!(
        redactor().text(field),
        field,
        "a field keeps the data that the step compared"
    );
}

#[test]
fn an_unterminated_data_value_is_redacted_to_the_end() {
    assert_eq!(
        redactor().excerpt(r#"{"data":{"a":"b"#),
        format!("{{{DATA}")
    );
}
