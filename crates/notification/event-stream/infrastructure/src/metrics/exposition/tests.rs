use rstest::rstest;

use super::{CONTENT_TYPE, Exposition, Kind};

#[rstest]
#[case::counter(Kind::Counter, "counter")]
#[case::gauge(Kind::Gauge, "gauge")]
#[case::histogram(Kind::Histogram, "histogram")]
fn a_family_names_its_kind(#[case] kind: Kind, #[case] word: &str) {
    let mut out = Exposition::new();
    out.family("things_total", "Things.", kind);
    assert_eq!(
        out.finish(),
        format!("# HELP things_total Things.\n# TYPE things_total {word}\n")
    );
}

#[test]
fn a_sample_without_labels_has_no_braces() {
    let mut out = Exposition::new();
    out.sample("up", &[], &1_u8);
    assert_eq!(out.finish(), "up 1\n");
}

#[test]
fn labels_keep_their_order_and_are_separated_by_commas() {
    let mut out = Exposition::new();
    out.sample("m", &[("a", "1"), ("b", "2"), ("c", "3")], &7_u64);
    assert_eq!(out.finish(), "m{a=\"1\",b=\"2\",c=\"3\"} 7\n");
}

#[test]
fn a_label_value_escapes_backslash_quote_and_line_feed() {
    let mut out = Exposition::new();
    out.sample("m", &[("a", "x\\y\"z\nw")], &1_u8);
    assert_eq!(out.finish(), "m{a=\"x\\\\y\\\"z\\nw\"} 1\n");
}

#[test]
fn help_escapes_backslash_and_line_feed_but_not_quotes() {
    let mut out = Exposition::new();
    out.family("m", "a \"b\"\\c\nd", Kind::Gauge);
    assert_eq!(out.finish(), "# HELP m a \"b\"\\\\c\\nd\n# TYPE m gauge\n");
}

#[test]
fn a_single_family_is_its_header_and_one_sample() {
    let mut out = Exposition::new();
    out.single("ready", "Ready.", Kind::Gauge, &0_u8);
    assert_eq!(
        out.finish(),
        "# HELP ready Ready.\n# TYPE ready gauge\nready 0\n"
    );
}

#[test]
fn the_content_type_names_the_text_format_version() {
    assert_eq!(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8");
}
