//! `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_TRACES_SAMPLER_ARG`.

use rstest::rstest;

use super::*;

const ENDPOINT_REASON: &str = "must be an http or https URL with a host, without credentials, query or fragment, of at most 2048 characters";
const RATIO_REASON: &str = "must be a number from 0 to 1";

fn configured(endpoint: Option<&str>, ratio: Option<&str>) -> Option<TracingConfig> {
    let args = ServeArgs {
        otel_exporter_otlp_endpoint: endpoint.map(str::to_owned),
        otel_traces_sampler_arg: ratio.map(str::to_owned),
        ..valid()
    };
    Config::from_args(args).unwrap().tracing
}

fn rejected(endpoint: Option<&str>, ratio: Option<&str>) -> Vec<(&'static str, String)> {
    let args = ServeArgs {
        otel_exporter_otlp_endpoint: endpoint.map(str::to_owned),
        otel_traces_sampler_arg: ratio.map(str::to_owned),
        ..valid()
    };
    problems(args)
}

#[test]
fn without_an_endpoint_nothing_is_exported_whatever_the_ratio() {
    assert_eq!(configured(None, None), None);
    assert_eq!(configured(None, Some("0.5")), None);
}

#[test]
fn an_endpoint_enables_the_export_and_the_ratio_defaults_to_all_traces() {
    assert_eq!(
        configured(Some("http://collector:4318"), None),
        Some(TracingConfig {
            endpoint: "http://collector:4318".to_owned(),
            sample_ratio: 1.0,
        })
    );
}

#[rstest]
#[case::plain("http://collector:4318", "http://collector:4318")]
#[case::https("https://otel.example.com", "https://otel.example.com")]
#[case::trailing_slash("http://collector:4318/", "http://collector:4318")]
#[case::path("http://collector:4318/otlp", "http://collector:4318/otlp")]
#[case::path_and_slash("http://collector:4318/otlp/", "http://collector:4318/otlp")]
#[case::ipv4("http://127.0.0.1:4318", "http://127.0.0.1:4318")]
#[case::ipv6("http://[::1]:4318", "http://[::1]:4318")]
#[case::ipv6_without_a_port("http://[::1]", "http://[::1]")]
fn an_http_or_https_url_is_kept_without_its_trailing_slash(
    #[case] value: &str,
    #[case] kept: &str,
) {
    assert_eq!(configured(Some(value), None).unwrap().endpoint, kept);
}

#[rstest]
#[case::empty("")]
#[case::no_scheme("collector:4318")]
#[case::bare_host("collector")]
#[case::other_scheme("grpc://collector:4317")]
#[case::ftp("ftp://collector")]
#[case::credentials("http://user:secret@collector:4318")]
#[case::user_only("http://user@collector:4318")]
#[case::query("http://collector:4318/?a=b")]
#[case::fragment("http://collector:4318/#a")]
#[case::spaces("http://collector 4318")]
#[case::port_too_large("http://collector:99999")]
#[case::relative_path("/v1/traces")]
fn anything_else_is_not_a_collector_url(#[case] value: &str) {
    assert_eq!(
        rejected(Some(value), None),
        [("OTEL_EXPORTER_OTLP_ENDPOINT", ENDPOINT_REASON.to_owned())]
    );
}

#[test]
fn a_url_of_more_than_2048_characters_is_refused_and_one_of_exactly_2048_is_not() {
    let filler = |length: usize| format!("http://collector:4318/{}", "a".repeat(length));
    let prefix = "http://collector:4318/".len();

    assert!(
        configured(Some(&filler(MAX_ENDPOINT_CHARS - prefix)), None).is_some(),
        "2048 characters"
    );
    assert_eq!(
        rejected(Some(&filler(MAX_ENDPOINT_CHARS - prefix + 1)), None),
        [("OTEL_EXPORTER_OTLP_ENDPOINT", ENDPOINT_REASON.to_owned())]
    );
}

#[test]
fn a_problem_never_names_the_credentials_of_the_url() {
    let problems = rejected(Some("http://user:secret@collector:4318"), None);

    assert!(!format!("{problems:?}").contains("secret"));
}

#[rstest]
#[case::zero("0", 0.0)]
#[case::one("1", 1.0)]
#[case::fraction("0.25", 0.25)]
#[case::exponent("1e-1", 0.1)]
fn a_ratio_from_0_to_1_is_kept(#[case] value: &str, #[case] ratio: f64) {
    let config = configured(Some("http://collector:4318"), Some(value)).unwrap();

    assert!((config.sample_ratio - ratio).abs() < f64::EPSILON);
}

#[rstest]
#[case::empty("")]
#[case::text("all")]
#[case::negative("-0.1")]
#[case::above_one("1.0001")]
#[case::not_a_number("NaN")]
#[case::infinite("inf")]
fn anything_else_is_not_a_ratio(#[case] value: &str) {
    assert_eq!(
        rejected(Some("http://collector:4318"), Some(value)),
        [("OTEL_TRACES_SAMPLER_ARG", RATIO_REASON.to_owned())]
    );
}

#[test]
fn a_ratio_is_checked_even_without_an_endpoint() {
    assert_eq!(
        rejected(None, Some("2")),
        [("OTEL_TRACES_SAMPLER_ARG", RATIO_REASON.to_owned())]
    );
}

#[test]
fn both_variables_report_their_problem_in_one_pass() {
    assert_eq!(
        rejected(Some("collector"), Some("2")),
        [
            ("OTEL_EXPORTER_OTLP_ENDPOINT", ENDPOINT_REASON.to_owned()),
            ("OTEL_TRACES_SAMPLER_ARG", RATIO_REASON.to_owned()),
        ]
    );
}
