//! The Valkey variables of `serve`: the seed URLs and the two time limits, each at both sides of
//! its range, and never an echoed value.

use rstest::rstest;

use super::*;

fn with_valkey(mutate: impl FnOnce(&mut ValkeyArgs)) -> ServeArgs {
    let mut args = valid();
    mutate(&mut args.valkey);
    args
}

#[rstest]
#[case::one("redis://cache:6379", 1)]
#[case::three("redis://a:6379,redis://b:6379,redis://c:6379", 3)]
#[case::secure("rediss://user:secret@a:6379, rediss://user:secret@b:6379", 2)]
fn the_urls_accept_a_list_of_one_scheme(#[case] raw: &str, #[case] seeds: usize) {
    let args = with_valkey(|valkey| valkey.urls = some(raw));

    let settings = Config::from_args(args).unwrap().valkey.unwrap();

    assert_eq!(settings.urls.len(), seeds);
    assert!(settings.urls.iter().all(|url| !url.contains(' ')));
}

#[rstest]
#[case(None)]
#[case(Some(""))]
#[case(Some("   "))]
fn an_unset_or_blank_value_disables_the_history(#[case] raw: Option<&str>) {
    let args = with_valkey(|valkey| valkey.urls = raw.map(str::to_owned));

    assert!(Config::from_args(args).unwrap().valkey.is_none());
}

#[rstest]
#[case::mixed("redis://a:6379,rediss://b:6379")]
#[case::other_scheme("http://app:hunter2@db/app")]
#[case::no_scheme("hunter2")]
#[case::empty_entry("redis://a:6379,,redis://b:6379")]
#[case::trailing_comma("redis://hunter2@a:6379,")]
#[case::bad_port("redis://hunter2@a:notaport")]
fn a_list_the_client_refuses_is_rejected_without_echoing_it(#[case] raw: &str) {
    let args = with_valkey(|valkey| valkey.urls = some(raw));

    assert_eq!(
        problems(args),
        [(
            "VALKEY_URLS",
            "must be a comma-separated list of redis:// URLs or of rediss:// URLs".to_owned()
        )]
    );
}

#[rstest]
#[case::default(None, Duration::from_secs(2))]
#[case::low(Some("100ms"), Duration::from_millis(100))]
#[case::high(Some("30s"), Duration::from_secs(30))]
fn the_connect_timeout_accepts_its_bounds(#[case] raw: Option<&str>, #[case] expected: Duration) {
    let args = with_valkey(|valkey| valkey.connect_timeout = raw.map(str::to_owned));

    let settings = Config::from_args(args).unwrap().valkey.unwrap();

    assert_eq!(settings.connect_timeout, expected);
}

#[rstest]
#[case::below("99ms")]
#[case::above("31s")]
#[case::not_a_duration("soon")]
fn the_connect_timeout_refuses_a_value_outside_its_range(#[case] raw: &str) {
    let args = with_valkey(|valkey| valkey.connect_timeout = some(raw));

    assert_eq!(variables(args), ["VALKEY_CONNECT_TIMEOUT"]);
}

#[rstest]
#[case::default(None, Duration::from_secs(1))]
#[case::low(Some("50ms"), Duration::from_millis(50))]
#[case::high(Some("10s"), Duration::from_secs(10))]
fn the_command_timeout_accepts_its_bounds(#[case] raw: Option<&str>, #[case] expected: Duration) {
    let args = with_valkey(|valkey| valkey.command_timeout = raw.map(str::to_owned));

    let settings = Config::from_args(args).unwrap().valkey.unwrap();

    assert_eq!(settings.command_timeout, expected);
}

#[rstest]
#[case::below("49ms")]
#[case::above("11s")]
#[case::not_a_duration("soon")]
fn the_command_timeout_refuses_a_value_outside_its_range(#[case] raw: &str) {
    let args = with_valkey(|valkey| valkey.command_timeout = some(raw));

    assert_eq!(variables(args), ["VALKEY_COMMAND_TIMEOUT"]);
}

#[test]
fn the_time_limits_are_checked_while_the_history_is_disabled() {
    let args = with_valkey(|valkey| {
        valkey.urls = None;
        valkey.command_timeout = some("0s");
    });

    assert_eq!(variables(args), ["VALKEY_COMMAND_TIMEOUT"]);
}

#[test]
fn the_debug_output_of_the_settings_holds_no_url() {
    let args = with_valkey(|valkey| valkey.urls = some("redis://:hunter2@a:6379"));

    let printed = format!("{:?}", Config::from_args(args).unwrap().valkey.unwrap());

    assert!(!printed.contains("hunter2"), "{printed}");
    assert_eq!(
        printed,
        "ValkeySettings { seeds: 1, tls_ca_file: None, connect_timeout: 2s, command_timeout: 1s }"
    );
}

#[test]
fn the_ca_file_is_taken_with_tls_seeds_and_is_unset_by_default() {
    let file = TempFile::with("valkey-ca.pem", CA_PEM);
    let args = with_valkey(|valkey| {
        valkey.urls = some("rediss://cache:6379");
        valkey.tls_ca_file = some(file.path());
    });
    let default = with_valkey(|valkey| valkey.urls = some("rediss://cache:6379"));

    let read = |args| Config::from_args(args).unwrap().valkey.unwrap().tls_ca_file;

    assert_eq!(read(args).as_deref(), Some(file.path()));
    assert_eq!(read(default), None);
}

#[rstest]
#[case::without_tls(Some("redis://cache:6379"))]
#[case::without_a_cluster(None)]
fn the_ca_file_is_forbidden_without_tls_seeds(#[case] urls: Option<&str>) {
    let args = with_valkey(|valkey| {
        valkey.urls = urls.map(str::to_owned);
        valkey.tls_ca_file = some("/etc/valkey/ca.crt");
    });

    assert_eq!(
        problems(args),
        [(
            "VALKEY_TLS_CA_FILE",
            "must not be set unless VALKEY_URLS holds rediss:// URLs".to_owned()
        )]
    );
}

#[test]
fn a_ca_file_that_cannot_be_read_is_rejected_and_invalid_seeds_hide_it() {
    let with = |urls: &str| {
        with_valkey(|valkey| {
            valkey.urls = some(urls);
            valkey.tls_ca_file = some("/nonexistent/valkey-ca.pem");
        })
    };

    assert_eq!(
        problems(with("rediss://cache:6379")),
        [(
            "VALKEY_TLS_CA_FILE",
            "must name a file that the service can read".to_owned()
        )]
    );
    assert_eq!(variables(with("nothing")), ["VALKEY_URLS"]);
}
