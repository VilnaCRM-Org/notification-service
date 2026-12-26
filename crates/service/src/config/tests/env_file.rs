//! The `.env` of the repository against FR-29: a line with the default of every variable of the
//! table that has one, the local broker in the required `KAFKA_BOOTSTRAP_SERVERS`, and no line for
//! the variables without a default.

use std::collections::BTreeMap;
use std::ffi::OsStr;

use clap::{Arg, Args as _, Command, FromArgMatches as _};
use rstest::rstest;

use super::*;

/// The `.env` of the repository, which `cargo run` and the local compose stack read.
const REPOSITORY_ENV_FILE: &str = include_str!("../../../../../.env");

/// The compose stack, whose Kafka service advertises the local broker to the host.
const COMPOSE_FILE: &str = include_str!("../../../../../docker-compose.yml");

/// The address of the local broker: the `EXTERNAL` listener of the compose stack.
const LOCAL_BROKER: &str = "localhost:9095";

/// The seeds of the local Valkey Cluster: the published ports of the host cluster of the tests.
const LOCAL_VALKEY: &str = "redis://localhost:7001,redis://localhost:7002,redis://localhost:7003";

/// The FR-29 variables that have a default, and the required `KAFKA_BOOTSTRAP_SERVERS`.
const DEFAULTED: [&str; 23] = [
    "KAFKA_BOOTSTRAP_SERVERS",
    "KAFKA_TOPIC",
    "KAFKA_SECURITY_PROTOCOL",
    "KAFKA_CLIENT_ID",
    "KAFKA_REQUEST_TIMEOUT",
    "KAFKA_CONNECT_TIMEOUT",
    "KAFKA_FETCH_MAX_WAIT",
    "KAFKA_RETRY_DELAY",
    "EVENT_MAX_DATA_BYTES",
    "EVENT_WINDOW_MAX_EVENTS",
    "EVENT_WINDOW_MAX_BYTES",
    "EVENT_WINDOW_START_EVENTS",
    "EVENT_REPLAY_MAX_EVENTS",
    "EVENT_REPLAY_PERMITS",
    "EVENT_TAIL_STALE_AFTER",
    "SUBSCRIBER_BUFFER",
    "MAX_SUBSCRIBERS",
    "STREAM_KEEP_ALIVE",
    "IAM_EVENTS_ENABLED",
    "IAM_EVENTS_TOPIC",
    "IAM_EVENTS_LOOKBACK",
    "IAM_CLOSE_GRACE",
    "IAM_EVENTS_REQUIRED",
];

/// The FR-29 variables without a default.
const UNSET: [&str; 10] = [
    "EVENT_TYPES",
    "KAFKA_SASL_MECHANISM",
    "KAFKA_SASL_USERNAME",
    "KAFKA_SASL_PASSWORD",
    "KAFKA_TLS_CA_FILE",
    "UNREAD_COUNT_TOPIC",
    "VALKEY_TLS_CA_FILE",
    "CORS_ALLOWED_ORIGINS",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_TRACES_SAMPLER_ARG",
];

/// The variables an env file sets, read as `dotenvy` reads them: a later line wins.
fn env_file_variables(contents: &str) -> BTreeMap<String, String> {
    dotenvy::from_read_iter(contents.as_bytes())
        .map(Result::unwrap)
        .collect()
}

/// The arguments of `serve` when only `variable` and the required `KAFKA_BOOTSTRAP_SERVERS` (the
/// local broker, unless `variable` is that one) are set: the value reaches the field that clap binds to the variable, and the process environment is
/// not read.
fn serve_args_with(variable: &str, value: &str) -> ServeArgs {
    let command = ServeArgs::augment_args(Command::new("serve"));
    let flag = command
        .get_arguments()
        .find(|argument| argument.get_env() == Some(OsStr::new(variable)))
        .and_then(Arg::get_long)
        .unwrap()
        .to_owned();
    let assignment = format!("--{flag}={value}");
    let broker = format!("--kafka-bootstrap-servers={LOCAL_BROKER}");
    let broker = (variable != "KAFKA_BOOTSTRAP_SERVERS").then_some(broker.as_str());
    let arguments = std::iter::once("serve")
        .chain(broker)
        .chain(std::iter::once(assignment.as_str()));
    let matches = command
        .mut_args(|argument| argument.env(None::<&'static str>))
        .try_get_matches_from(arguments)
        .unwrap();
    ServeArgs::from_arg_matches(&matches).unwrap()
}

/// Whether the line `variable=value` alone leaves the Kafka, stream and IAM settings at their
/// defaults, with the local broker in `KAFKA_BOOTSTRAP_SERVERS`.
fn holds_its_default(variable: &str, value: &str) -> bool {
    let defaults = Config::from_args(valid()).unwrap();
    let mut kafka = defaults.kafka;
    LOCAL_BROKER.clone_into(&mut kafka.bootstrap_servers);
    Config::from_args(serve_args_with(variable, value)).is_ok_and(|config| {
        config.kafka == kafka && config.streams == defaults.streams && config.iam == defaults.iam
    })
}

/// The FR-29 variables an env file gets wrong: first each variable with a default whose line is
/// missing or holds another value, then each variable without a default that has a line.
fn drift(contents: &str) -> Vec<&'static str> {
    let variables = env_file_variables(contents);
    let wrong = DEFAULTED.into_iter().filter(|variable| {
        !variables
            .get(*variable)
            .is_some_and(|value| holds_its_default(variable, value))
    });
    let present = UNSET
        .into_iter()
        .filter(|variable| variables.contains_key(*variable));
    wrong.chain(present).collect()
}

#[test]
fn the_env_file_holds_every_default_the_local_broker_and_no_unset_variable() {
    assert!(COMPOSE_FILE.contains(&format!("EXTERNAL://{LOCAL_BROKER}")));

    assert_eq!(drift(REPOSITORY_ENV_FILE), Vec::<&str>::new());
}

#[test]
fn the_env_file_points_the_valkey_urls_at_the_local_cluster() {
    let variables = env_file_variables(REPOSITORY_ENV_FILE);

    assert_eq!(variables["VALKEY_URLS"], LOCAL_VALKEY);
    let config = Config::from_args(serve_args_with("VALKEY_URLS", LOCAL_VALKEY)).unwrap();
    assert_eq!(config.valkey.unwrap().urls.len(), 3);
}

#[rstest]
#[case::a_changed_default(None, "STREAM_KEEP_ALIVE=20s", &["STREAM_KEEP_ALIVE"])]
#[case::an_invalid_value(None, "EVENT_REPLAY_PERMITS=0", &["EVENT_REPLAY_PERMITS"])]
#[case::the_default_broker(
    None,
    "KAFKA_BOOTSTRAP_SERVERS=localhost:9092",
    &["KAFKA_BOOTSTRAP_SERVERS"]
)]
#[case::a_missing_line(Some("KAFKA_TOPIC"), "", &["KAFKA_TOPIC"])]
#[case::an_event_types_line(None, "EVENT_TYPES=user.created", &["EVENT_TYPES"])]
#[case::a_sasl_mechanism_line(None, "KAFKA_SASL_MECHANISM=PLAIN", &["KAFKA_SASL_MECHANISM"])]
#[case::a_sasl_username_line(None, "KAFKA_SASL_USERNAME=reader", &["KAFKA_SASL_USERNAME"])]
#[case::a_sasl_password_line(None, "KAFKA_SASL_PASSWORD=x", &["KAFKA_SASL_PASSWORD"])]
#[case::a_tls_ca_file_line(None, "KAFKA_TLS_CA_FILE=/etc/ca.pem", &["KAFKA_TLS_CA_FILE"])]
#[case::a_changed_iam_default(None, "IAM_EVENTS_LOOKBACK=20m", &["IAM_EVENTS_LOOKBACK"])]
#[case::a_missing_iam_line(Some("IAM_CLOSE_GRACE"), "", &["IAM_CLOSE_GRACE"])]
#[case::a_cors_line(None, "CORS_ALLOWED_ORIGINS=*", &["CORS_ALLOWED_ORIGINS"])]
fn a_drifted_env_file_names_the_drifted_variable(
    #[case] removed: Option<&str>,
    #[case] added: &str,
    #[case] expected: &[&str],
) {
    let kept = REPOSITORY_ENV_FILE
        .lines()
        .filter(|line| removed.is_none_or(|variable| !line.starts_with(&format!("{variable}="))));
    let contents: Vec<&str> = kept.chain([added]).collect();

    assert_eq!(drift(&contents.join("\n")), expected);
}
