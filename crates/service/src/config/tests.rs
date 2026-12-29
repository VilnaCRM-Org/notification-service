use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use event_stream_application::IamSettings;
use rstest::rstest;

use super::*;
use crate::cli::{HistoryArgs, IamArgs, ValkeyArgs};

/// The arguments with the Valkey seeds and the required `KAFKA_BOOTSTRAP_SERVERS` set.
fn valid() -> ServeArgs {
    ServeArgs {
        valkey: ValkeyArgs {
            urls: Some("redis://:secret@cache-1:6379,redis://:secret@cache-2:6379".to_owned()),
            ..ValkeyArgs::default()
        },
        kafka: KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            ..KafkaArgs::default()
        },
        ..ServeArgs::default()
    }
}

fn some(value: &str) -> Option<String> {
    Option::from(value.to_owned())
}

/// A file in the system temporary directory that is removed when the value is dropped.
#[derive(Debug)]
struct TempFile(PathBuf);

impl TempFile {
    /// The file `name` of this process holding `contents`. Every call gets a path of its own: the
    /// cases of one test and the tests of one process run on threads of the same process, so a
    /// name that is unique per process alone would be shared.
    fn with(name: &str, contents: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "service-config-{}-{number}-{name}",
            std::process::id()
        ));
        std::fs::write(&path, contents).unwrap();
        Self(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        // A file that cannot be removed is left to the operating system's temporary cleanup.
        let _removed = std::fs::remove_file(&self.0);
    }
}

/// What a PEM file with a certificate section looks like to the validation.
/// The self-signed certificate of an authority whose key was thrown away.
const CA_PEM: &str = include_str!("../../tests/fixtures/ca.pem");

fn problems(args: ServeArgs) -> Vec<(&'static str, String)> {
    Config::from_args(args)
        .unwrap_err()
        .problems()
        .iter()
        .map(|problem| (problem.variable, problem.reason.clone()))
        .collect()
}

fn variables(args: ServeArgs) -> Vec<&'static str> {
    problems(args)
        .into_iter()
        .map(|(variable, _reason)| variable)
        .collect()
}

#[test]
fn the_defaults_are_the_documented_ones() {
    let config = Config::from_args(valid()).unwrap();

    assert_eq!(config.app_env, AppEnv::Prod);
    assert_eq!(config.host, IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    assert_eq!(config.port, 8081);
    assert_eq!(config.log_level, "info");
    assert_eq!(config.health_probe_timeout, Duration::from_secs(3));
    assert_eq!(config.request_timeout, Duration::from_secs(10));
    assert_eq!(config.max_body_bytes, 65_536);
    assert_eq!(config.shutdown_grace_period, Duration::from_secs(30));
    assert_eq!(
        config.valkey.as_ref().unwrap().urls,
        [
            "redis://:secret@cache-1:6379",
            "redis://:secret@cache-2:6379"
        ]
    );
    assert_eq!(
        config.valkey.as_ref().unwrap().connect_timeout,
        Duration::from_secs(2)
    );
    assert_eq!(
        config.valkey.as_ref().unwrap().command_timeout,
        Duration::from_secs(1)
    );
    assert_eq!(
        config.kafka,
        KafkaSettings {
            bootstrap_servers: "localhost:9092".to_owned(),
            topic: "notifications".to_owned(),
            client_id: "notification-service".to_owned(),
            security: KafkaSecurity::Plaintext,
            tls_ca_file: None,
            request_timeout: Duration::from_secs(3),
            connect_timeout: Duration::from_secs(2),
            fetch_wait: Duration::from_millis(500),
        }
    );
    assert_eq!(
        config.streams,
        StreamConfig {
            catalog: EventCatalog::default(),
            max_data_bytes: 65_536,
            window_max_events: 100_000,
            window_max_bytes: 67_108_864,
            start_events: 100_000,
            replay_max_events: 1_000_000,
            replay_permits: 4,
            retry_delay: Duration::from_secs(1),
            stale_after: Duration::from_secs(10),
            buffer: 256,
            max_subscribers: 100_000,
            keep_alive: Duration::from_secs(15),
            store_wait: StoreWait::DEFAULT,
        }
    );
    assert_eq!(
        config.iam,
        IamEventsConfig {
            enabled: true,
            topic: "iam.events.v1".to_owned(),
            settings: IamSettings {
                lookback: Duration::from_mins(15),
                grace: Duration::from_secs(30),
            },
            required: false,
        }
    );
    assert_eq!(config.allowed_origins, AllowedOrigins::NoOrigin);
}

#[test]
fn every_variable_accepts_a_valid_value() {
    let ca_file = TempFile::with("every-variable.pem", CA_PEM);
    let args = ServeArgs {
        app_env: some("dev"),
        deployment_environment: some("test"),
        app_host: some("127.0.0.1"),
        app_port: some("9000"),
        log_level: some("service=debug,warn"),
        valkey: ValkeyArgs {
            urls: some("rediss://app:secret@valkey.internal:6380"),
            tls_ca_file: some(ca_file.path()),
            connect_timeout: some("1500ms"),
            command_timeout: some("250ms"),
        },
        health_probe_timeout: some("4s"),
        http_request_timeout: some("1m"),
        http_max_body_bytes: some("2048"),
        shutdown_grace_period: some("25s"),
        event_types: some("user.created,order.paid"),
        kafka: KafkaArgs {
            bootstrap_servers: some("a:9092,b:9093"),
            topic: some("events.v1"),
            unread_count_topic: some("notification.unread-counts.v1"),
            security_protocol: some("sasl_ssl"),
            sasl_mechanism: some("SCRAM-SHA-256"),
            sasl_username: some("reader"),
            sasl_password: some("s3cret-value"),
            tls_ca_file: some(ca_file.path()),
            client_id: some("node-a"),
            request_timeout: some("5s"),
            connect_timeout: some("5s"),
            fetch_max_wait: some("1s"),
            retry_delay: some("2s"),
        },
        streams: StreamArgs {
            max_data_bytes: some("1024"),
            window_max_events: some("10"),
            window_max_bytes: some("3000000"),
            window_start_events: some("0"),
            replay_max_events: some("20"),
            replay_permits: some("8"),
            tail_stale_after: some("30s"),
            subscriber_buffer: some("16"),
            max_subscribers: some("50"),
            keep_alive: some("20s"),
            catch_up_store_wait: some("5s"),
        },
        history: HistoryArgs {
            consumer_group: some("history-b"),
            batch_max_records: some("50"),
            session_timeout: some("20s"),
            types: some("order.paid:amount+orderNumber,user.registered"),
            ttl: some("10m"),
            cap: some("20"),
            progress_refresh: some("2s"),
        },
        iam: IamArgs {
            enabled: some("true"),
            events_topic: some("iam.events.v2"),
            lookback: some("2h"),
            close_grace: some("1m"),
            required: some("true"),
        },
        cors_allowed_origins: some("https://app.example.com"),
        otel_exporter_otlp_endpoint: some("https://otel.example.com:4318/"),
        otel_traces_sampler_arg: some("0.5"),
    };

    let config = Config::from_args(args).unwrap();

    assert_eq!(config.app_env, AppEnv::Dev);
    assert_eq!(config.host, IpAddr::from([127, 0, 0, 1]));
    assert_eq!(config.port, 9000);
    assert_eq!(config.log_level, "service=debug,warn");
    assert_eq!(config.health_probe_timeout, Duration::from_secs(4));
    assert_eq!(config.request_timeout, Duration::from_secs(60));
    assert_eq!(config.max_body_bytes, 2048);
    assert_eq!(config.shutdown_grace_period, Duration::from_secs(25));
    assert_eq!(
        config.valkey.as_ref().unwrap().urls,
        ["rediss://app:secret@valkey.internal:6380"]
    );
    assert_eq!(
        config.valkey.as_ref().unwrap().connect_timeout,
        Duration::from_millis(1500)
    );
    assert_eq!(
        config.valkey.as_ref().unwrap().command_timeout,
        Duration::from_millis(250)
    );
    assert_eq!(
        config.streams.catalog,
        catalog(&["order.paid", "user.created"])
    );
    assert_eq!(config.history.consumer_group.as_str(), "history-b");
    assert_eq!(config.history.batch_max.get(), 50);
    assert_eq!(
        config.history.session_timeout.get(),
        Duration::from_secs(20)
    );
    assert_eq!(config.history.types.len(), 2);
    assert_eq!(config.history.ttl.get(), Duration::from_mins(10));
    assert_eq!(config.history.cap.get(), 20);
    assert_eq!(
        config.history.progress_refresh.get(),
        Duration::from_secs(2)
    );
    assert_eq!(
        config.kafka,
        KafkaSettings {
            bootstrap_servers: "a:9092,b:9093".to_owned(),
            topic: "events.v1".to_owned(),
            client_id: "node-a".to_owned(),
            security: KafkaSecurity::SaslSsl(SaslCredentials {
                mechanism: SaslMechanism::ScramSha256,
                username: "reader".to_owned(),
                password: "s3cret-value".to_owned(),
            }),
            tls_ca_file: Some(ca_file.path().to_owned()),
            request_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            fetch_wait: Duration::from_secs(1),
        }
    );
    assert_eq!(
        config.iam,
        IamEventsConfig {
            enabled: true,
            topic: "iam.events.v2".to_owned(),
            settings: IamSettings {
                lookback: Duration::from_hours(2),
                grace: Duration::from_mins(1),
            },
            required: true,
        }
    );
    assert_eq!(config.streams.max_data_bytes, 1024);
    assert_eq!(config.streams.window_max_events, 10);
    assert_eq!(config.streams.window_max_bytes, 3_000_000);
    assert_eq!(config.streams.start_events, 0);
    assert_eq!(config.streams.replay_max_events, 20);
    assert_eq!(config.streams.replay_permits, 8);
    assert_eq!(config.streams.retry_delay, Duration::from_secs(2));
    assert_eq!(config.streams.stale_after, Duration::from_secs(30));
    assert_eq!(config.streams.buffer, 16);
    assert_eq!(config.streams.max_subscribers, 50);
    assert_eq!(config.streams.keep_alive, Duration::from_secs(20));
    assert_eq!(config.streams.store_wait.get(), Duration::from_secs(5));
    assert_eq!(
        config.allowed_origins,
        AllowedOrigins::List(vec![HeaderValue::from_static("https://app.example.com")])
    );
    assert_eq!(
        config.tracing,
        Some(TracingConfig {
            endpoint: "https://otel.example.com:4318".to_owned(),
            sample_ratio: 0.5,
        })
    );
}

#[rstest]
#[case("dev", AppEnv::Dev)]
#[case("test", AppEnv::Test)]
#[case("prod", AppEnv::Prod)]
fn app_env_accepts_its_three_values(#[case] raw: &str, #[case] expected: AppEnv) {
    let args = ServeArgs {
        app_env: some(raw),
        ..valid()
    };

    assert_eq!(Config::from_args(args).unwrap().app_env, expected);
}

#[rstest]
#[case("staging")]
#[case("")]
#[case("Dev")]
fn app_env_rejects_anything_else(#[case] raw: &str) {
    let args = ServeArgs {
        app_env: some(raw),
        ..valid()
    };

    assert_eq!(
        problems(args),
        [("APP_ENV", "must be one of dev, test, prod".to_owned())]
    );
}

#[rstest]
#[case("::1")]
#[case("10.1.2.3")]
fn app_host_accepts_ip_addresses(#[case] raw: &str) {
    let args = ServeArgs {
        app_host: some(raw),
        ..valid()
    };

    assert_eq!(
        Config::from_args(args).unwrap().host,
        raw.parse::<IpAddr>().unwrap()
    );
}

#[rstest]
#[case("localhost")]
#[case("")]
#[case("256.1.1.1")]
fn app_host_rejects_what_is_not_an_ip_address(#[case] raw: &str) {
    let args = ServeArgs {
        app_host: some(raw),
        ..valid()
    };

    assert_eq!(
        problems(args),
        [("APP_HOST", "must be an IP address".to_owned())]
    );
}

#[rstest]
#[case("0", 0)]
#[case("65535", 65535)]
fn app_port_accepts_the_whole_range(#[case] raw: &str, #[case] expected: u16) {
    let args = ServeArgs {
        app_port: some(raw),
        ..valid()
    };

    assert_eq!(Config::from_args(args).unwrap().port, expected);
}

#[rstest]
#[case("65536")]
#[case("99999")]
#[case("-1")]
#[case("eighty")]
#[case("")]
fn app_port_rejects_the_rest(#[case] raw: &str) {
    let args = ServeArgs {
        app_port: some(raw),
        ..valid()
    };

    assert_eq!(
        problems(args),
        [("APP_PORT", "must be an integer from 0 to 65535".to_owned())]
    );
}

#[rstest]
#[case("debug")]
#[case("warn,service=trace")]
fn log_level_accepts_filter_directives(#[case] raw: &str) {
    let args = ServeArgs {
        app_env: some("dev"),
        log_level: some(raw),
        ..valid()
    };

    assert_eq!(Config::from_args(args).unwrap().log_level, raw);
}

#[rstest]
#[case("service=loud")]
#[case("info,=debug")]
fn log_level_rejects_invalid_directives(#[case] raw: &str) {
    let args = ServeArgs {
        log_level: some(raw),
        ..valid()
    };

    assert_eq!(variables(args), ["LOG_LEVEL"]);
}

#[rstest]
#[case(None, "debug")]
#[case(some("prod"), "info,krafka=trace")]
#[case(some("test"), "service=debug")]
fn log_level_refuses_debug_and_trace_outside_development(
    #[case] app_env: Option<String>,
    #[case] raw: &str,
) {
    let args = ServeArgs {
        app_env,
        log_level: some(raw),
        ..valid()
    };

    assert_eq!(
        problems(args),
        [(
            "LOG_LEVEL",
            "must not switch on `debug` or `trace` outside development".to_owned()
        )]
    );
}

#[test]
fn kafka_bootstrap_servers_is_required() {
    let mut args = valid();
    args.kafka.bootstrap_servers = None;

    assert_eq!(
        problems(args),
        [("KAFKA_BOOTSTRAP_SERVERS", "is required".to_owned())]
    );
}

#[test]
fn an_empty_environment_lacks_only_kafka_bootstrap_servers() {
    assert_eq!(
        problems(ServeArgs::default()),
        [("KAFKA_BOOTSTRAP_SERVERS", "is required".to_owned())]
    );
}

#[test]
fn an_unparsable_duration_names_its_variable() {
    let args = ServeArgs {
        health_probe_timeout: some("fast"),
        http_request_timeout: some("1 fortnight"),
        shutdown_grace_period: some("later"),
        ..valid()
    };

    let found = problems(args);

    assert_eq!(
        found
            .iter()
            .map(|(variable, _)| *variable)
            .collect::<Vec<_>>(),
        [
            "HEALTH_PROBE_TIMEOUT",
            "HTTP_REQUEST_TIMEOUT",
            "SHUTDOWN_GRACE_PERIOD",
        ]
    );
    assert!(
        found
            .iter()
            .all(|(_, reason)| reason == "must be a duration such as 500ms, 2s or 1m")
    );
}

/// `SHUTDOWN_GRACE_PERIOD` with `raw` beside the shortest `STREAM_KEEP_ALIVE` (1 s): unranged, so
/// every value that reads as a duration and is longer than 1 s reaches the configuration.
fn shutdown_grace_period(raw: &str) -> ServeArgs {
    let mut args = valid();
    args.shutdown_grace_period = some(raw);
    args.streams.keep_alive = some("1s");
    args
}

#[rstest]
#[case::seconds_2("2s", Duration::from_secs(2))]
#[case::seconds_3("3s", Duration::from_secs(3))]
#[case::seconds_4("4s", Duration::from_secs(4))]
#[case::seconds_5("5s", Duration::from_secs(5))]
#[case::seconds_10("10s", Duration::from_secs(10))]
#[case::seconds_15("15s", Duration::from_secs(15))]
#[case::seconds_20("20s", Duration::from_secs(20))]
#[case::seconds_30("30s", Duration::from_secs(30))]
#[case::millis_3001("3001ms", Duration::from_millis(3001))]
#[case::one_minute_never_one_month("1m", Duration::from_secs(60))]
#[case::minutes_2("2m", Duration::from_secs(120))]
#[case::minutes_5("5m", Duration::from_secs(300))]
#[case::minutes_10("10m", Duration::from_secs(600))]
#[case::plus_sign("+2s", Duration::from_secs(2))]
#[case::comma_fraction("1,5s", Duration::from_millis(1500))]
#[case::clock_form("01:30:00", Duration::from_mins(90))]
#[case::dot_fraction("1.5s", Duration::from_millis(1500))]
#[case::minutes_then_seconds_after_a_space("1m 30s", Duration::from_secs(90))]
#[case::minutes_then_seconds("1m30s", Duration::from_secs(90))]
#[case::hours("1h", Duration::from_hours(1))]
#[case::long_name_of_minutes("2min", Duration::from_secs(120))]
#[case::long_name_of_seconds("30seconds", Duration::from_secs(30))]
fn a_duration_reads_as_its_documented_length(#[case] raw: &str, #[case] expected: Duration) {
    let config = Config::from_args(shutdown_grace_period(raw)).unwrap();

    assert_eq!(config.shutdown_grace_period, expected);
}

/// `SHUTDOWN_GRACE_PERIOD` with `raw` beside `keep_alive`, both valid on their own.
fn grace_and_keep_alive(raw: &str, keep_alive: &str) -> ServeArgs {
    let mut args = valid();
    args.shutdown_grace_period = some(raw);
    args.streams.keep_alive = some(keep_alive);
    args
}

const GRACE_BELOW_KEEP_ALIVE: &str = "must be longer than STREAM_KEEP_ALIVE, so that a stalled \
                                      stream ends before the grace period does and the shutdown \
                                      exits with status 0";

#[rstest]
#[case::equal("15s", "15s")]
#[case::equal_at_the_minimum("1s", "1s")]
#[case::below("10s", "15s")]
#[case::far_below("2s", "5m")]
#[case::millis("500ms", "1s")]
#[case::bare_zero("0", "1s")]
#[case::fifty_millis("50ms", "1s")]
#[case::microseconds("1500us", "1s")]
#[case::nanoseconds("750ns", "1s")]
fn a_grace_period_not_longer_than_the_keep_alive_is_refused(
    #[case] grace: &str,
    #[case] keep_alive: &str,
) {
    assert_eq!(
        problems(grace_and_keep_alive(grace, keep_alive)),
        [("SHUTDOWN_GRACE_PERIOD", GRACE_BELOW_KEEP_ALIVE.to_owned())]
    );
}

#[test]
fn the_default_grace_period_is_longer_than_the_default_keep_alive() {
    let config = Config::from_args(valid()).unwrap();

    assert!(config.shutdown_grace_period > config.streams.keep_alive);
}

#[rstest]
#[case::just_above("16s", "15s")]
#[case::millisecond_above("15001ms", "15s")]
#[case::the_longest_keep_alive("301s", "5m")]
fn a_grace_period_longer_than_the_keep_alive_is_accepted(
    #[case] grace: &str,
    #[case] keep_alive: &str,
) {
    assert!(Config::from_args(grace_and_keep_alive(grace, keep_alive)).is_ok());
}

#[test]
fn a_default_grace_period_beside_a_longer_keep_alive_is_refused() {
    let args = ServeArgs {
        streams: StreamArgs {
            keep_alive: some("1m"),
            ..StreamArgs::default()
        },
        ..valid()
    };

    assert_eq!(
        problems(args),
        [("SHUTDOWN_GRACE_PERIOD", GRACE_BELOW_KEEP_ALIVE.to_owned())]
    );
}

#[test]
fn the_grace_rule_is_skipped_when_either_variable_is_invalid() {
    let unparsable_grace = grace_and_keep_alive("later", "15s");
    let unparsable_keep_alive = grace_and_keep_alive("1s", "often");

    assert_eq!(variables(unparsable_grace), ["SHUTDOWN_GRACE_PERIOD"]);
    assert_eq!(variables(unparsable_keep_alive), ["STREAM_KEEP_ALIVE"]);
}

#[rstest]
#[case::days("1d")]
#[case::weeks("2w")]
#[case::months("1M")]
#[case::years("1y")]
#[case::smaller_unit_first("30s1m")]
#[case::repeated_unit("1h1h")]
#[case::leading_space(" 2s")]
#[case::space_inside_a_number("1 0s")]
#[case::no_break_space_before_the_unit("1\u{a0}s")]
#[case::empty("")]
#[case::negative("-2s")]
#[case::word("fast")]
#[case::unit_of_two_weeks("1 fortnight")]
#[case::number_without_a_unit("5")]
fn a_text_outside_the_duration_syntax_is_refused(#[case] raw: &str) {
    assert_eq!(
        problems(shutdown_grace_period(raw)),
        [(
            "SHUTDOWN_GRACE_PERIOD",
            "must be a duration such as 500ms, 2s or 1m".to_owned()
        )]
    );
}

#[rstest]
#[case::bare_zero("0")]
#[case::zero_seconds("0s")]
fn a_ranged_duration_refuses_zero_through_its_range(#[case] raw: &str) {
    let mut args = valid();
    args.kafka.retry_delay = some(raw);

    assert_eq!(
        problems(args),
        [(
            "KAFKA_RETRY_DELAY",
            "must be a duration from 100ms to 1m".to_owned()
        )]
    );
}

#[rstest]
#[case("1024", 1024)]
#[case("10485760", 10_485_760)]
fn http_max_body_bytes_accepts_its_bounds(#[case] raw: &str, #[case] expected: usize) {
    let args = ServeArgs {
        http_max_body_bytes: some(raw),
        ..valid()
    };

    assert_eq!(Config::from_args(args).unwrap().max_body_bytes, expected);
}

#[rstest]
#[case("1023")]
#[case("10485761")]
#[case("big")]
fn http_max_body_bytes_rejects_values_outside_the_range(#[case] raw: &str) {
    let args = ServeArgs {
        http_max_body_bytes: some(raw),
        ..valid()
    };

    assert_eq!(
        problems(args),
        [(
            "HTTP_MAX_BODY_BYTES",
            "must be an integer from 1024 to 10485760".to_owned()
        )]
    );
}

fn timeouts(probe: &str, request: &str) -> ServeArgs {
    ServeArgs {
        health_probe_timeout: some(probe),
        http_request_timeout: some(request),
        ..valid()
    }
}

#[test]
fn the_request_timeout_must_exceed_the_probe_timeout() {
    assert_eq!(
        problems(timeouts("3s", "3s")),
        [(
            "HTTP_REQUEST_TIMEOUT",
            "must be longer than HEALTH_PROBE_TIMEOUT".to_owned()
        )]
    );
    assert!(Config::from_args(timeouts("3s", "3001ms")).is_ok());
}

#[test]
fn a_timeout_above_its_prd_ceiling_is_accepted() {
    let args = ServeArgs {
        health_probe_timeout: some("2m"),
        http_request_timeout: some("5m"),
        shutdown_grace_period: some("10m"),
        http_max_body_bytes: some("10485760"),
        ..valid()
    };

    let config = Config::from_args(args).unwrap();

    assert_eq!(config.health_probe_timeout, Duration::from_secs(120));
    assert_eq!(config.shutdown_grace_period, Duration::from_secs(600));
}

#[test]
fn a_rule_between_two_variables_is_skipped_when_one_of_them_is_invalid() {
    let args = ServeArgs {
        health_probe_timeout: some("soon"),
        http_request_timeout: some("1s"),
        ..valid()
    };

    assert_eq!(variables(args), ["HEALTH_PROBE_TIMEOUT"]);
}

#[test]
fn every_problem_is_reported_in_one_run_in_the_order_of_the_table() {
    let args = ServeArgs {
        app_env: some("staging"),
        app_port: some("99999"),
        kafka: KafkaArgs {
            sasl_password: some("hunter2"),
            ..KafkaArgs::default()
        },
        cors_allowed_origins: some("ftp://user:hunter2@h/queue"),
        ..ServeArgs::default()
    };

    let errors = Config::from_args(args).unwrap_err();

    assert_eq!(
        errors
            .problems()
            .iter()
            .map(|problem| problem.variable)
            .collect::<Vec<_>>(),
        [
            "APP_ENV",
            "APP_PORT",
            "KAFKA_BOOTSTRAP_SERVERS",
            "CORS_ALLOWED_ORIGINS",
            "KAFKA_SASL_PASSWORD",
        ]
    );
    assert_eq!(
        errors.to_string(),
        "the configuration is invalid (5 problem(s))"
    );
    assert!(
        errors
            .problems()
            .iter()
            .all(|problem| !problem.reason.contains("hunter2"))
    );
}

#[test]
fn event_types_is_reported_after_the_limits() {
    let args = ServeArgs {
        shutdown_grace_period: some("later"),
        event_types: some(""),
        ..valid()
    };

    assert_eq!(
        problems(args),
        [
            (
                "SHUTDOWN_GRACE_PERIOD",
                "must be a duration such as 500ms, 2s or 1m".to_owned()
            ),
            ("EVENT_TYPES", EVENT_TYPES_REASON.to_owned()),
        ]
    );
}

#[test]
fn event_types_is_reported_before_the_rules_between_variables() {
    let args = ServeArgs {
        event_types: some(""),
        ..timeouts("3s", "3s")
    };

    assert_eq!(
        problems(args),
        [
            ("EVENT_TYPES", EVENT_TYPES_REASON.to_owned()),
            (
                "HTTP_REQUEST_TIMEOUT",
                "must be longer than HEALTH_PROBE_TIMEOUT".to_owned()
            ),
        ]
    );
}

fn catalog(names: &[&str]) -> EventCatalog {
    EventCatalog::new(
        names
            .iter()
            .map(|name| EventType::new((*name).to_owned()).unwrap())
            .collect(),
    )
}

fn with_event_types(raw: &str) -> ServeArgs {
    ServeArgs {
        event_types: some(raw),
        ..valid()
    }
}

/// `count` distinct valid names, joined by commas.
fn distinct_names(count: usize) -> String {
    (0..count)
        .map(|index| format!("t{index}"))
        .collect::<Vec<_>>()
        .join(",")
}

const EVENT_TYPES_REASON: &str = "must be a comma-separated list of 1 to 1000 event type names";

#[test]
fn event_types_keeps_each_name_once_in_byte_order() {
    let config = Config::from_args(with_event_types(
        "user.created,order.paid,order-paid,order_paid,order.paid",
    ))
    .unwrap();

    assert_eq!(
        config.streams.catalog,
        catalog(&["order-paid", "order.paid", "order_paid", "user.created"])
    );
}

#[rstest]
#[case::one("a", 1)]
#[case::a_thousand(&distinct_names(1_000), 1_000)]
#[case::a_thousand_and_a_repeat(&format!("{},t0", distinct_names(1_000)), 1_000)]
fn event_types_accepts_1_to_1000_distinct_names(#[case] raw: &str, #[case] count: usize) {
    let config = Config::from_args(with_event_types(raw)).unwrap();

    let seen: usize = (1..=10_u32)
        .map(|page| {
            config
                .streams
                .catalog
                .page(shared_domain::PageRequest::new(page, 100).unwrap())
                .len()
        })
        .sum();
    assert_eq!(seen, count);
}

#[rstest]
#[case::empty_value("")]
#[case::empty_entry("a,,b")]
#[case::trailing_comma("a,")]
#[case::leading_comma(",a")]
#[case::invalid_name("a,User.created")]
#[case::blank_name("a, b")]
#[case::too_long(&"a".repeat(129))]
#[case::a_thousand_and_one(&distinct_names(1_001))]
fn event_types_rejects_anything_else_without_echoing_it(#[case] raw: &str) {
    let reported = problems(with_event_types(raw));

    assert_eq!(reported, [("EVENT_TYPES", EVENT_TYPES_REASON.to_owned())]);
}

type Mutator = fn(&mut ServeArgs);

/// One row per variable of `ServeArgs`: the variable, a way to make it the only problem, and the
/// variable that the problem names.
const FIELDS: [(&str, Mutator, &str); 53] = [
    ("APP_ENV", |a| a.app_env = some("x"), "APP_ENV"),
    (
        "DEPLOYMENT_ENVIRONMENT",
        |a| a.deployment_environment = some("X"),
        "DEPLOYMENT_ENVIRONMENT",
    ),
    ("APP_HOST", |a| a.app_host = some("x"), "APP_HOST"),
    ("APP_PORT", |a| a.app_port = some("x"), "APP_PORT"),
    ("LOG_LEVEL", |a| a.log_level = some("x=y"), "LOG_LEVEL"),
    ("VALKEY_URLS", |a| a.valkey.urls = some("x"), "VALKEY_URLS"),
    (
        "VALKEY_TLS_CA_FILE",
        |a| a.valkey.tls_ca_file = some("c"),
        "VALKEY_TLS_CA_FILE",
    ),
    (
        "VALKEY_CONNECT_TIMEOUT",
        |a| a.valkey.connect_timeout = some("x"),
        "VALKEY_CONNECT_TIMEOUT",
    ),
    (
        "VALKEY_COMMAND_TIMEOUT",
        |a| a.valkey.command_timeout = some("x"),
        "VALKEY_COMMAND_TIMEOUT",
    ),
    (
        "HEALTH_PROBE_TIMEOUT",
        |a| a.health_probe_timeout = some("x"),
        "HEALTH_PROBE_TIMEOUT",
    ),
    (
        "HTTP_REQUEST_TIMEOUT",
        |a| a.http_request_timeout = some("x"),
        "HTTP_REQUEST_TIMEOUT",
    ),
    (
        "HTTP_MAX_BODY_BYTES",
        |a| a.http_max_body_bytes = some("x"),
        "HTTP_MAX_BODY_BYTES",
    ),
    (
        "SHUTDOWN_GRACE_PERIOD",
        |a| a.shutdown_grace_period = some("x"),
        "SHUTDOWN_GRACE_PERIOD",
    ),
    ("EVENT_TYPES", |a| a.event_types = some(""), "EVENT_TYPES"),
    (
        "KAFKA_BOOTSTRAP_SERVERS",
        |a| a.kafka.bootstrap_servers = some("x"),
        "KAFKA_BOOTSTRAP_SERVERS",
    ),
    ("KAFKA_TOPIC", |a| a.kafka.topic = some(""), "KAFKA_TOPIC"),
    (
        "UNREAD_COUNT_TOPIC",
        |a| a.kafka.unread_count_topic = some(""),
        "UNREAD_COUNT_TOPIC",
    ),
    (
        "KAFKA_SECURITY_PROTOCOL",
        |a| a.kafka.security_protocol = some("x"),
        "KAFKA_SECURITY_PROTOCOL",
    ),
    (
        "KAFKA_SASL_MECHANISM",
        |a| a.kafka.sasl_mechanism = some("PLAIN"),
        "KAFKA_SASL_MECHANISM",
    ),
    (
        "KAFKA_SASL_USERNAME",
        |a| a.kafka.sasl_username = some("u"),
        "KAFKA_SASL_USERNAME",
    ),
    (
        "KAFKA_SASL_PASSWORD",
        |a| a.kafka.sasl_password = some("p"),
        "KAFKA_SASL_PASSWORD",
    ),
    (
        "KAFKA_TLS_CA_FILE",
        |a| a.kafka.tls_ca_file = some("c"),
        "KAFKA_TLS_CA_FILE",
    ),
    (
        "KAFKA_CLIENT_ID",
        |a| a.kafka.client_id = some(""),
        "KAFKA_CLIENT_ID",
    ),
    (
        "KAFKA_REQUEST_TIMEOUT",
        |a| a.kafka.request_timeout = some("x"),
        "KAFKA_REQUEST_TIMEOUT",
    ),
    (
        "KAFKA_CONNECT_TIMEOUT",
        |a| a.kafka.connect_timeout = some("x"),
        "KAFKA_CONNECT_TIMEOUT",
    ),
    (
        "KAFKA_FETCH_MAX_WAIT",
        |a| a.kafka.fetch_max_wait = some("x"),
        "KAFKA_FETCH_MAX_WAIT",
    ),
    (
        "KAFKA_RETRY_DELAY",
        |a| a.kafka.retry_delay = some("x"),
        "KAFKA_RETRY_DELAY",
    ),
    (
        "EVENT_MAX_DATA_BYTES",
        |a| a.streams.max_data_bytes = some("x"),
        "EVENT_MAX_DATA_BYTES",
    ),
    (
        "EVENT_WINDOW_MAX_EVENTS",
        |a| a.streams.window_max_events = some("x"),
        "EVENT_WINDOW_MAX_EVENTS",
    ),
    (
        "EVENT_WINDOW_MAX_BYTES",
        |a| a.streams.window_max_bytes = some("x"),
        "EVENT_WINDOW_MAX_BYTES",
    ),
    (
        "EVENT_WINDOW_START_EVENTS",
        |a| a.streams.window_start_events = some("x"),
        "EVENT_WINDOW_START_EVENTS",
    ),
    (
        "EVENT_REPLAY_MAX_EVENTS",
        |a| a.streams.replay_max_events = some("x"),
        "EVENT_REPLAY_MAX_EVENTS",
    ),
    (
        "EVENT_REPLAY_PERMITS",
        |a| a.streams.replay_permits = some("x"),
        "EVENT_REPLAY_PERMITS",
    ),
    (
        "EVENT_TAIL_STALE_AFTER",
        |a| a.streams.tail_stale_after = some("x"),
        "EVENT_TAIL_STALE_AFTER",
    ),
    (
        "SUBSCRIBER_BUFFER",
        |a| a.streams.subscriber_buffer = some("x"),
        "SUBSCRIBER_BUFFER",
    ),
    (
        "MAX_SUBSCRIBERS",
        |a| a.streams.max_subscribers = some("x"),
        "MAX_SUBSCRIBERS",
    ),
    (
        "STREAM_KEEP_ALIVE",
        |a| a.streams.keep_alive = some("x"),
        "STREAM_KEEP_ALIVE",
    ),
    (
        "CATCH_UP_STORE_WAIT",
        |a| a.streams.catch_up_store_wait = some("x"),
        "CATCH_UP_STORE_WAIT",
    ),
    (
        "HISTORY_CONSUMER_GROUP",
        |a| a.history.consumer_group = some(""),
        "HISTORY_CONSUMER_GROUP",
    ),
    (
        "HISTORY_BATCH_MAX_RECORDS",
        |a| a.history.batch_max_records = some("x"),
        "HISTORY_BATCH_MAX_RECORDS",
    ),
    (
        "HISTORY_SESSION_TIMEOUT",
        |a| a.history.session_timeout = some("x"),
        "HISTORY_SESSION_TIMEOUT",
    ),
    (
        "HISTORY_EVENT_TYPES",
        |a| a.history.types = some("X"),
        "HISTORY_EVENT_TYPES",
    ),
    ("HISTORY_TTL", |a| a.history.ttl = some("x"), "HISTORY_TTL"),
    ("HISTORY_CAP", |a| a.history.cap = some("x"), "HISTORY_CAP"),
    (
        "HISTORY_PROGRESS_REFRESH",
        |a| a.history.progress_refresh = some("x"),
        "HISTORY_PROGRESS_REFRESH",
    ),
    (
        "IAM_EVENTS_ENABLED",
        |a| a.iam.enabled = some("x"),
        "IAM_EVENTS_ENABLED",
    ),
    (
        "IAM_EVENTS_TOPIC",
        |a| a.iam.events_topic = some(".."),
        "IAM_EVENTS_TOPIC",
    ),
    (
        "IAM_EVENTS_LOOKBACK",
        |a| a.iam.lookback = some("x"),
        "IAM_EVENTS_LOOKBACK",
    ),
    (
        "IAM_CLOSE_GRACE",
        |a| a.iam.close_grace = some("x"),
        "IAM_CLOSE_GRACE",
    ),
    (
        "IAM_EVENTS_REQUIRED",
        |a| a.iam.required = some("x"),
        "IAM_EVENTS_REQUIRED",
    ),
    (
        "CORS_ALLOWED_ORIGINS",
        |a| a.cors_allowed_origins = some("x"),
        "CORS_ALLOWED_ORIGINS",
    ),
    (
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        |a| a.otel_exporter_otlp_endpoint = some("x"),
        "OTEL_EXPORTER_OTLP_ENDPOINT",
    ),
    (
        "OTEL_TRACES_SAMPLER_ARG",
        |a| a.otel_traces_sampler_arg = some("x"),
        "OTEL_TRACES_SAMPLER_ARG",
    ),
];

#[test]
fn every_field_of_serve_args_is_consumed_by_from_args() {
    use clap::{Args as _, Command};

    let declared: Vec<String> = ServeArgs::augment_args(Command::new("serve"))
        .get_arguments()
        .filter_map(|argument| argument.get_env())
        .map(|name| name.to_string_lossy().into_owned())
        .collect();
    let mut tested: Vec<&str> = FIELDS.iter().map(|(variable, _, _)| *variable).collect();
    tested.sort_unstable();
    let mut declared: Vec<&str> = declared.iter().map(String::as_str).collect();
    declared.sort_unstable();
    assert_eq!(declared, tested);

    for (variable, mutate, reported) in FIELDS {
        let mut args = valid();
        mutate(&mut args);
        assert_eq!(variables(args), [reported], "{variable} is not consumed");
    }
}

mod env_file;
mod history;
mod iam;
mod kafka;
mod origins;
mod streams;
mod tracing;
mod valkey;

/// `CATCH_UP_STORE_WAIT` of `wait` beside `HISTORY_PROGRESS_REFRESH` of `refresh`.
fn wait_and_refresh(wait: &str, refresh: &str) -> ServeArgs {
    let mut args = valid();
    args.streams.catch_up_store_wait = some(wait);
    args.history.progress_refresh = some(refresh);
    args
}

const WAIT_RANGE: &str = "must be a duration from 100ms to 30s";

const WAIT_BELOW_REFRESH: &str = "must be longer than HISTORY_PROGRESS_REFRESH, so that the \
                                  progress mark can move while a catch-up stream waits for it";

#[test]
fn the_store_wait_defaults_to_three_seconds_above_the_default_refresh() {
    let config = Config::from_args(ServeArgs {
        streams: StreamArgs::default(),
        history: HistoryArgs::default(),
        ..valid()
    })
    .unwrap();

    assert_eq!(config.streams.store_wait.get(), Duration::from_secs(3));
    assert!(config.streams.store_wait.get() > config.history.progress_refresh.get());
}

#[rstest]
#[case::above_the_minimum("101ms", "100ms", Duration::from_millis(101))]
#[case::the_maximum("30s", "1s", Duration::from_secs(30))]
fn a_store_wait_inside_its_range_and_above_the_refresh_is_accepted(
    #[case] wait: &str,
    #[case] refresh: &str,
    #[case] expected: Duration,
) {
    let config = Config::from_args(wait_and_refresh(wait, refresh)).unwrap();

    assert_eq!(config.streams.store_wait.get(), expected);
}

#[rstest]
#[case::below_the_minimum("99ms")]
#[case::above_the_maximum("30001ms")]
#[case::text("soon")]
fn a_store_wait_outside_its_range_is_refused_with_the_range(#[case] wait: &str) {
    assert_eq!(
        problems(wait_and_refresh(wait, "100ms")),
        [("CATCH_UP_STORE_WAIT", WAIT_RANGE.to_owned())]
    );
}

#[rstest]
#[case::the_minimum_beside_the_least_refresh("100ms", "100ms")]
#[case::equal("1s", "1s")]
#[case::below("500ms", "1s")]
#[case::the_minimum_beside_the_default_refresh("100ms", "1s")]
#[case::the_default_beside_the_longest_refresh("3s", "10s")]
fn a_store_wait_not_above_the_refresh_is_refused(#[case] wait: &str, #[case] refresh: &str) {
    assert_eq!(
        problems(wait_and_refresh(wait, refresh)),
        [("CATCH_UP_STORE_WAIT", WAIT_BELOW_REFRESH.to_owned())]
    );
}

#[test]
fn a_store_wait_a_millisecond_above_the_refresh_is_accepted() {
    assert!(Config::from_args(wait_and_refresh("1001ms", "1s")).is_ok());
}

#[test]
fn the_store_wait_rule_is_skipped_when_either_variable_is_invalid() {
    let unparsable_wait = wait_and_refresh("soon", "1s");
    let unparsable_refresh = wait_and_refresh("3s", "often");

    assert_eq!(variables(unparsable_wait), ["CATCH_UP_STORE_WAIT"]);
    assert_eq!(variables(unparsable_refresh), ["HISTORY_PROGRESS_REFRESH"]);
}

#[test]
fn an_invalid_store_wait_never_echoes_its_value() {
    let problems = problems(wait_and_refresh("secret-wait", "1s"));

    assert!(
        problems
            .iter()
            .all(|(_, reason)| !reason.contains("secret"))
    );
}
