//! The command line of the service binary.
//!
//! Every setting is an `Option<String>` bound to its environment variable, so clap never rejects a
//! value: [`crate::config::Config::from_args`] parses and validates all of them and names the
//! variable of every problem. `--help` names each variable and never prints a value, and the
//! `Debug` output prints the value of a set secret, such as a password or the Valkey URLs, as
//! `<redacted>`. A secret flag takes the next
//! token as its value even when it starts with `-`, so a usage error never names a secret.

use std::fmt;
use std::path::PathBuf;

use clap::{Args, Parser, Subcommand};

/// Service binary of the template: serves the API and runs the maintenance commands.
#[derive(Debug, Parser)]
#[command(name = "service", version, about)]
pub struct Cli {
    /// The command to run.
    #[command(subcommand)]
    pub command: Command,
}

/// The commands of the binary.
#[derive(Debug, Subcommand)]
pub enum Command {
    /// Validate the configuration, start logging, serve until SIGTERM or SIGINT, then drain.
    Serve(ServeArgs),
    /// Validate the configuration of `serve` without opening a socket or contacting a dependency.
    CheckConfig(ServeArgs),
    /// Write the REST API contract (YAML) to a file or to standard output.
    OpenapiExport(ExportArgs),
    /// Write the GraphQL schema (SDL) to a file or to standard output.
    GraphqlExport(ExportArgs),
    /// Ask a running service whether it is alive (on the loopback interface or the `APP_HOST` address).
    Healthcheck(HealthcheckArgs),
}

/// Settings of the Valkey Cluster of the notification history.
#[derive(Clone, Default, Args)]
pub struct ValkeyArgs {
    /// Comma-separated seed URLs of the cluster, all `redis://` or all `rediss://` (unset or blank
    /// disables the notification history).
    #[arg(long = "valkey-urls", env = "VALKEY_URLS", hide_env_values = true)]
    pub urls: Option<String>,
    /// PEM file of the certificate authorities the nodes' certificates must chain to, instead of
    /// the public roots; only with `rediss://` URLs. Read again at every new connection.
    #[arg(
        id = "valkey_tls_ca_file",
        long = "valkey-tls-ca-file",
        env = "VALKEY_TLS_CA_FILE",
        hide_env_values = true
    )]
    pub tls_ca_file: Option<String>,
    /// How long a connection to the cluster may take, 100ms to 30s (default 2s).
    #[arg(
        id = "valkey_connect_timeout",
        long = "valkey-connect-timeout",
        env = "VALKEY_CONNECT_TIMEOUT",
        hide_env_values = true
    )]
    pub connect_timeout: Option<String>,
    /// How long one call to the cluster may take, 50ms to 10s (default 1s).
    #[arg(
        id = "valkey_command_timeout",
        long = "valkey-command-timeout",
        env = "VALKEY_COMMAND_TIMEOUT",
        hide_env_values = true
    )]
    pub command_timeout: Option<String>,
}

/// Every field as the derived `Debug` prints it, except the value of a set `VALKEY_URLS`, which
/// may carry a password and is printed as `<redacted>`.
impl fmt::Debug for ValkeyArgs {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ValkeyArgs")
            .field("urls", &Redacted(self.urls.as_deref()))
            .field("tls_ca_file", &self.tls_ca_file)
            .field("connect_timeout", &self.connect_timeout)
            .field("command_timeout", &self.command_timeout)
            .finish()
    }
}

/// Settings of `serve` and `check-config`: every service variable.
#[derive(Debug, Clone, Default, Args)]
pub struct ServeArgs {
    /// Deployment environment: `dev`, `test` or `prod` (default `prod`).
    #[arg(long = "app-env", env = "APP_ENV", hide_env_values = true)]
    pub app_env: Option<String>,
    /// Name of the deployment in every log line (default: the value of `APP_ENV`).
    #[arg(
        long = "deployment-environment",
        env = "DEPLOYMENT_ENVIRONMENT",
        hide_env_values = true
    )]
    pub deployment_environment: Option<String>,
    /// IP address to listen on (default `0.0.0.0`).
    #[arg(long = "app-host", env = "APP_HOST", hide_env_values = true)]
    pub app_host: Option<String>,
    /// TCP port to listen on, 0 to 65535; 0 selects any free port (default 8081).
    #[arg(long = "app-port", env = "APP_PORT", hide_env_values = true)]
    pub app_port: Option<String>,
    /// `tracing` filter directives of the log output (default `info`).
    #[arg(long = "log-level", env = "LOG_LEVEL", hide_env_values = true)]
    pub log_level: Option<String>,
    /// Settings of the Valkey Cluster of the notification history.
    #[command(flatten)]
    pub valkey: ValkeyArgs,
    /// Timeout of one health probe (default 3s).
    #[arg(
        long = "health-probe-timeout",
        env = "HEALTH_PROBE_TIMEOUT",
        hide_env_values = true
    )]
    pub health_probe_timeout: Option<String>,
    /// Budget of one HTTP request (default 10s).
    #[arg(
        long = "http-request-timeout",
        env = "HTTP_REQUEST_TIMEOUT",
        hide_env_values = true
    )]
    pub http_request_timeout: Option<String>,
    /// Largest accepted request body in bytes, 1024 to 10485760 (default 65536).
    #[arg(
        long = "http-max-body-bytes",
        env = "HTTP_MAX_BODY_BYTES",
        hide_env_values = true
    )]
    pub http_max_body_bytes: Option<String>,
    /// How long in-flight requests may finish after a termination signal (default 30s; must be longer than the stream keep-alive).
    #[arg(
        long = "shutdown-grace-period",
        env = "SHUTDOWN_GRACE_PERIOD",
        hide_env_values = true
    )]
    pub shutdown_grace_period: Option<String>,
    /// Comma-separated names of the subscribable event types, 1 to 1000 distinct names (default:
    /// none).
    #[arg(long = "event-types", env = "EVENT_TYPES", hide_env_values = true)]
    pub event_types: Option<String>,
    /// Settings of the Kafka connection.
    #[command(flatten)]
    pub kafka: KafkaArgs,
    /// Limits of the event stream.
    #[command(flatten)]
    pub streams: StreamArgs,
    /// Settings of the notification history.
    #[command(flatten)]
    pub history: HistoryArgs,
    /// Settings of the IAM events that end the streams of revoked access.
    #[command(flatten)]
    pub iam: IamArgs,
    /// `*`, or comma-separated origins such as `https://app.example.com` whose pages may use the
    /// service (default: none).
    #[arg(
        long = "cors-allowed-origins",
        env = "CORS_ALLOWED_ORIGINS",
        hide_env_values = true
    )]
    pub cors_allowed_origins: Option<String>,
    /// Base URL of the OTLP/HTTP collector that receives the traces, `http` or `https` without
    /// credentials or query (default: unset, no traces are exported).
    #[arg(
        long = "otel-exporter-otlp-endpoint",
        env = "OTEL_EXPORTER_OTLP_ENDPOINT",
        hide_env_values = true
    )]
    pub otel_exporter_otlp_endpoint: Option<String>,
    /// Share of the traces that this node starts and exports, 0 to 1 (default 1); a trace that a
    /// producer or the gateway started follows their decision.
    #[arg(
        long = "otel-traces-sampler-arg",
        env = "OTEL_TRACES_SAMPLER_ARG",
        hide_env_values = true
    )]
    pub otel_traces_sampler_arg: Option<String>,
}

/// Settings of the Kafka connection of the event stream.
#[derive(Clone, Default, Args)]
pub struct KafkaArgs {
    /// Comma-separated `host:port` addresses of the brokers, 1 to 16 (required).
    #[arg(
        long = "kafka-bootstrap-servers",
        env = "KAFKA_BOOTSTRAP_SERVERS",
        hide_env_values = true
    )]
    pub bootstrap_servers: Option<String>,
    /// Topic of the events (default `notifications`).
    #[arg(long = "kafka-topic", env = "KAFKA_TOPIC", hide_env_values = true)]
    pub topic: Option<String>,
    /// Topic that the unread counts are written to and read from: a Kafka topic name other than
    /// `KAFKA_TOPIC` and `IAM_EVENTS_TOPIC` (default: unset, they go to `KAFKA_TOPIC`).
    #[arg(
        long = "unread-count-topic",
        env = "UNREAD_COUNT_TOPIC",
        hide_env_values = true
    )]
    pub unread_count_topic: Option<String>,
    /// `plaintext`, `ssl`, `sasl_plaintext` or `sasl_ssl` (default `plaintext`).
    #[arg(
        long = "kafka-security-protocol",
        env = "KAFKA_SECURITY_PROTOCOL",
        hide_env_values = true
    )]
    pub security_protocol: Option<String>,
    /// `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`; only with a SASL protocol.
    #[arg(
        long = "kafka-sasl-mechanism",
        env = "KAFKA_SASL_MECHANISM",
        hide_env_values = true
    )]
    pub sasl_mechanism: Option<String>,
    /// SASL user name; only with a SASL protocol.
    #[arg(
        long = "kafka-sasl-username",
        env = "KAFKA_SASL_USERNAME",
        hide_env_values = true
    )]
    pub sasl_username: Option<String>,
    /// SASL password; only with a SASL protocol, never printed.
    // The token after the flag is always the value, also when it starts with `-`, so a usage error
    // never names the password.
    #[arg(
        long = "kafka-sasl-password",
        env = "KAFKA_SASL_PASSWORD",
        hide_env_values = true,
        allow_hyphen_values = true
    )]
    pub sasl_password: Option<String>,
    /// PEM file of the certificate authorities the brokers' certificates must chain to, instead of
    /// the public roots; only with `ssl` or `sasl_ssl`. Read again at every new connection.
    #[arg(
        long = "kafka-tls-ca-file",
        env = "KAFKA_TLS_CA_FILE",
        hide_env_values = true
    )]
    pub tls_ca_file: Option<String>,
    /// Client id of every Kafka connection, 1 to 128 characters (default `notification-service`).
    #[arg(
        long = "kafka-client-id",
        env = "KAFKA_CLIENT_ID",
        hide_env_values = true
    )]
    pub client_id: Option<String>,
    /// Request time-out of the client, `1s` to `30s` (default 3s).
    #[arg(
        long = "kafka-request-timeout",
        env = "KAFKA_REQUEST_TIMEOUT",
        hide_env_values = true
    )]
    pub request_timeout: Option<String>,
    /// Connect time-out of the client, `100ms` to `30s` and not longer than the request time-out
    /// (default 2s).
    #[arg(
        long = "kafka-connect-timeout",
        env = "KAFKA_CONNECT_TIMEOUT",
        hide_env_values = true
    )]
    pub connect_timeout: Option<String>,
    /// Long-poll wait of the tail, `50ms` to `5s` (default 500ms).
    #[arg(
        long = "kafka-fetch-max-wait",
        env = "KAFKA_FETCH_MAX_WAIT",
        hide_env_values = true
    )]
    pub fetch_max_wait: Option<String>,
    /// Pause after a failed round of the tail, `100ms` to `1m` (default 1s).
    #[arg(
        long = "kafka-retry-delay",
        env = "KAFKA_RETRY_DELAY",
        hide_env_values = true
    )]
    pub retry_delay: Option<String>,
}

/// Every field as the derived `Debug` prints it, except the value of a set `KAFKA_SASL_PASSWORD`,
/// which is printed as `<redacted>`.
impl fmt::Debug for KafkaArgs {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KafkaArgs")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("topic", &self.topic)
            .field("unread_count_topic", &self.unread_count_topic)
            .field("security_protocol", &self.security_protocol)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field("sasl_password", &Redacted(self.sasl_password.as_deref()))
            .field("tls_ca_file", &self.tls_ca_file)
            .field("client_id", &self.client_id)
            .field("request_timeout", &self.request_timeout)
            .field("connect_timeout", &self.connect_timeout)
            .field("fetch_max_wait", &self.fetch_max_wait)
            .field("retry_delay", &self.retry_delay)
            .finish()
    }
}

/// The `Debug` stand-in of an optional secret: it prints like the `Option` it wraps, with
/// `<redacted>` in place of a set value, so a reader still sees whether the secret is set.
struct Redacted<'secret>(Option<&'secret str>);

impl fmt::Debug for Redacted<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(_) => formatter
                .debug_tuple("Some")
                .field(&format_args!("<redacted>"))
                .finish(),
            None => formatter.write_str("None"),
        }
    }
}

/// Limits of the event stream.
#[derive(Debug, Clone, Default, Args)]
pub struct StreamArgs {
    /// Largest record value in bytes, 1 to 1048576 (default 65536).
    #[arg(
        long = "event-max-data-bytes",
        env = "EVENT_MAX_DATA_BYTES",
        hide_env_values = true
    )]
    pub max_data_bytes: Option<String>,
    /// Events in the memory window, 1 to 10000000 (default 100000).
    #[arg(
        long = "event-window-max-events",
        env = "EVENT_WINDOW_MAX_EVENTS",
        hide_env_values = true
    )]
    pub window_max_events: Option<String>,
    /// Bytes in the memory window, 2097152 to 17179869184 (default 67108864).
    #[arg(
        long = "event-window-max-bytes",
        env = "EVENT_WINDOW_MAX_BYTES",
        hide_env_values = true
    )]
    pub window_max_bytes: Option<String>,
    /// Offsets below the end of the topic read at start, 0 to 10000000 (default 100000).
    #[arg(
        long = "event-window-start-events",
        env = "EVENT_WINDOW_START_EVENTS",
        hide_env_values = true
    )]
    pub window_start_events: Option<String>,
    /// Offsets below the tail a replay may reach, 1 to 100000000 (default 1000000).
    #[arg(
        long = "event-replay-max-events",
        env = "EVENT_REPLAY_MAX_EVENTS",
        hide_env_values = true
    )]
    pub replay_max_events: Option<String>,
    /// Concurrent replay reads of the node, 1 to 64 (default 4).
    #[arg(
        long = "event-replay-permits",
        env = "EVENT_REPLAY_PERMITS",
        hide_env_values = true
    )]
    pub replay_permits: Option<String>,
    /// Age at which the readiness probe of the tail fails, `1s` to `5m` (default 10s).
    #[arg(
        long = "event-tail-stale-after",
        env = "EVENT_TAIL_STALE_AFTER",
        hide_env_values = true
    )]
    pub tail_stale_after: Option<String>,
    /// Queued events per subscriber, 1 to 65536 (default 256).
    #[arg(
        long = "subscriber-buffer",
        env = "SUBSCRIBER_BUFFER",
        hide_env_values = true
    )]
    pub subscriber_buffer: Option<String>,
    /// Subscribers of the node, 1 to 1000000 (default 100000).
    #[arg(
        long = "max-subscribers",
        env = "MAX_SUBSCRIBERS",
        hide_env_values = true
    )]
    pub max_subscribers: Option<String>,
    /// Keep-alive, WebSocket ping, send bound and write deadline, `1s` to `5m` (default 15s).
    #[arg(
        long = "stream-keep-alive",
        env = "STREAM_KEEP_ALIVE",
        hide_env_values = true
    )]
    pub keep_alive: Option<String>,
    /// How long a catch-up stream waits for the notification store to reach the hub position,
    /// `100ms` to `30s` (default 3s); it must be above `HISTORY_PROGRESS_REFRESH`.
    #[arg(
        long = "catch-up-store-wait",
        env = "CATCH_UP_STORE_WAIT",
        hide_env_values = true
    )]
    pub catch_up_store_wait: Option<String>,
}

/// Settings of the IAM tail, which ends the streams that an IAM event revokes.
#[derive(Debug, Clone, Default, Args)]
pub struct IamArgs {
    /// Whether the node reads the IAM topic, `true` or `false` (default `true`).
    #[arg(
        long = "iam-events-enabled",
        env = "IAM_EVENTS_ENABLED",
        hide_env_values = true
    )]
    pub enabled: Option<String>,
    /// The topic of the IAM events: a Kafka topic name other than `KAFKA_TOPIC` (default
    /// `iam.events.v1`).
    #[arg(
        long = "iam-events-topic",
        env = "IAM_EVENTS_TOPIC",
        hide_env_values = true
    )]
    pub events_topic: Option<String>,
    /// How far before the start of the node the first read begins, `0s` to `168h` (default 15m);
    /// it must not be shorter than `IAM_CLOSE_GRACE`.
    #[arg(
        long = "iam-events-lookback",
        env = "IAM_EVENTS_LOOKBACK",
        hide_env_values = true
    )]
    pub lookback: Option<String>,
    /// How long after a closure a stream without a policy version still counts as opened before
    /// it, `0s` to `10m` (default 30s).
    #[arg(
        long = "iam-close-grace",
        env = "IAM_CLOSE_GRACE",
        hide_env_values = true
    )]
    pub close_grace: Option<String>,
    /// Whether `GET /api/health` fails while the IAM tail is not ready, `true` or `false` (default
    /// `false`).
    #[arg(
        long = "iam-events-required",
        env = "IAM_EVENTS_REQUIRED",
        hide_env_values = true
    )]
    pub required: Option<String>,
}

/// Settings of the notification history. They only matter while `VALKEY_URLS` is set; they are
/// validated either way.
#[derive(Debug, Clone, Default, Args)]
pub struct HistoryArgs {
    /// Consumer group of the history, 1 to 255 characters of `A-Za-z0-9._-` (default
    /// `notification-history`).
    #[arg(
        long = "history-consumer-group",
        env = "HISTORY_CONSUMER_GROUP",
        hide_env_values = true
    )]
    pub consumer_group: Option<String>,
    /// Most records one round of the history consumer reads, 1 to 10000 (default 500).
    #[arg(
        long = "history-batch-max-records",
        env = "HISTORY_BATCH_MAX_RECORDS",
        hide_env_values = true
    )]
    pub batch_max_records: Option<String>,
    /// How long the broker waits for a heartbeat of the history consumer before it takes the
    /// partitions away, `6s` to `5m` (default 10s). It bounds the rejoin after a broker restart.
    #[arg(
        long = "history-session-timeout",
        env = "HISTORY_SESSION_TIMEOUT",
        hide_env_values = true
    )]
    pub session_timeout: Option<String>,
    /// Comma-separated `<type>` or `<type>:<member>+<member>` entries: the event types the history
    /// stores and the members of `data` that become parameters (default: none).
    #[arg(
        long = "history-event-types",
        env = "HISTORY_EVENT_TYPES",
        hide_env_values = true
    )]
    pub types: Option<String>,
    /// How long a notification lives, `1m` to `168h` (default 24h).
    #[arg(long = "history-ttl", env = "HISTORY_TTL", hide_env_values = true)]
    pub ttl: Option<String>,
    /// Most notifications an owner keeps, 10 to 100 (default 100).
    #[arg(long = "history-cap", env = "HISTORY_CAP", hide_env_values = true)]
    pub cap: Option<String>,
    /// How often the history consumer rewrites an unchanged progress mark, `100ms` to `10s`
    /// (default 1s).
    #[arg(
        long = "history-progress-refresh",
        env = "HISTORY_PROGRESS_REFRESH",
        hide_env_values = true
    )]
    pub progress_refresh: Option<String>,
}

/// Arguments of `openapi-export` and `graphql-export`.
#[derive(Debug, Clone, Args)]
pub struct ExportArgs {
    /// File to write; standard output when absent.
    #[arg(long)]
    pub output: Option<PathBuf>,
}

/// Arguments of `healthcheck`.
#[derive(Debug, Clone, Args)]
pub struct HealthcheckArgs {
    /// TCP port of the service (default 8081).
    #[arg(long = "port", env = "APP_PORT", hide_env_values = true)]
    pub port: Option<String>,
    /// IP address the service listens on; the loopback interface is probed when it is an
    /// unspecified address such as `0.0.0.0` (default `127.0.0.1`).
    #[arg(long = "host", env = "APP_HOST", hide_env_values = true)]
    pub host: Option<String>,
}

#[cfg(test)]
mod tests;
