//! The settings of the Valkey Cluster of the notification history: the seed URLs and the two time
//! limits. An unset or blank `VALKEY_URLS` disables the history; the time limits are validated
//! either way, so that `check-config` finds a fault before a cluster is added. A reason never holds
//! a URL, which may carry a password.

use std::time::Duration;

use history_infrastructure::ValkeyLink;

use super::{Collector, Invalid, Parsed, ca_file, duration};
use crate::cli::ValkeyArgs;

/// The default of `VALKEY_CONNECT_TIMEOUT`.
const CONNECT_DEFAULT: Duration = Duration::from_secs(2);
/// The default of `VALKEY_COMMAND_TIMEOUT`.
const COMMAND_DEFAULT: Duration = Duration::from_secs(1);
/// The bounds of `VALKEY_CONNECT_TIMEOUT`.
const CONNECT_BOUNDS: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(30));
/// The bounds of `VALKEY_COMMAND_TIMEOUT`.
const COMMAND_BOUNDS: (Duration, Duration) = (Duration::from_millis(50), Duration::from_secs(10));

/// Why `VALKEY_TLS_CA_FILE` is refused without TLS.
const CA_FORBIDDEN: &str = "must not be set unless VALKEY_URLS holds rediss:// URLs";

/// The validated settings of the Valkey Cluster.
#[derive(Clone, PartialEq, Eq)]
pub struct ValkeySettings {
    /// The seed URLs (`VALKEY_URLS`), all `redis://` or all `rediss://`.
    pub urls: Vec<String>,
    /// The PEM file of the authorities that sign the certificates of the nodes
    /// (`VALKEY_TLS_CA_FILE`); `None` trusts the public roots.
    pub tls_ca_file: Option<String>,
    /// How long a connection may take (`VALKEY_CONNECT_TIMEOUT`).
    pub connect_timeout: Duration,
    /// How long one call may take (`VALKEY_COMMAND_TIMEOUT`).
    pub command_timeout: Duration,
}

impl std::fmt::Debug for ValkeySettings {
    /// The URLs are not printed: they may carry a password.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ValkeySettings")
            .field("seeds", &self.urls.len())
            .field("tls_ca_file", &self.tls_ca_file)
            .field("connect_timeout", &self.connect_timeout)
            .field("command_timeout", &self.command_timeout)
            .finish()
    }
}

/// Parses each variable of `args` and records its problem. The settings are `Ok(None)` while
/// `VALKEY_URLS` is unset or blank.
pub(super) fn valkey_settings(
    collector: &mut Collector,
    args: &ValkeyArgs,
) -> Result<Option<ValkeySettings>, Invalid> {
    let urls = collector.collect("VALKEY_URLS", urls(args.urls.as_deref()));
    let tls_ca_file = tls_ca_file(collector, args.tls_ca_file.as_deref(), urls.as_ref());
    let connect = collector.collect(
        "VALKEY_CONNECT_TIMEOUT",
        timeout(
            args.connect_timeout.as_deref(),
            CONNECT_DEFAULT,
            CONNECT_BOUNDS,
            "must be a duration from 100ms to 30s",
        ),
    );
    let command = collector.collect(
        "VALKEY_COMMAND_TIMEOUT",
        timeout(
            args.command_timeout.as_deref(),
            COMMAND_DEFAULT,
            COMMAND_BOUNDS,
            "must be a duration from 50ms to 10s",
        ),
    );
    let (Some(urls), Some(connect_timeout), Some(command_timeout)) = (urls, connect, command)
    else {
        return Err(Invalid);
    };
    Ok(urls.map(|urls| ValkeySettings {
        urls,
        tls_ca_file,
        connect_timeout,
        command_timeout,
    }))
}

/// `VALKEY_TLS_CA_FILE`: absent, or the path of a readable PEM file with at least one certificate,
/// and then only with `rediss://` seeds. The file is not looked at while `VALKEY_URLS` is invalid,
/// which `urls` being `None` says; that problem is already reported.
fn tls_ca_file(
    collector: &mut Collector,
    path: Option<&str>,
    urls: Option<&Option<Vec<String>>>,
) -> Option<String> {
    let path = path?;
    let tls = (urls?.iter().flatten()).any(|url| url.starts_with("rediss://"));
    let outcome = if tls {
        ca_file(path)
    } else {
        Err(CA_FORBIDDEN.to_owned())
    };
    collector.collect("VALKEY_TLS_CA_FILE", outcome)
}

/// `VALKEY_URLS`: unset or blank (compose passes an empty value through) means no history;
/// otherwise a comma-separated list of seeds that the client accepts.
fn urls(raw: Option<&str>) -> Parsed<Option<Vec<String>>> {
    let Some(value) = raw.filter(|value| !value.trim().is_empty()) else {
        return Ok(None);
    };
    let seeds: Vec<String> = value
        .split(',')
        .map(|seed| seed.trim().to_owned())
        .collect();
    let usable = seeds.iter().all(|seed| !seed.is_empty())
        && ValkeyLink::new(&seeds, CONNECT_DEFAULT, COMMAND_DEFAULT).is_ok();
    if usable {
        Ok(Some(seeds))
    } else {
        Err("must be a comma-separated list of redis:// URLs or of rediss:// URLs".to_owned())
    }
}

/// A duration within `bounds`, both ends included.
fn timeout(
    raw: Option<&str>,
    default: Duration,
    bounds: (Duration, Duration),
    reason: &str,
) -> Parsed<Duration> {
    let value = duration(raw, default)?;
    if (bounds.0..=bounds.1).contains(&value) {
        Ok(value)
    } else {
        Err(reason.to_owned())
    }
}
