//! Where the recorder listens and who may talk to it (ADR 0033, D6): the bind rule, the peer allowlist and the
//! reading of `docker network inspect`.

use std::fmt;
use std::net::{IpAddr, Ipv4Addr};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::str::FromStr;

use serde_json::Value;

/// A network of addresses: an address and the number of leading bits that it fixes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cidr {
    network: IpAddr,
    prefix: u8,
}

/// Why a network or an address of the configuration is not one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ConfigError {
    /// The text that was refused.
    text: String,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "`{}` is not an address or a network (a.b.c.d or a.b.c.d/length)",
            self.text
        )
    }
}

impl FromStr for Cidr {
    type Err = ConfigError;

    /// `a.b.c.d/length`, an IPv6 form of it, or a bare address, which is a network of one.
    fn from_str(text: &str) -> Result<Self, ConfigError> {
        let refused = || ConfigError {
            text: text.to_owned(),
        };
        let (address, length) = match text.split_once('/') {
            Some((address, length)) => (address, Some(length)),
            None => (text, None),
        };
        let network: IpAddr = address.trim().parse().map_err(|_error| refused())?;
        let width: u8 = if network.is_ipv4() { 32 } else { 128 };
        let prefix = match length {
            Some(length) => length.trim().parse().map_err(|_error| refused())?,
            None => width,
        };
        if prefix > width {
            return Err(refused());
        }
        Ok(Self { network, prefix })
    }
}

impl Cidr {
    /// True when `ip` is in the network; an address of the other family never is.
    pub(crate) fn contains(&self, ip: IpAddr) -> bool {
        match (self.network, ip) {
            (IpAddr::V4(network), IpAddr::V4(ip)) => {
                let mask = u32::MAX
                    .checked_shl(u32::from(32_u8.saturating_sub(self.prefix)))
                    .unwrap_or(0);
                u32::from(network) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(network), IpAddr::V6(ip)) => {
                let mask = u128::MAX
                    .checked_shl(u32::from(128_u8.saturating_sub(self.prefix)))
                    .unwrap_or(0);
                u128::from(network) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

/// The peers that may use the recorder: loopback and the networks that were added.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Allow {
    networks: Vec<Cidr>,
}

impl Allow {
    /// Loopback and `networks`.
    pub(crate) const fn new(networks: Vec<Cidr>) -> Self {
        Self { networks }
    }

    /// The networks of a comma-separated list such as the value of `ORG_E2E_RECORDER_ALLOW`; the empty text has
    /// none.
    pub(crate) fn parse_list(list: &str) -> Result<Vec<Cidr>, ConfigError> {
        list.split(',')
            .map(str::trim)
            .filter(|item| !item.is_empty())
            .map(str::parse)
            .collect()
    }

    /// True for loopback and for an address of a network that was added; an IPv4 address in its IPv6 form counts as
    /// the IPv4 address.
    pub(crate) fn contains(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        ip.is_loopback() || self.networks.iter().any(|network| network.contains(ip))
    }
}

/// The configuration entries of the first network of `docker network inspect` that have `key`.
fn ipam_values<'a>(inspect: &'a Value, key: &'a str) -> impl Iterator<Item = &'a str> {
    inspect
        .pointer("/0/IPAM/Config")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(move |entry| entry.get(key).and_then(Value::as_str))
}

/// The IPv4 gateway of the network that the output `inspect` of `docker network inspect` describes: on Linux the
/// address that `host-gateway` resolves to for the default bridge.
pub(crate) fn gateway_of(inspect: &str) -> Option<Ipv4Addr> {
    let inspect: Value = serde_json::from_str(inspect).ok()?;
    ipam_values(&inspect, "Gateway").find_map(|gateway| gateway.parse().ok())
}

/// The subnets of the network that `inspect` describes.
pub(crate) fn subnets_of(inspect: &str) -> Vec<Cidr> {
    let Ok(inspect) = serde_json::from_str::<Value>(inspect) else {
        return Vec::new();
    };
    ipam_values(&inspect, "Subnet")
        .filter_map(|subnet| subnet.parse().ok())
        .collect()
}

/// Why the bind address could not be chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BindError {
    /// `ORG_E2E_RECORDER_BIND` is not an address.
    Invalid(String),
    /// On Linux, and the default bridge has no IPv4 gateway to read.
    NoBridge,
}

impl fmt::Display for BindError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(text) => {
                write!(
                    formatter,
                    "ORG_E2E_RECORDER_BIND `{text}` is not an address"
                )
            }
            Self::NoBridge => formatter.write_str(
                "the default bridge of Docker has no IPv4 gateway; set ORG_E2E_RECORDER_BIND",
            ),
        }
    }
}

/// The address that the recorder listens on. `over` is `ORG_E2E_RECORDER_BIND` and wins. Otherwise: on Linux the
/// gateway of the default bridge, which is what `host.docker.internal` resolves to from the compose network (never
/// `0.0.0.0` and never an address of the compose network, which the gateway container cannot reach as
/// `host.docker.internal`); on another host `127.0.0.1`, to which Docker Desktop forwards that name.
pub(crate) fn default_bind(
    linux: bool,
    bridge: Option<Ipv4Addr>,
    over: Option<&str>,
) -> Result<IpAddr, BindError> {
    if let Some(text) = over {
        return text
            .trim()
            .parse()
            .map_err(|_error| BindError::Invalid(text.to_owned()));
    }
    match (linux, bridge) {
        (true, Some(gateway)) => Ok(IpAddr::V4(gateway)),
        (true, None) => Err(BindError::NoBridge),
        (false, _) => Ok(IpAddr::V4(Ipv4Addr::LOCALHOST)),
    }
}

/// The address to bind after the probe through the gateway failed with `component`: `0.0.0.0` on a host that is not
/// Linux when the failure is the gateway's or the recorder's (the caller warns and keeps the allowlist); nothing on
/// Linux, where the failure is the component `recorder`, and nothing for a failure of another component, which
/// the bind address does not explain.
pub(crate) fn bind_after_failed_probe(linux: bool, component: &str) -> Option<IpAddr> {
    if linux || !matches!(component, "recorder" | "gateway") {
        None
    } else {
        Some(IpAddr::V4(Ipv4Addr::UNSPECIFIED))
    }
}

/// Why `docker network inspect` gave no text.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct InspectError {
    /// What went wrong.
    reason: String,
}

impl fmt::Display for InspectError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "docker network inspect failed: {}", self.reason)
    }
}

/// [`inspect`] on a thread of the blocking pool, for a caller that runs inside the async runtime: the child process
/// is waited for there and not on a worker of the runtime.
pub(crate) async fn inspect_async(
    docker: PathBuf,
    network: String,
) -> Result<String, InspectError> {
    tokio::task::spawn_blocking(move || inspect(&docker, &network))
        .await
        .map_err(|error| InspectError {
            reason: error.to_string(),
        })?
}

/// The output of `docker network inspect <network>` of the command `docker`.
pub(crate) fn inspect(docker: &Path, network: &str) -> Result<String, InspectError> {
    let mut command = Command::new(docker);
    command.args(["network", "inspect", network]);
    let output = crate::stack::output_within(&mut command, crate::stack::BLOCKING_LIMIT)
        .map_err(|error| InspectError {
            reason: error.to_string(),
        })?
        .ok_or_else(|| InspectError {
            reason: format!(
                "no end within {:?}; the command was killed",
                crate::stack::BLOCKING_LIMIT
            ),
        })?;
    if !output.status.success() {
        return Err(InspectError {
            reason: format!("exit status {}", output.status),
        });
    }
    String::from_utf8(output.stdout).map_err(|error| InspectError {
        reason: error.to_string(),
    })
}
