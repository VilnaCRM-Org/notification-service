//! Who writes the log.

use crate::cli::ServeArgs;
use crate::telemetry::format::Identity;

/// The modes of the service. A mode that is none of them is not repeated in the log.
const MODES: [&str; 3] = ["dev", "test", "prod"];

/// The longest name of a deployment, in characters.
const MAX_NAME: usize = 63;

/// Whether `name` can name a deployment: lower-case letters, digits and `-`, 1 to 63 characters.
#[must_use]
pub fn is_deployment(name: &str) -> bool {
    (1..=MAX_NAME).contains(&name.len())
        && name
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'-'))
}

/// The identity of this service in the place that `args` name: the deployment, or the mode when it
/// is unset, because every cluster runs the service in the mode `prod`.
///
/// It is read before the configuration is validated, so that the report of an invalid one carries
/// the same name as every other line; an invalid name is not repeated.
#[must_use]
pub fn identity(args: &ServeArgs) -> Identity {
    let deployment = args.deployment_environment.as_deref();
    let mode = args.app_env.as_deref();
    Identity {
        service: "notification-service",
        release: env!("CARGO_PKG_VERSION").to_owned(),
        environment: deployment
            .filter(|name| is_deployment(name))
            .or_else(|| mode.filter(|mode| MODES.contains(mode)))
            .unwrap_or("prod")
            .to_owned(),
    }
}

#[cfg(test)]
mod tests;
