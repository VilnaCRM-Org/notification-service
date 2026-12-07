//! The org-wide end-to-end suite: the real gateway, IAM, the service, Kafka and the Valkey Cluster as one stack.
//!
//! The runner is built up by the stories of issue #25 (ADR 0033). It checks the pins of the stack first, so that a
//! floating version fails before a container starts, and exits with the result.

#[cfg(test)]
mod clients;
#[cfg(test)]
mod compose_iam;
#[cfg(test)]
mod compose_kafka;
#[cfg(test)]
mod compose_service;
#[cfg(test)]
mod contract;
#[cfg(test)]
mod gateway_seed;
#[cfg(test)]
mod pending;
#[cfg(test)]
mod pins;
#[cfg(test)]
mod producer;
#[cfg(test)]
mod recorder;
#[cfg(test)]
mod report;
#[cfg(test)]
mod run_dir;
#[cfg(test)]
mod stack;
#[cfg(test)]
mod steps;
#[cfg(test)]
mod tokens;
#[cfg(test)]
mod world;

use std::io::Write as _;
use std::path::Path;
use std::process::ExitCode;

fn main() -> ExitCode {
    let org = Path::new(env!("CARGO_MANIFEST_DIR")).join("org");
    match pins::check_directory(&org) {
        Ok(()) => ExitCode::SUCCESS,
        Err(errors) => {
            let mut stderr = std::io::stderr().lock();
            for error in errors {
                if writeln!(stderr, "pin check: {error}").is_err() {
                    break;
                }
            }
            ExitCode::FAILURE
        }
    }
}
