//! Integration tests of the service binary: it is spawned as a process, with a cleared environment.

#[cfg(test)]
mod bootstrap;
#[cfg(test)]
mod broker;
#[cfg(test)]
mod catch_up_stream;
#[cfg(test)]
mod check_config;
#[cfg(test)]
mod client;
#[cfg(test)]
mod cluster;
#[cfg(test)]
mod export;
#[cfg(test)]
mod graphql_sse;
#[cfg(test)]
mod healthcheck;
#[cfg(test)]
mod history_group;
#[cfg(test)]
mod history_parity;
#[cfg(test)]
mod history_runtime;
#[cfg(test)]
mod iam_gap;
#[cfg(test)]
mod limit;
#[cfg(test)]
mod log_leaks;
#[cfg(test)]
mod metrics;
#[cfg(test)]
#[cfg(test)]
mod panic;
#[cfg(test)]
mod private_ca;
#[cfg(test)]
mod request_target;
#[cfg(test)]
mod scope;
#[cfg(test)]
mod serve;
#[cfg(test)]
mod serve_stream;
#[cfg(test)]
mod support;
#[cfg(test)]
mod tracing;
#[cfg(test)]
mod unread_count;
