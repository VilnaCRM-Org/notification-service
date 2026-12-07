//! The unit tests of the org suite (ADR 0033, D26): libtest tests that need no broker and no Docker daemon.
//!
//! Run them with `cargo test --locked -p e2e-tests --features org --test org_harness`.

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
#[path = "pins/tests.rs"]
mod pins_tests;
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
