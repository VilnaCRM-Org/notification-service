//! The unit tests of the org suite (ADR 0033, D26): libtest tests that need no broker and no Docker daemon.
//!
//! The `wire` module of `tests/e2e/wire/` is included by path, with its tests in `org/wire/tests.rs`.
//!
//! The compose-text tests live in `compose_iam/`, `compose_kafka/`, `compose_service/` and
//! `compose_real_producers/`; the tests of `scripts/e2e-org.sh` live in `entry_script/tests.rs` (the script is not
//! a Rust module).
//!
//! Run them with `cargo test --locked -p e2e-tests --features org --test org_harness`.

#[cfg(test)]
mod attribution;
#[cfg(test)]
#[path = "attribution/tests.rs"]
mod attribution_tests;
#[cfg(test)]
mod clients;
#[cfg(test)]
#[path = "clients/tests.rs"]
mod clients_tests;
#[cfg(test)]
#[path = "compose_iam/tests.rs"]
mod compose_iam_tests;
#[cfg(test)]
#[path = "compose_kafka/tests.rs"]
mod compose_kafka_tests;
#[cfg(test)]
mod compose_pin;
#[cfg(test)]
#[path = "compose_real_producers/tests.rs"]
mod compose_real_producers_tests;
#[cfg(test)]
#[path = "compose_service/tests.rs"]
mod compose_service_tests;
#[cfg(test)]
mod contract;
#[cfg(test)]
#[path = "contract/tests.rs"]
mod contract_tests;
#[cfg(test)]
#[path = "entry_script/tests.rs"]
mod entry_script_tests;
#[cfg(test)]
mod exec_fixture;
#[cfg(test)]
mod gateway_seed;
#[cfg(test)]
#[path = "gateway_seed/tests.rs"]
mod gateway_seed_tests;
#[cfg(test)]
mod pending;
#[cfg(test)]
#[path = "pending/tests.rs"]
mod pending_tests;
#[cfg(test)]
mod pins;
#[cfg(test)]
#[path = "pins/tests.rs"]
mod pins_tests;
#[cfg(test)]
mod producer;
#[cfg(test)]
#[path = "producer/tests.rs"]
mod producer_tests;
#[cfg(test)]
mod recorder;
#[cfg(test)]
#[path = "recorder/tests.rs"]
mod recorder_tests;
#[cfg(test)]
mod report;
#[cfg(test)]
#[path = "report/collect_tests.rs"]
mod report_collect_tests;
#[cfg(test)]
#[path = "report/guard_tests.rs"]
mod report_guard_tests;
#[cfg(test)]
#[path = "report/redact_tests.rs"]
mod report_redact_tests;
#[cfg(test)]
#[path = "report/tests.rs"]
mod report_tests;
#[cfg(test)]
mod run_dir;
#[cfg(test)]
#[path = "run_dir/tests.rs"]
mod run_dir_tests;
#[cfg(test)]
mod stack;
#[cfg(test)]
#[path = "stack/tests.rs"]
mod stack_tests;
#[cfg(test)]
mod steps;
#[cfg(test)]
#[path = "steps/s1_tests.rs"]
mod steps_s1_tests;
#[cfg(test)]
#[path = "steps/s2_tests.rs"]
mod steps_s2_tests;
#[cfg(test)]
#[path = "steps/s3_tests.rs"]
mod steps_s3_tests;
#[cfg(test)]
#[path = "steps/s4_tests.rs"]
mod steps_s4_tests;
#[cfg(test)]
#[path = "steps/s5_tests.rs"]
mod steps_s5_tests;
#[cfg(test)]
#[path = "steps/s6_tests.rs"]
mod steps_s6_tests;
#[cfg(test)]
#[path = "steps/s7_tests.rs"]
mod steps_s7_tests;
#[cfg(test)]
#[path = "steps/s8_tests.rs"]
mod steps_s8_tests;
#[cfg(test)]
#[path = "steps/support_tests.rs"]
mod steps_support_tests;
#[cfg(test)]
mod tokens;
#[cfg(test)]
#[path = "tokens/tests.rs"]
mod tokens_tests;
#[cfg(test)]
#[path = "../wire/mod.rs"]
mod wire;
#[cfg(test)]
#[path = "wire/tests.rs"]
mod wire_tests;
#[cfg(test)]
#[path = "workflow/tests.rs"]
mod workflow_tests;
#[cfg(test)]
mod world;
#[cfg(test)]
#[path = "world/tests.rs"]
mod world_tests;
