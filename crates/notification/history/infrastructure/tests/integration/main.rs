//! Integration tests of the adapters against the test stack: PostgreSQL (the interim store), the Valkey Cluster (the store) and the Kafka
//! broker (the consumer group and the publisher). Every test has a database or a topic of its own,
//! so the tests run in parallel.

#[cfg(test)]
mod group;
#[cfg(test)]
mod postgres;
#[cfg(test)]
mod publisher;
#[cfg(test)]
mod support;
#[cfg(test)]
mod valkey;
