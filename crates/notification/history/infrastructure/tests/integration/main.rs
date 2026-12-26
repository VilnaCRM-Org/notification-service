//! Integration tests of the adapters against the test stack: the Valkey Cluster (the store) and the Kafka
//! broker (the consumer group and the publisher). Every test has a database or a topic of its own,
//! so the tests run in parallel.

#[cfg(test)]
mod catch_up;
#[cfg(test)]
mod digest;
#[cfg(test)]
mod failover;
#[cfg(test)]
mod group;
#[cfg(test)]
mod legacy;
#[cfg(test)]
mod publisher;
#[cfg(test)]
mod support;
#[cfg(test)]
mod tls;
#[cfg(test)]
mod valkey;
