//! Integration tests of the event stream: the WebSocket route over a real socket (the routes of the
//! context served on a loopback port of their own per test, and a tungstenite client), and the
//! conformance check of the producer contract.

#[cfg(test)]
mod producer_contract;
#[cfg(test)]
mod support;
#[cfg(test)]
mod ws;
