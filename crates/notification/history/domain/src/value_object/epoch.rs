//! The epoch of an owner's arrival index.

use std::fmt;

/// The random 64-bit number that names one life of the arrival index of an owner (decision D3).
///
/// A cursor carries it so that the store can tell a cursor of this index from a forged one, one of
/// another owner and one of keys that expired. Written as 16 lower-case hexadecimal digits.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Epoch(u64);

impl Epoch {
    /// The epoch with the number `value`.
    #[must_use]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    /// An epoch made of the eight `bytes` that the adapter read from the operating system.
    ///
    /// The result is never zero: all-zero bytes give the epoch 1, so that a stored epoch of 0 can
    /// only mean that none exists.
    #[must_use]
    pub const fn random(bytes: [u8; 8]) -> Self {
        let value = u64::from_be_bytes(bytes);
        if value == 0 { Self(1) } else { Self(value) }
    }

    /// The number.
    #[must_use]
    pub const fn value(self) -> u64 {
        self.0
    }
}

/// An epoch or a cursor is never printed by `Debug`: it must not reach a log line.
impl fmt::Debug for Epoch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Epoch(..)")
    }
}

impl fmt::Display for Epoch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{:016x}", self.0)
    }
}

#[cfg(test)]
mod tests;
