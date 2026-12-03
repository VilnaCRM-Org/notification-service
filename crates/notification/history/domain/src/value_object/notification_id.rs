//! The id of a notification.

use std::fmt;

use uuid::Uuid;
use uuid::fmt::Hyphenated;

use crate::error::InvalidValue;

/// The `id` of the envelope that made the notification: a UUID. It is read in the 36-character
/// hyphenated form only, in either case, and written in lower case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NotificationId(Uuid);

impl NotificationId {
    /// Wraps a UUID.
    #[must_use]
    pub const fn new(value: Uuid) -> Self {
        Self(value)
    }

    /// Reads a UUID in the hyphenated form.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidValue::NotificationId`] for any other length or form, `Uuid::try_parse`
    /// also reads the simple, braced and URN forms, which have other lengths.
    pub fn parse(text: &str) -> Result<Self, InvalidValue> {
        if text.len() != Hyphenated::LENGTH {
            return Err(InvalidValue::NotificationId);
        }
        Uuid::try_parse(text)
            .map(Self)
            .map_err(|_error| InvalidValue::NotificationId)
    }

    /// The UUID.
    #[must_use]
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl fmt::Display for NotificationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0.hyphenated(), formatter)
    }
}

#[cfg(test)]
mod tests;
