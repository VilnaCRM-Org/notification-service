//! A subject or a session id that the gateway or an IAM event names.

use crate::error::InvalidPrincipalText;

/// 1 to 255 visible ASCII characters (`!` to `~`), the rule of the gateway's session id. Compared
/// by its bytes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PrincipalText(String);

impl PrincipalText {
    /// The largest number of characters.
    pub const MAX_CHARS: usize = 255;

    /// Validates the text.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidPrincipalText`] when the text is empty, longer than [`Self::MAX_CHARS`],
    /// or holds a space, a control or a non-ASCII character.
    pub fn new(value: String) -> Result<Self, InvalidPrincipalText> {
        let invalid = value.is_empty()
            || value.len() > Self::MAX_CHARS
            || !value.bytes().all(|byte| byte.is_ascii_graphic());
        if invalid {
            return Err(InvalidPrincipalText);
        }
        Ok(Self(value))
    }

    /// The text as given.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests;
