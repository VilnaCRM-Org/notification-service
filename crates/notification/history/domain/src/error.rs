//! Domain errors of the notification history.

/// A value that breaks a rule of the history. The messages are fixed texts: they never hold the
/// rejected value, because a value may be an owner id or a parameter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidValue {
    /// The request names no owner: the `userId` parameter is missing.
    #[error("A user id is required.")]
    OwnerRequired,
    /// The owner id has fewer than 1 or more than 128 characters.
    #[error("A user id must contain between 1 and 128 characters.")]
    OwnerLength,
    /// The owner id has a character outside `A-Z a-z 0-9 . _ : -`.
    #[error("A user id must match ^[A-Za-z0-9._:-]+$.")]
    OwnerPattern,
    /// The notification id is not a UUID in the 36-character hyphenated form.
    #[error("A notification id must be a UUID in the hyphenated form.")]
    NotificationId,
    /// The type code has fewer than 1 or more than 128 characters.
    #[error("A type code must contain between 1 and 128 characters.")]
    TypeLength,
    /// The type code does not match the grammar of event type names.
    #[error("A type code must match ^[a-z][a-z0-9]*([._-][a-z0-9]+)*$.")]
    TypePattern,
    /// The time is not an RFC 3339 time in UTC from 1970 to 9999.
    #[error("A time must be an RFC 3339 time in UTC.")]
    OccurredAt,
    /// A parameter name does not match `^[a-z][A-Za-z0-9]{0,63}$`.
    #[error("A parameter name must match ^[a-z][A-Za-z0-9]{{0,63}}$.")]
    ParameterName,
    /// A text parameter has more than 256 characters.
    #[error("A text parameter must contain at most 256 characters.")]
    ParameterText,
    /// A text parameter holds a control character other than a tab, a line feed or a carriage
    /// return, a NUL included, which PostgreSQL refuses in a `jsonb` text.
    #[error("A text parameter must not contain control characters.")]
    ParameterChars,
    /// A number parameter is not written as a JSON number.
    #[error("A number parameter must be a JSON number.")]
    ParameterNumber,
    /// The parameters are more than 4096 bytes as compact JSON.
    #[error("The parameters must not exceed 4096 bytes.")]
    ParametersSize,
    /// The cursor is not ASCII digits of a number from 0 to 9223372036854775807.
    #[error("A cursor must be a decimal number between 0 and 9223372036854775807.")]
    Cursor,
    /// The page size is outside 1 to 100.
    #[error("A limit must be between 1 and 100.")]
    PageSize,
}

impl InvalidValue {
    /// The name of the request field the rule belongs to.
    #[must_use]
    pub const fn field(self) -> &'static str {
        match self {
            Self::OwnerRequired | Self::OwnerLength | Self::OwnerPattern => "userId",
            Self::NotificationId => "id",
            Self::TypeLength | Self::TypePattern => "type",
            Self::OccurredAt => "occurredAt",
            Self::ParameterName
            | Self::ParameterText
            | Self::ParameterChars
            | Self::ParameterNumber
            | Self::ParametersSize => "parameters",
            Self::Cursor => "cursor",
            Self::PageSize => "limit",
        }
    }

    /// The machine-readable violation code: `required`, `length`, `pattern`, `format` or `range`.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::OwnerRequired => "required",
            Self::OwnerLength | Self::TypeLength | Self::ParameterText => "length",
            Self::OwnerPattern | Self::TypePattern | Self::ParameterName | Self::ParameterChars => {
                "pattern"
            }
            Self::NotificationId | Self::OccurredAt | Self::ParameterNumber | Self::Cursor => {
                "format"
            }
            Self::ParametersSize | Self::PageSize => "range",
        }
    }
}

/// A failure of an operation of the notification history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HistoryError {
    /// The store cannot be reached or did not answer in time.
    #[error("The notification history is unavailable.")]
    Unavailable,
    /// No notification of this owner has this id: it does not exist, belongs to another owner or was
    /// deleted, and the three cases are not told apart.
    #[error("The notification was not found.")]
    NotFound,
    /// An argument breaks a rule of the history.
    #[error("The notification history input is invalid.")]
    InvalidInput(#[source] InvalidValue),
}

impl From<InvalidValue> for HistoryError {
    fn from(invalid: InvalidValue) -> Self {
        Self::InvalidInput(invalid)
    }
}

#[cfg(test)]
mod tests;
