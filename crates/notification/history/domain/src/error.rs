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
    /// return, a NUL included: a stored parameter stays printable text.
    #[error("A text parameter must not contain control characters.")]
    ParameterChars,
    /// A number parameter is not written as a JSON number.
    #[error("A number parameter must be a JSON number.")]
    ParameterNumber,
    /// The parameters are more than 4096 bytes as compact JSON.
    #[error("The parameters must not exceed 4096 bytes.")]
    ParametersSize,
    /// The cursor is not ASCII digits of a number from 0 to 9007199254740991.
    #[error("A cursor must be a decimal number between 0 and 9007199254740991.")]
    Cursor,
    /// The page size is outside 1 to 100.
    #[error("A limit must be between 1 and 100.")]
    PageSize,
    /// The `after` cursor does not match `^(0|n1\.[0-9a-f]{16}\.[0-9]{1,16})$` or its key is 2^53
    /// or more.
    #[error(
        "An after cursor must be 0 or n1.<16 hexadecimal digits>.<key>, the key at most 9007199254740991."
    )]
    AfterCursor,
    /// The `since` time is not an RFC 3339 time in UTC from 1970 to 9999.
    #[error("A since time must be an RFC 3339 time in UTC.")]
    Since,
    /// The `cursor` of the list is sent together with `after` or `since`, which start a catch-up.
    #[error("A cursor cannot be combined with after or since.")]
    CursorConflict(CatchUpParameter),
    /// The `types` list holds no name.
    #[error("The types must hold 1 to 100 event type names.")]
    TypesEmpty,
    /// A name of the `types` list is empty.
    #[error("The types must not hold an empty event type name.")]
    TypesBlank,
    /// A name of the `types` list has fewer than 1 or more than 128 characters.
    #[error("An event type name must contain between 1 and 128 characters.")]
    TypesLength,
    /// A name of the `types` list does not match the grammar of event type names.
    #[error("An event type name must match ^[a-z][a-z0-9]*([._-][a-z0-9]+)*$.")]
    TypesPattern,
    /// The `types` list holds more than 100 distinct names.
    #[error("The types must hold 1 to 100 event type names.")]
    TypesCount,
    /// The `projectId` has fewer than 1 or more than 128 characters.
    #[error("A project id must contain between 1 and 128 characters.")]
    ProjectLength,
    /// The `projectId` has a character outside `A-Z a-z 0-9 . _ : -`.
    #[error("A project id must match ^[A-Za-z0-9._:-]+$.")]
    ProjectPattern,
    /// The `withoutProject` flag is neither `true` nor `false`.
    #[error("A withoutProject flag must be true or false.")]
    WithoutProject,
    /// A parameter of the view is sent without `after` or `since`, or `projectId` is sent together
    /// with `withoutProject`.
    #[error("The view parameters need after or since and cannot be combined.")]
    ViewConflict(ViewParameter),
}

/// The parameter of the view that a [`InvalidValue::ViewConflict`] is reported on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewParameter {
    /// The `types` parameter.
    Types,
    /// The `projectId` parameter.
    ProjectId,
    /// The `withoutProject` parameter.
    WithoutProject,
}

/// The catch-up parameter that a [`InvalidValue::CursorConflict`] is reported on: the later one of
/// `after` and `since` that the request carries together with `cursor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUpParameter {
    /// The `after` parameter.
    After,
    /// The `since` parameter.
    Since,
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
            Self::AfterCursor | Self::CursorConflict(CatchUpParameter::After) => "after",
            Self::Since | Self::CursorConflict(CatchUpParameter::Since) => "since",
            Self::TypesEmpty
            | Self::TypesBlank
            | Self::TypesLength
            | Self::TypesPattern
            | Self::TypesCount
            | Self::ViewConflict(ViewParameter::Types) => "types",
            Self::ProjectLength
            | Self::ProjectPattern
            | Self::ViewConflict(ViewParameter::ProjectId) => "projectId",
            Self::WithoutProject | Self::ViewConflict(ViewParameter::WithoutProject) => {
                "withoutProject"
            }
        }
    }

    /// The machine-readable violation code: `required`, `length`, `pattern`, `format`, `range`,
    /// `max_items` or `conflict`.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::OwnerRequired | Self::TypesEmpty | Self::TypesBlank => "required",
            Self::OwnerLength
            | Self::TypeLength
            | Self::ParameterText
            | Self::TypesLength
            | Self::ProjectLength => "length",
            Self::OwnerPattern
            | Self::TypePattern
            | Self::ParameterName
            | Self::ParameterChars
            | Self::TypesPattern
            | Self::ProjectPattern => "pattern",
            Self::NotificationId
            | Self::OccurredAt
            | Self::ParameterNumber
            | Self::Cursor
            | Self::AfterCursor
            | Self::Since
            | Self::WithoutProject => "format",
            Self::ParametersSize | Self::PageSize => "range",
            Self::TypesCount => "max_items",
            Self::CursorConflict(_) | Self::ViewConflict(_) => "conflict",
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
    /// The `after` cursor belongs to no index of this owner: another owner's, a forged one or one
    /// of an epoch that is gone. The three give one text (decision D4).
    #[error(
        "The cursor does not belong to this user or is no longer valid; list the notifications from scratch."
    )]
    CursorUnknown,
}

impl From<InvalidValue> for HistoryError {
    fn from(invalid: InvalidValue) -> Self {
        Self::InvalidInput(invalid)
    }
}

#[cfg(test)]
mod tests;
