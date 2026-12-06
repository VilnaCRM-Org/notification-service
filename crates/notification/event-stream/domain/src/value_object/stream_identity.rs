//! Who a stream belongs to, as the gateway stated when it admitted the stream.

use crate::value_object::policy_version::PolicyVersion;
use crate::value_object::principal_text::PrincipalText;

/// The principal of a stream: its subject, its session and the gateway's policy version.
///
/// Every member may be absent (development, tests, an older gateway, an invalid header value).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StreamIdentity {
    /// The user subject; kept only for the subject kind `user`.
    pub subject: Option<PrincipalText>,
    /// The session id (`sid` of the token).
    pub session: Option<PrincipalText>,
    /// The policy version of the gateway's snapshot.
    pub policy_version: Option<PolicyVersion>,
}

impl StreamIdentity {
    /// An identity of the given members.
    #[must_use]
    pub const fn new(
        subject: Option<PrincipalText>,
        session: Option<PrincipalText>,
        policy_version: Option<PolicyVersion>,
    ) -> Self {
        Self {
            subject,
            session,
            policy_version,
        }
    }

    /// An identity with no member: the stream carries none of the principal headers.
    #[must_use]
    pub const fn unknown() -> Self {
        Self::new(None, None, None)
    }
}

#[cfg(test)]
mod tests;
