//! A closure: the end of the streams of a session, of a user or of the whole node.

use std::time::SystemTime;

use crate::value_object::close_window::CloseWindow;
use crate::value_object::policy_version::PolicyVersion;
use crate::value_object::principal_text::PrincipalText;
use crate::value_object::scope::Scope;
use crate::value_object::stream_identity::StreamIdentity;

/// Whose streams a closure ends.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ClosureTarget {
    /// The streams of one session id.
    Session(PrincipalText),
    /// The streams of one user: subject or `userId` scope equal to the id.
    User(PrincipalText),
    /// Every stream of the node.
    All,
}

/// A closure to apply to the open streams.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Closure {
    /// Whose streams it ends.
    pub target: ClosureTarget,
    /// The effective time `E'`; the gap closure uses the time of the read.
    pub effective: SystemTime,
    /// The policy version of the event; the gap closure has none.
    pub policy_version: Option<PolicyVersion>,
}

impl Closure {
    /// A closure of the given members.
    #[must_use]
    pub const fn new(
        target: ClosureTarget,
        effective: SystemTime,
        policy_version: Option<PolicyVersion>,
    ) -> Self {
        Self {
            target,
            effective,
            policy_version,
        }
    }

    /// True when the closure ends a stream of `identity` that opened at `opened_at` with the
    /// `userId` of `scope`: the stream is in the target and the rule of D5 holds.
    ///
    /// The version rule applies when both the stream and the closure carry a policy version: the
    /// stream ends when its version is lower. Otherwise the time rule applies: the stream ends
    /// when it opened at or before `effective + window.grace`.
    #[must_use]
    pub fn applies_to(
        &self,
        identity: &StreamIdentity,
        scope: &Scope,
        opened_at: SystemTime,
        window: CloseWindow,
    ) -> bool {
        self.targets(identity, scope) && self.admitted_before(identity, opened_at, window)
    }

    fn targets(&self, identity: &StreamIdentity, scope: &Scope) -> bool {
        match &self.target {
            ClosureTarget::All => true,
            ClosureTarget::Session(session) => identity.session.as_ref() == Some(session),
            ClosureTarget::User(user) => {
                identity.subject.as_ref() == Some(user)
                    || scope
                        .user
                        .as_ref()
                        .is_some_and(|id| id.as_str() == user.as_str())
            }
        }
    }

    fn admitted_before(
        &self,
        identity: &StreamIdentity,
        opened_at: SystemTime,
        window: CloseWindow,
    ) -> bool {
        match (identity.policy_version, self.policy_version) {
            (Some(stream), Some(closure)) => stream < closure,
            _ => !matches!(
                opened_at.duration_since(self.effective),
                Ok(after) if after > window.grace
            ),
        }
    }
}

#[cfg(test)]
mod tests;
