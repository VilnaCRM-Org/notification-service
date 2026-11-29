//! The scope of an event and of a subscription: a user id and a project id, each optional.

use uuid::Uuid;
use uuid::fmt::Hyphenated;

/// The user and the project an event is for, or the user and the project a subscription asks for.
///
/// An event without a member is global in that dimension. The same type describes both sides, so
/// that one rule, [`Scope::admits`], decides every delivery.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Scope {
    user_id: Option<Uuid>,
    project_id: Option<Uuid>,
}

impl Scope {
    /// The scope without a member: that of a global event, and of a subscription without a scope.
    pub const GLOBAL: Self = Self {
        user_id: None,
        project_id: None,
    };

    /// A scope of the given members.
    #[must_use]
    pub const fn new(user_id: Option<Uuid>, project_id: Option<Uuid>) -> Self {
        Self {
            user_id,
            project_id,
        }
    }

    /// The user id, when there is one.
    #[must_use]
    pub const fn user_id(&self) -> Option<Uuid> {
        self.user_id
    }

    /// The project id, when there is one.
    #[must_use]
    pub const fn project_id(&self) -> Option<Uuid> {
        self.project_id
    }

    /// True when neither member is set.
    #[must_use]
    pub const fn is_global(&self) -> bool {
        self.user_id.is_none() && self.project_id.is_none()
    }

    /// Whether a subscription of this scope receives an event of the scope `event`: every member
    /// the event carries must equal the member of the subscription. An event without a member
    /// passes in that dimension, so a global event reaches every subscription, and an event with
    /// a member never reaches a subscription that lacks it or holds another one.
    #[must_use]
    pub fn admits(&self, event: &Self) -> bool {
        carried(event.user_id, self.user_id) && carried(event.project_id, self.project_id)
    }

    /// Reads a scope member: a UUID in the 36-character hyphenated form, in lower case. Upper
    /// case, other forms (simple, braced, URN) and every other text are refused, so one id has one
    /// spelling and two spellings never name two scopes.
    #[must_use]
    pub fn parse_id(text: &str) -> Option<Uuid> {
        if text.len() != Hyphenated::LENGTH || text.bytes().any(|byte| byte.is_ascii_uppercase()) {
            return None;
        }
        Uuid::try_parse(text).ok()
    }
}

/// True when the event holds no member, or the subscription holds the same one.
fn carried(event: Option<Uuid>, subscription: Option<Uuid>) -> bool {
    event.is_none_or(|wanted| subscription == Some(wanted))
}

#[cfg(test)]
mod tests;
