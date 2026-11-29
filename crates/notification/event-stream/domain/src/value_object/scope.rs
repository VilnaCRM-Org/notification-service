//! The scope of an event or of a subscription: an optional user id and an optional project id.

use crate::value_object::scope_id::ScopeId;

/// The user id and the project id that an event belongs to, or that a subscription asks for. A
/// member that is `None` is absent.
///
/// An event is delivered to a subscription of its type when [`Scope::reaches`] holds: for each
/// member, the event has none or the subscription carries the same value.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Scope {
    /// The user the event is for, or the user a subscription asks for.
    pub user: Option<ScopeId>,
    /// The project the event is for, or the project a subscription asks for.
    pub project: Option<ScopeId>,
}

impl Scope {
    /// A scope of the given members.
    #[must_use]
    pub const fn new(user: Option<ScopeId>, project: Option<ScopeId>) -> Self {
        Self { user, project }
    }

    /// True when neither member is present.
    #[must_use]
    pub const fn is_unscoped(&self) -> bool {
        self.user.is_none() && self.project.is_none()
    }

    /// True when an event of this scope is delivered to a subscription of `subscription`: for the
    /// user id and for the project id, the event has none or the subscription has the same one. An
    /// event without a scope reaches every subscription; an event with a member never reaches a
    /// subscription that lacks it.
    #[must_use]
    pub fn reaches(&self, subscription: &Self) -> bool {
        member_reaches(self.user.as_ref(), subscription.user.as_ref())
            && member_reaches(self.project.as_ref(), subscription.project.as_ref())
    }

    /// The bytes the ids of this scope hold, for the memory cost of an event.
    #[must_use]
    pub fn bytes(&self) -> usize {
        [self.user.as_ref(), self.project.as_ref()]
            .into_iter()
            .flatten()
            .map(|id| id.as_str().len())
            .fold(0, usize::saturating_add)
    }
}

/// True when the event has no id, or the subscription has the same one.
fn member_reaches(event: Option<&ScopeId>, subscription: Option<&ScopeId>) -> bool {
    event.is_none_or(|wanted| subscription == Some(wanted))
}

#[cfg(test)]
mod tests;
