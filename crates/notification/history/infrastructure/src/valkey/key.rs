//! The keys of one owner (decision D18).
//!
//! All three keys carry the owner as their hash tag, so they hash to one slot of the cluster and
//! one script or command may name them together. The grammar of an owner (ADR 0025) holds no brace,
//! so the owner is always the whole tag.

use history_domain::OwnerId;

/// The three keys of an owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerKeys {
    /// `nh:{<owner>}:z`: the sorted set of ids, scored by the rule of D9.
    pub ranking: String,
    /// `nh:{<owner>}:b`: the hash from an id to its body; the empty body is a tombstone.
    pub bodies: String,
    /// `nh:{<owner>}:u`: the set of the unread ids.
    pub unread: String,
}

impl OwnerKeys {
    /// The keys of `owner`.
    #[must_use]
    pub fn of(owner: &OwnerId) -> Self {
        let tag = owner.as_str();
        Self {
            ranking: format!("nh:{{{tag}}}:z"),
            bodies: format!("nh:{{{tag}}}:b"),
            unread: format!("nh:{{{tag}}}:u"),
        }
    }
}

#[cfg(test)]
mod tests;
