//! The keys of one owner (decision D18).
//!
//! All seven keys carry the owner as their hash tag, so they hash to one slot of the cluster and
//! one script or command may name them together. The grammar of an owner (ADR 0025) holds no brace,
//! so the owner is always the whole tag.

use history_domain::OwnerId;

/// The key of the progress mark of a consumer group: `nh:{progress:<group>}`.
///
/// The grammar of a group (`A-Za-z0-9._-`) holds no brace, so the group is the whole tag and the
/// mark of one group never shares a key with another group's or with a key of an owner, whose
/// keys all end in `:z`, `:b`, `:u`, `:w`, `:s`, `:k` and `:n` after the closing brace.
#[must_use]
pub fn progress(group: &str) -> String {
    format!("nh:{{progress:{group}}}")
}

/// The seven keys of an owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerKeys {
    /// `nh:{<owner>}:z`: the sorted set of ids, scored by the rule of D9.
    pub ranking: String,
    /// `nh:{<owner>}:b`: the hash from an id to its body; the empty body is a tombstone.
    pub bodies: String,
    /// `nh:{<owner>}:u`: the set of the unread ids.
    pub unread: String,
    /// `nh:{<owner>}:w`: the hash of the trim watermark: the highest score that the cap or the prune
    /// removed, and the ids removed in its millisecond (decision D8).
    pub watermark: String,
    /// `nh:{<owner>}:s`: the sorted set from an id to its arrival key; a notification without a key
    /// has the score 0.
    pub arrival: String,
    /// `nh:{<owner>}:k`: the hash from an id to its `projectId`, only for ids that have one.
    pub projects: String,
    /// `nh:{<owner>}:n`: the hash with the epoch `e`, the highest key `h`, the floor `f` and the
    /// revision `r`.
    pub meta: String,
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
            watermark: format!("nh:{{{tag}}}:w"),
            arrival: format!("nh:{{{tag}}}:s"),
            projects: format!("nh:{{{tag}}}:k"),
            meta: format!("nh:{{{tag}}}:n"),
        }
    }
}

#[cfg(test)]
mod tests;
