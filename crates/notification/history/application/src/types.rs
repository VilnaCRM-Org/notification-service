//! `HISTORY_EVENT_TYPES`: the types the history stores and, for each, the members of `data` that
//! become parameters.

use std::collections::{BTreeMap, BTreeSet};

use history_domain::{Parameters, TypeCode};

/// A value of `HISTORY_EVENT_TYPES` that is not a comma-separated list of `<type>` or
/// `<type>:<member>+<member>` entries. The text names the faulty entry; a configuration value is
/// not a notification value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("HISTORY_EVENT_TYPES entry `{entry}` is not `<type>` or `<type>:<member>+<member>`")]
pub struct InvalidHistoryTypes {
    /// The entry as written.
    pub entry: String,
}

/// The stored types and their allow-listed members.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HistoryTypes(BTreeMap<TypeCode, BTreeSet<String>>);

impl HistoryTypes {
    /// Reads the value: entries separated by commas, blanks around an entry and empty entries
    /// ignored. A type is listed once; a member name follows `Parameters::is_name`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidHistoryTypes`] for the first entry that breaks a rule.
    pub fn parse(text: &str) -> Result<Self, InvalidHistoryTypes> {
        let mut types = BTreeMap::new();
        for entry in text.split(',').map(str::trim).filter(|e| !e.is_empty()) {
            let invalid = || InvalidHistoryTypes {
                entry: entry.to_owned(),
            };
            let (code, members) = parse_entry(entry).ok_or_else(invalid)?;
            if types.insert(code, members).is_some() {
                return Err(invalid());
            }
        }
        Ok(Self(types))
    }

    /// The allow-listed members of the type; `None` when the history does not store the type.
    #[must_use]
    pub fn members_of(&self, code: &TypeCode) -> Option<&BTreeSet<String>> {
        self.0.get(code)
    }

    /// The number of stored types.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no type is stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// One entry: the type code and its members.
fn parse_entry(entry: &str) -> Option<(TypeCode, BTreeSet<String>)> {
    let (name, list) = entry
        .split_once(':')
        .map_or((entry, None), |(name, list)| (name, Some(list)));
    let code = TypeCode::new(name.to_owned()).ok()?;
    let members: Vec<&str> = list.map_or_else(Vec::new, |list| list.split('+').collect());
    if !members.iter().all(|member| Parameters::is_name(member)) {
        return None;
    }
    Some((code, members.into_iter().map(str::to_owned).collect()))
}

#[cfg(test)]
mod tests;
