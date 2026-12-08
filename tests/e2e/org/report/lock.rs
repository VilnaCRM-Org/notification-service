//! The lock as the report reads it (story 3.3b): the pins that a run used and the sources whose lag the guard asks
//! about. `pins.rs` checks the lock; this module only reads the values, and applies the override of the weekly leg
//! (D27: `ORG_E2E_GATEWAY_COMMIT` names the commit that was built, which may be newer than the lock's).

use std::collections::BTreeMap;

use serde::Deserialize;

use super::guard::{Source, repository_of};

#[derive(Debug, Deserialize)]
struct RawImage {
    r#ref: String,
}

#[derive(Debug, Deserialize)]
struct RawSource {
    repository: String,
    #[serde(default)]
    commit: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
struct RawLock {
    #[serde(default)]
    image: BTreeMap<String, RawImage>,
    #[serde(default)]
    source: BTreeMap<String, RawSource>,
}

/// The sources that only the profile `real-producers` uses (story 5.3): a default run does not start them, so the
/// report neither pins nor asks the lag of them.
const PROFILE_SOURCES: [&str; 2] = ["user_service", "user_service_workers"];

/// What the report takes from the lock.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Pins {
    /// Entry name to `image@digest` or `repository@commit` (`self` for the checkout under test).
    pub(crate) entries: BTreeMap<String, String>,
    /// The sources with a commit, for the lag lines.
    pub(crate) sources: Vec<Source>,
    /// Whether an override replaced a commit of the lock: the `heads` leg.
    pub(crate) heads: bool,
}

/// Reads the lock `text`; `overrides` maps a source name to the commit that was built in its place.
pub(crate) fn read(text: &str, overrides: &BTreeMap<String, String>) -> Result<Pins, String> {
    let raw: RawLock = toml::from_str(text).map_err(|error| format!("images.lock: {error}"))?;
    let mut pins = Pins::default();
    for (name, image) in raw.image {
        pins.entries.insert(name, image.r#ref);
    }
    for (name, source) in raw.source {
        if PROFILE_SOURCES.contains(&name.as_str()) {
            continue;
        }
        let Some(commit) = overrides
            .get(&name)
            .cloned()
            .or_else(|| source.commit.clone())
        else {
            pins.entries.insert(name, source.repository);
            continue;
        };
        pins.heads |= source
            .commit
            .as_ref()
            .is_some_and(|locked| *locked != commit);
        pins.entries
            .insert(name.clone(), format!("{}@{commit}", source.repository));
        if let Some(repository) = repository_of(&source.repository) {
            pins.sources.push(Source {
                name,
                repository,
                commit,
            });
        }
    }
    Ok(pins)
}
