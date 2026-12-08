//! The pin checker of the org suite (ADR 0033, D4): the lock file `images.lock` and the `image:` lines of the
//! compose files must name exact versions and nothing else.
//!
//! The lock has `[image.<name>]` entries with `ref = "<name>:<tag>@sha256:<64 hex>"` for a published first-party
//! image and `[source.<name>]` entries with `repository` and a 40-hex `commit` for a component that the suite builds.
//! The entry `[source.service]` with `repository = "self"` and no commit is the checkout under test. Every entry
//! defines the variable `ORG_E2E_<NAME>_IMAGE`, and a compose file names a first-party image only through it.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::path::Path;

use serde::Deserialize;

/// The repository value of the entry that is built from the checkout under test.
const SELF_REPOSITORY: &str = "self";
/// The one entry that may use [`SELF_REPOSITORY`].
const SELF_ENTRY: &str = "service";
/// The length of a Git commit in hexadecimal digits.
const COMMIT_LENGTH: usize = 40;
/// The length of a SHA-256 digest in hexadecimal digits.
const DIGEST_LENGTH: usize = 64;
/// The prefix of an image variable.
const VARIABLE_PREFIX: &str = "ORG_E2E_";
/// The suffix of an image variable.
const VARIABLE_SUFFIX: &str = "_IMAGE";

/// A violation of a pin rule, with the place that it was found in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PinError {
    /// A file could not be read.
    Unreadable { path: String, reason: String },
    /// The lock is not valid TOML of the expected shape.
    Malformed { reason: String },
    /// An entry name is not lower-case letters, digits and underscores.
    InvalidName { entry: String },
    /// Two entries have the same name.
    Duplicate { entry: String },
    /// A reference has no tag or the tag `latest`.
    FloatingTag { place: String, reference: String },
    /// A reference has a tag and no digest.
    MissingDigest { place: String, reference: String },
    /// A digest is not `sha256:` and 64 lower-case hexadecimal digits.
    BadDigest { place: String, reference: String },
    /// A source has no commit of 40 lower-case hexadecimal digits.
    BadCommit { entry: String },
    /// A source has no repository, or `self` where it is not allowed.
    BadRepository { entry: String },
    /// A compose file names a variable that the lock does not define.
    UnknownVariable { file: String, variable: String },
    /// A lock entry that no compose file uses.
    UnusedEntry { entry: String },
    /// A service builds an image itself. First-party images come from `scripts/e2e-org-build.sh` (D3).
    BuildInCompose { file: String, service: String },
}

impl fmt::Display for PinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unreadable { path, reason } => write!(f, "{path}: cannot be read: {reason}"),
            Self::Malformed { reason } => write!(f, "images.lock: malformed: {reason}"),
            Self::InvalidName { entry } => {
                write!(
                    f,
                    "images.lock: the entry name `{entry}` is not lower-case letters, digits and underscores"
                )
            }
            Self::Duplicate { entry } => {
                write!(f, "images.lock: the entry `{entry}` is defined twice")
            }
            Self::FloatingTag { place, reference } => {
                write!(f, "{place}: `{reference}` has no tag or the tag latest")
            }
            Self::MissingDigest { place, reference } => {
                write!(f, "{place}: `{reference}` has a tag and no sha256 digest")
            }
            Self::BadDigest { place, reference } => {
                write!(
                    f,
                    "{place}: `{reference}` has a digest that is not sha256: and 64 lower-case hex digits"
                )
            }
            Self::BadCommit { entry } => {
                write!(
                    f,
                    "images.lock: the source `{entry}` needs a commit of 40 lower-case hex digits"
                )
            }
            Self::BadRepository { entry } => write!(
                f,
                "images.lock: the source `{entry}` needs a repository (`{SELF_REPOSITORY}` only for `{SELF_ENTRY}`, with no commit)"
            ),
            Self::UnknownVariable { file, variable } => {
                write!(
                    f,
                    "{file}: the image `{variable}` is no variable of the lock"
                )
            }
            Self::UnusedEntry { entry } => write!(
                f,
                "images.lock: the entry `{entry}` is used by no compose file"
            ),
            Self::BuildInCompose { file, service } => write!(
                f,
                "{file}: the service `{service}` has a build: key, and first-party images come from scripts/e2e-org-build.sh"
            ),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawLock {
    #[serde(default)]
    meta: Option<RawMeta>,
    #[serde(default)]
    image: BTreeMap<String, RawImage>,
    #[serde(default)]
    source: BTreeMap<String, RawSource>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawMeta {
    #[serde(default)]
    bumped: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawImage {
    r#ref: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSource {
    repository: String,
    #[serde(default)]
    commit: Option<String>,
}

/// What the lock defines: the image variable of each entry, and the literal reference of each published image.
struct Lock {
    variables: BTreeMap<String, String>,
    references: BTreeMap<String, String>,
}

/// Checks the lock text and the compose files `(file name, text)` and returns every violation, none when all is well.
pub(crate) fn check(lock_text: &str, compose_files: &[(String, String)]) -> Vec<PinError> {
    let raw = match parse_lock(lock_text) {
        Ok(raw) => raw,
        Err(error) => return vec![error],
    };
    let mut errors = Vec::new();
    let lock = validate_lock(&raw, &mut errors);
    let mut used = BTreeSet::new();
    for (file, text) in compose_files {
        check_compose(file, text, &lock, &mut used, &mut errors);
    }
    for entry in lock
        .variables
        .values()
        .filter(|entry| !used.contains(*entry))
    {
        errors.push(PinError::UnusedEntry {
            entry: entry.clone(),
        });
    }
    errors
}

/// Reads `images.lock` and every `compose/compose.*.yml` below the directory of the org suite and checks them.
///
/// # Errors
///
/// Returns every violation, or the unreadable file.
pub(crate) fn check_directory(org_dir: &Path) -> Result<(), Vec<PinError>> {
    let lock_path = org_dir.join("images.lock");
    let lock = read(&lock_path).map_err(|error| vec![error])?;
    let compose = read_compose_files(&org_dir.join("compose")).map_err(|error| vec![error])?;
    let errors = check(&lock, &compose);
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

fn read(path: &Path) -> Result<String, PinError> {
    fs::read_to_string(path).map_err(|error| PinError::Unreadable {
        path: path.display().to_string(),
        reason: error.to_string(),
    })
}

fn read_compose_files(dir: &Path) -> Result<Vec<(String, String)>, PinError> {
    let unreadable = |error: std::io::Error| PinError::Unreadable {
        path: dir.display().to_string(),
        reason: error.to_string(),
    };
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).map_err(unreadable)? {
        let entry = entry.map_err(unreadable)?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("compose.")
            && Path::new(&name).extension().is_some_and(|ext| ext == "yml")
        {
            files.push((name, read(&entry.path())?));
        }
    }
    files.sort();
    Ok(files)
}

fn parse_lock(text: &str) -> Result<RawLock, PinError> {
    toml::from_str::<RawLock>(text).map_err(|error| {
        let reason = error.message().to_owned();
        if reason.contains("duplicate") {
            PinError::Duplicate {
                entry: error
                    .span()
                    .and_then(|span| text.get(span))
                    .map_or(reason, |key| key.trim().trim_matches('"').to_owned()),
            }
        } else {
            PinError::Malformed { reason }
        }
    })
}

fn validate_lock(raw: &RawLock, errors: &mut Vec<PinError>) -> Lock {
    let mut lock = Lock {
        variables: BTreeMap::new(),
        references: BTreeMap::new(),
    };
    if let Some(bumped) = raw.meta.as_ref().and_then(|meta| meta.bumped.as_deref())
        && !is_date(bumped)
    {
        errors.push(PinError::Malformed {
            reason: format!("bumped `{bumped}` is not a date YYYY-MM-DD"),
        });
    }
    for (name, image) in &raw.image {
        if define(&mut lock, name, errors) {
            let place = format!("images.lock [image.{name}]");
            errors.extend(reference_errors(&place, &image.r#ref));
            lock.references.insert(image.r#ref.clone(), name.clone());
        }
    }
    for (name, source) in &raw.source {
        if raw.image.contains_key(name) {
            errors.push(PinError::Duplicate {
                entry: name.clone(),
            });
        } else if define(&mut lock, name, errors) {
            errors.extend(source_errors(name, source));
        }
    }
    lock
}

fn define(lock: &mut Lock, name: &str, errors: &mut Vec<PinError>) -> bool {
    let valid = !name.is_empty()
        && name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if !valid {
        errors.push(PinError::InvalidName {
            entry: name.to_owned(),
        });
        return false;
    }
    let variable = format!(
        "{VARIABLE_PREFIX}{}{VARIABLE_SUFFIX}",
        name.to_ascii_uppercase()
    );
    lock.variables.insert(variable, name.to_owned());
    true
}

fn source_errors(name: &str, source: &RawSource) -> Vec<PinError> {
    let entry = name.to_owned();
    if source.repository == SELF_REPOSITORY {
        return if name == SELF_ENTRY && source.commit.is_none() {
            Vec::new()
        } else {
            vec![PinError::BadRepository { entry }]
        };
    }
    if source.repository.trim().is_empty() {
        return vec![PinError::BadRepository { entry }];
    }
    match &source.commit {
        Some(commit) if is_hex(commit, COMMIT_LENGTH) => Vec::new(),
        _ => vec![PinError::BadCommit { entry }],
    }
}

fn is_date(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 10
        && bytes.iter().enumerate().all(|(i, b)| {
            if matches!(i, 4 | 7) {
                *b == b'-'
            } else {
                b.is_ascii_digit()
            }
        })
}

fn is_hex(text: &str, length: usize) -> bool {
    text.len() == length
        && text
            .chars()
            .all(|c| c.is_ascii_digit() || ('a'..='f').contains(&c))
}

/// The violation of one image reference, if any, `<name>:<tag>@sha256:<64 hex>`.
fn reference_errors(place: &str, reference: &str) -> Option<PinError> {
    let place = place.to_owned();
    let reference_text = reference.to_owned();
    let (name_and_tag, digest) = match reference.split_once('@') {
        Some((head, digest)) => (head, Some(digest)),
        None => (reference, None),
    };
    let last_segment = name_and_tag.rsplit('/').next().unwrap_or(name_and_tag);
    match last_segment.split_once(':') {
        None | Some((_, "" | "latest")) => {
            return Some(PinError::FloatingTag {
                place,
                reference: reference_text,
            });
        }
        Some(_) => {}
    }
    let Some(digest) = digest else {
        return Some(PinError::MissingDigest {
            place,
            reference: reference_text,
        });
    };
    let valid = digest
        .strip_prefix("sha256:")
        .is_some_and(|hex| is_hex(hex, DIGEST_LENGTH));
    (!valid).then_some(PinError::BadDigest {
        place,
        reference: reference_text,
    })
}

fn check_compose(
    file: &str,
    text: &str,
    lock: &Lock,
    used: &mut BTreeSet<String>,
    errors: &mut Vec<PinError>,
) {
    let document = match parse_compose(text) {
        Ok(document) => document,
        Err(reason) => {
            errors.push(PinError::Unreadable {
                path: file.to_owned(),
                reason,
            });
            return;
        }
    };
    for service in services_with_build(&document) {
        errors.push(PinError::BuildInCompose {
            file: file.to_owned(),
            service,
        });
    }
    for image in service_images(&document) {
        check_image(file, &image, lock, used, errors);
    }
}

/// The names of the services that have a `build:` key.
fn services_with_build(document: &yaml_serde::Value) -> Vec<String> {
    let Some(services) = document
        .get("services")
        .and_then(yaml_serde::Value::as_mapping)
    else {
        return Vec::new();
    };
    services
        .iter()
        .filter(|(_, service)| service.get("build").is_some())
        .filter_map(|(name, _)| name.as_str().map(str::to_owned))
        .collect()
}

/// Parses a compose document and resolves its `<<:` merge keys, which `yaml_serde` leaves as plain keys. Two
/// passes until no merge key is left, because an anchor may merge another anchor (`x-valkey-node` merges
/// `x-hardening`) to any depth; a chain longer than [`MERGE_PASSES`] is an error and never a silent skip. Without
/// them, an image that a service takes from an anchor would not be seen by the pin rules.
pub(crate) fn parse_compose(text: &str) -> Result<yaml_serde::Value, String> {
    let mut document: yaml_serde::Value = yaml_serde::from_str(text).map_err(|e| e.to_string())?;
    for _ in 0..MERGE_PASSES {
        if !has_merge_key(&document) {
            return Ok(document);
        }
        document
            .apply_merge()
            .map_err(|error| format!("a merge key does not resolve: {error}"))?;
    }
    if has_merge_key(&document) {
        return Err(format!(
            "a merge key is left after {MERGE_PASSES} passes: the anchors are chained too deep"
        ));
    }
    Ok(document)
}

/// The most passes of `apply_merge` that [`parse_compose`] makes.
const MERGE_PASSES: usize = 16;

/// True when a mapping of `value`, at any depth, still has a `<<` key.
fn has_merge_key(value: &yaml_serde::Value) -> bool {
    match value {
        yaml_serde::Value::Mapping(mapping) => mapping
            .iter()
            .any(|(key, inner)| key.as_str() == Some("<<") || has_merge_key(inner)),
        yaml_serde::Value::Sequence(items) => items.iter().any(has_merge_key),
        yaml_serde::Value::Null
        | yaml_serde::Value::Bool(_)
        | yaml_serde::Value::Number(_)
        | yaml_serde::Value::String(_)
        | yaml_serde::Value::Tagged(_) => false,
    }
}

/// The literal `image:` reference of every service of the compose files `(file name, text)`, by service name: the
/// third-party images, which the lock does not list (D4). An image that is a variable is first-party and left out.
pub(crate) fn literal_images(compose_files: &[(String, String)]) -> BTreeMap<String, String> {
    let mut images = BTreeMap::new();
    for (_file, text) in compose_files {
        let Ok(document) = parse_compose(text) else {
            continue;
        };
        let Some(services) = document
            .get("services")
            .and_then(yaml_serde::Value::as_mapping)
        else {
            continue;
        };
        for (name, service) in services {
            let image = service.get("image").and_then(yaml_serde::Value::as_str);
            if let (Some(name), Some(image)) = (name.as_str(), image)
                && !image.contains('$')
            {
                images.insert(name.to_owned(), image.to_owned());
            }
        }
    }
    images
}

/// [`literal_images`] of the compose files below the directory of the org suite that the run starts: the profile
/// file `compose.real-producers.yml` only when `with_profile` is set; an unreadable directory gives none.
pub(crate) fn third_party_images(org_dir: &Path, with_profile: bool) -> BTreeMap<String, String> {
    read_compose_files(&org_dir.join("compose")).map_or_else(
        |_error| BTreeMap::new(),
        |files| {
            let started: Vec<(String, String)> = files
                .into_iter()
                .filter(|(name, _text)| with_profile || name != "compose.real-producers.yml")
                .collect();
            literal_images(&started)
        },
    )
}

/// The `image:` value of every service of a compose document.
pub(crate) fn service_images(document: &yaml_serde::Value) -> Vec<String> {
    let Some(services) = document
        .get("services")
        .and_then(yaml_serde::Value::as_mapping)
    else {
        return Vec::new();
    };
    services
        .values()
        .filter_map(|service| service.get("image").and_then(yaml_serde::Value::as_str))
        .map(str::to_owned)
        .collect()
}

fn check_image(
    file: &str,
    image: &str,
    lock: &Lock,
    used: &mut BTreeSet<String>,
    errors: &mut Vec<PinError>,
) {
    if image.contains('$') {
        let variable = image
            .strip_prefix("${")
            .and_then(|rest| rest.strip_suffix('}'));
        match variable.and_then(|name| lock.variables.get(name)) {
            Some(entry) => {
                used.insert(entry.clone());
            }
            None => errors.push(PinError::UnknownVariable {
                file: file.to_owned(),
                variable: image.to_owned(),
            }),
        }
        return;
    }
    if let Some(entry) = lock.references.get(image) {
        used.insert(entry.clone());
    }
    errors.extend(reference_errors(file, image));
}
