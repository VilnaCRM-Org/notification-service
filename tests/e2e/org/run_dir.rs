//! The run directory of one stack: its path below target/e2e-org, its pruning and the file that names the current one
//! (story 3.1).
//!
//! `scripts/e2e-org.sh up` makes the directory before the runner exists, with the same names and the same keep rule
//! (its tests pin them); the runner reads it back here, and this module also makes and prunes one for a runner that
//! is started without the script.

use std::fmt;
use std::io;
use std::path::{Path, PathBuf};

/// How many run directories stay after a new one is made.
pub(crate) const KEEP: usize = 3;
/// The directories that containers write into, made with the run directory.
pub(crate) const SUBDIRECTORIES: [&str; 3] = ["kafka-tls", "kafka-ca", "endpoints"];

/// The name of a run directory: `<UTC timestamp>-<pid>`, which sorts by time.
pub(crate) fn run_name(stamp: &str, pid: u32) -> String {
    format!("{stamp}-{pid}")
}

/// Makes `<base>/run/<name>` with its subdirectories and records it in `<base>/current`.
///
/// # Errors
///
/// The directory exists already (a new run never reuses a directory, so a kept certificate is never reused), or a
/// file operation fails.
pub(crate) fn create(base: &Path, stamp: &str, pid: u32) -> io::Result<PathBuf> {
    let dir = base.join("run").join(run_name(stamp, pid));
    if dir.exists() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            format!("{} exists", dir.display()),
        ));
    }
    for sub in SUBDIRECTORIES {
        std::fs::create_dir_all(dir.join(sub))?;
    }
    std::fs::write(base.join("current"), format!("{}\n", dir.display()))?;
    Ok(dir)
}

/// The run directory that `<base>/current` names.
///
/// # Errors
///
/// The file is missing or names a directory that does not exist.
pub(crate) fn current(base: &Path) -> io::Result<PathBuf> {
    let text = std::fs::read_to_string(base.join("current"))?;
    let dir = PathBuf::from(text.trim());
    if dir.is_dir() {
        Ok(dir)
    } else {
        Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{} is not a directory", dir.display()),
        ))
    }
}

/// The names to remove so that the newest `keep` stay.
pub(crate) fn select_old(mut names: Vec<String>, keep: usize) -> Vec<String> {
    names.sort_unstable();
    let surplus = names.len().saturating_sub(keep);
    names.truncate(surplus);
    names
}

/// A directory that could not be removed: a warning, never a failure (a container may own one of its files).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Warning {
    /// The directory.
    pub(crate) path: PathBuf,
    /// Why it stays.
    pub(crate) reason: String,
}

impl fmt::Display for Warning {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "could not remove {}: {}",
            self.path.display(),
            self.reason
        )
    }
}

/// Removes the old run directories below `<base>/run` with `remove`, keeping the newest `keep`.
///
/// # Errors
///
/// `<base>/run` cannot be read.
pub(crate) fn prune(
    base: &Path,
    keep: usize,
    mut remove: impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<Vec<Warning>> {
    let run = base.join("run");
    let mut names = Vec::new();
    for entry in std::fs::read_dir(&run)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    let mut warnings = Vec::new();
    for name in select_old(names, keep) {
        let path = run.join(name);
        if let Err(error) = remove(&path) {
            warnings.push(Warning {
                path,
                reason: error.to_string(),
            });
        }
    }
    Ok(warnings)
}
