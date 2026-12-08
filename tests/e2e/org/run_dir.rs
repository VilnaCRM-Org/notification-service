//! The run directory of one stack, as the runner finds it (story 3.1).
//!
//! `scripts/e2e-org.sh up` makes the directory before the runner exists, names it, prunes the old ones and records
//! it in `<base>/current` (its tests pin that); the runner reads it back here.

use std::io;
use std::path::{Path, PathBuf};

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
