//! Writes the fake executables of the fixtures without ever holding them open for writing in the test process.
//!
//! `fs::write` opens the file with `O_WRONLY|O_CLOEXEC` in the test process. A thread that forks a child in that window
//! hands the descriptor to the child until it runs `exec`, and executing the fake meanwhile fails with `ETXTBSY` ("Text
//! file busy"). Here a short-lived `sh` writes the file and sets its mode, so the test process holds only a pipe.

use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};

/// Creates (or replaces) the executable `path` with `contents` and mode `0755`.
pub(crate) fn write_executable(path: &Path, contents: impl AsRef<[u8]>) {
    let mut child = Command::new("sh")
        .args(["-c", r#"cat > "$1" && chmod 755 "$1""#, "sh"])
        .arg(path)
        .stdin(Stdio::piped())
        .spawn()
        .expect("sh starts");
    child
        .stdin
        .take()
        .expect("a piped stdin")
        .write_all(contents.as_ref())
        .expect("the contents reach sh");
    let status = child.wait().expect("sh finishes");
    assert!(
        status.success(),
        "writing {} failed: {status}",
        path.display()
    );
}

#[cfg(test)]
mod tests {
    use super::write_executable;
    use std::fs;
    use std::os::unix::fs::PermissionsExt as _;
    use std::process::Command;

    #[test]
    fn the_file_is_written_whole_and_executable() {
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("exec-fixture-{}", std::process::id()));
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir).expect("a directory");
        let path = dir.join("tool");
        let text = "#!/bin/sh\necho 'it \"works\"'\n";
        write_executable(&path, text);
        assert_eq!(fs::read_to_string(&path).expect("readable"), text);
        let mode = fs::metadata(&path).expect("metadata").permissions().mode();
        assert_eq!(mode & 0o777, 0o755);
        write_executable(&path, "#!/bin/sh\necho second\n");
        let out = Command::new(&path).output().expect("runs");
        assert_eq!(String::from_utf8_lossy(&out.stdout), "second\n");
    }

    #[test]
    fn writing_and_running_while_other_threads_fork_never_hits_a_busy_file() {
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("exec-fixture-race-{}", std::process::id()));
        drop(fs::remove_dir_all(&dir));
        fs::create_dir_all(&dir).expect("a directory");
        let workers: Vec<_> = (0..4)
            .map(|n| {
                let dir = dir.clone();
                std::thread::spawn(move || {
                    for i in 0..25 {
                        let path = dir.join(format!("tool-{n}-{i}"));
                        write_executable(&path, "#!/bin/sh\nexit 0\n");
                        assert!(Command::new(&path).status().expect("runs").success());
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().expect("a worker finishes");
        }
    }
}
