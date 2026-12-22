use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};

use crate::error::{Error, Result};

/// Waits for EOF on stdin, kills mongod (`$1`), waits briefly for it to go
/// away and removes the remaining arguments (data directory, keyfile).
/// Paths are passed as arguments, never interpolated. Only shell built-ins
/// wait for EOF, so no helper process can be orphaned when the watcher is
/// killed.
const MONITOR_SCRIPT: &str = r#"
while read -r _; do :; done
kill -9 "$1" 2>/dev/null
i=0
while kill -0 "$1" 2>/dev/null && [ "$i" -lt 50 ]; do sleep 0.1; i=$((i + 1)); done
shift
[ "$#" -gt 0 ] && rm -rf -- "$@"
"#;

/// Runs a subprocess that kills `child` and removes `cleanup` paths once the
/// returned pipe is closed. Only this process holds the pipe's write end
/// (it is close-on-exec), and the OS closes it when this process exits, even
/// if it is killed or never reaped by its parent. This prevents orphaned
/// mongod processes and leftover data directories, and cleans up servers
/// that are never dropped (see [`crate::shared`]).
///
/// Dropping the pipe triggers the cleanup, so kill the watcher first when
/// cleaning up normally.
pub fn run_monitor(child: u32, cleanup: &[&Path]) -> Result<(Child, ChildStdin)> {
    let mut watcher = Command::new("/bin/sh")
        .arg("-c")
        .arg(MONITOR_SCRIPT)
        .arg("memongo-watcher")
        .arg(child.to_string())
        .args(cleanup)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        // Own process group: a Ctrl-C or a test runner timeout that signals
        // the test process group must not kill the watcher before cleanup.
        .process_group(0)
        .spawn()
        .map_err(|e| Error::Startup(format!("error starting watcher process: {e}")))?;
    let pipe = watcher.stdin.take().expect("piped");
    Ok((watcher, pipe))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn wait_until(mut cond: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !cond() {
            if Instant::now() > deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        true
    }

    #[test]
    fn kills_child_and_removes_paths_when_the_pipe_closes() {
        let dir = tempfile::tempdir().unwrap();
        // Paths with spaces and quotes must be passed through verbatim.
        let data = dir.path().join("data dir 'x'");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(data.join("f"), "x").unwrap();
        let keyfile = dir.path().join("key file");
        std::fs::write(&keyfile, "k").unwrap();
        let untouched = dir.path().join("untouched");
        std::fs::write(&untouched, "u").unwrap();

        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let (mut watcher, pipe) = run_monitor(child.id(), &[&data, &keyfile]).unwrap();

        // What happens when this process exits.
        drop(pipe);
        // Reap `child` once killed so `kill -0` stops seeing a zombie.
        assert!(wait_until(|| child.try_wait().unwrap().is_some()));
        assert!(wait_until(|| watcher.try_wait().unwrap().is_some()));
        assert!(!data.exists() && !keyfile.exists());
        assert!(untouched.exists());
    }

    #[test]
    fn does_nothing_while_the_pipe_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let (mut watcher, _pipe) = run_monitor(child.id(), &[dir.path()]).unwrap();
        std::thread::sleep(Duration::from_millis(500));
        assert!(child.try_wait().unwrap().is_none() && dir.path().exists());
        let _ = watcher.kill();
        let _ = watcher.wait();
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn waits_without_helper_processes() {
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let (mut watcher, _pipe) = run_monitor(child.id(), &[]).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        // Killing the watcher must not orphan anything (e.g. a `cat`).
        let out = Command::new("pgrep")
            .args(["-P", &watcher.id().to_string()])
            .output()
            .unwrap();
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "");
        let _ = watcher.kill();
        let _ = watcher.wait();
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn runs_in_its_own_process_group() {
        let pgid = |pid: u32| {
            let out = Command::new("ps")
                .args(["-o", "pgid=", "-p", &pid.to_string()])
                .output()
                .unwrap();
            String::from_utf8(out.stdout).unwrap().trim().to_string()
        };
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let (mut watcher, _pipe) = run_monitor(child.id(), &[]).unwrap();
        assert_eq!(pgid(watcher.id()), watcher.id().to_string());
        assert_ne!(pgid(watcher.id()), pgid(std::process::id()));
        let _ = watcher.kill();
        let _ = watcher.wait();
        let _ = child.kill();
        let _ = child.wait();
    }
}
