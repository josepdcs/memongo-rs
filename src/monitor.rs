use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};

use crate::error::{Error, Result};

/// Waits for the parent (`$1`) to exit, kills mongod (`$2`), waits briefly
/// for it to go away and removes the remaining arguments (data directory,
/// keyfile). Paths are passed as arguments, never interpolated.
const MONITOR_SCRIPT: &str = r#"
while kill -0 "$1" 2>/dev/null; do sleep 1; done
kill -9 "$2" 2>/dev/null
i=0
while kill -0 "$2" 2>/dev/null && [ "$i" -lt 50 ]; do sleep 0.1; i=$((i + 1)); done
shift 2
[ "$#" -gt 0 ] && rm -rf -- "$@"
"#;

/// Runs a subprocess that, when `parent` exits, kills `child` and removes
/// `cleanup` paths. This prevents orphaned mongod processes and leftover data
/// directories if the host process dies, and cleans up servers that are never
/// dropped (see [`crate::shared`]).
pub fn run_monitor(parent: u32, child: u32, cleanup: &[&Path]) -> Result<Child> {
    Command::new("/bin/sh")
        .arg("-c")
        .arg(MONITOR_SCRIPT)
        .arg("memongo-watcher")
        .arg(parent.to_string())
        .arg(child.to_string())
        .args(cleanup)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        // Own process group: a Ctrl-C or a test runner timeout that signals
        // the test process group must not kill the watcher before cleanup.
        .process_group(0)
        .spawn()
        .map_err(|e| Error::Startup(format!("error starting watcher process: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn alive(pid: u32) -> bool {
        Command::new("kill")
            .args(["-0", &pid.to_string()])
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    }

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
    fn kills_child_and_removes_paths_when_parent_exits() {
        let dir = tempfile::tempdir().unwrap();
        // Paths with spaces and quotes must be passed through verbatim.
        let data = dir.path().join("data dir 'x'");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(data.join("f"), "x").unwrap();
        let keyfile = dir.path().join("key file");
        std::fs::write(&keyfile, "k").unwrap();
        let untouched = dir.path().join("untouched");
        std::fs::write(&untouched, "u").unwrap();

        let mut parent = Command::new("sleep").arg("30").spawn().unwrap();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let mut watcher = run_monitor(parent.id(), child.id(), &[&data, &keyfile]).unwrap();

        parent.kill().unwrap();
        parent.wait().unwrap();
        // Reap `child` once killed so `kill -0` stops seeing a zombie.
        assert!(wait_until(|| child.try_wait().unwrap().is_some()));
        assert!(wait_until(|| watcher.try_wait().unwrap().is_some()));
        assert!(!data.exists() && !keyfile.exists());
        assert!(untouched.exists());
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
        let mut watcher = run_monitor(std::process::id(), child.id(), &[]).unwrap();
        assert_eq!(pgid(watcher.id()), watcher.id().to_string());
        assert_ne!(pgid(watcher.id()), pgid(std::process::id()));
        let _ = watcher.kill();
        let _ = watcher.wait();
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn does_nothing_while_parent_is_alive() {
        let dir = tempfile::tempdir().unwrap();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let mut watcher = run_monitor(std::process::id(), child.id(), &[dir.path()]).unwrap();
        std::thread::sleep(Duration::from_millis(1500));
        assert!(alive(child.id()) && dir.path().exists());
        let _ = watcher.kill();
        let _ = watcher.wait();
        let _ = child.kill();
        let _ = child.wait();
    }
}
