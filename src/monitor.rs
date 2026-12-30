use std::fs::File;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::time::Duration;

use crate::error::{Error, Result};

/// Waits for EOF on stdin, sends SIGTERM to mongod (`$1`), sends SIGKILL if
/// it is still running after `$2` tenths of a second and removes the remaining
/// arguments (data directory, keyfile). A zombie counts as exited: without a
/// reaping PID 1 it stays around. Paths are passed as arguments, never
/// interpolated. Only shell built-ins wait for EOF, so no helper process can
/// be orphaned when the watcher is killed.
const MONITOR_SCRIPT: &str = r#"
while read -r _; do :; done
pid=$1
running() {
  kill -0 "$pid" 2>/dev/null || return 1
  if [ -r "/proc/$pid/stat" ]; then
    read -r state 2>/dev/null <"/proc/$pid/stat" || return 1
    state=${state##*") "}
  else
    state=$(ps -o stat= -p "$pid" 2>/dev/null)
  fi
  case $state in Z*) return 1 ;; esac
}
wait_exit() {
  i=0
  while running; do
    [ "$i" -lt "$1" ] || return 1
    sleep 0.1
    i=$((i + 1))
  done
}
kill -TERM "$pid" 2>/dev/null
wait_exit "$2" || { kill -9 "$pid" 2>/dev/null; wait_exit 50; }
shift 2
[ "$#" -gt 0 ] && rm -rf -- "$@"
"#;

/// Runs a subprocess that stops `child` (SIGTERM, then SIGKILL after `grace`)
/// and removes `cleanup` paths once the returned pipe is closed. Only this process holds the pipe's write end
/// (it is close-on-exec), and the OS closes it when this process exits, even
/// if it is killed or never reaped by its parent. This prevents orphaned
/// mongod processes and leftover data directories, and cleans up servers
/// that are never dropped (see [`crate::shared`]).
///
/// Dropping the pipe triggers the cleanup, so kill the watcher first when
/// cleaning up normally.
///
/// `in_use`, a locked file, stays open (and so locked) in the watcher until it
/// is done, even if this process exits first.
pub fn run_monitor(
    child: u32,
    grace: Duration,
    cleanup: &[&Path],
    in_use: Option<File>,
) -> Result<(Child, ChildStdin)> {
    // Capped so that the shell can compare it.
    let tenths = grace.as_millis().div_ceil(100).min(u32::MAX.into());
    let mut watcher = Command::new("/bin/sh")
        .arg("-c")
        .arg(MONITOR_SCRIPT)
        .arg("memongo-watcher")
        .arg(child.to_string())
        .arg(tenths.to_string())
        .args(cleanup)
        .stdin(Stdio::piped())
        // Nothing is written to it: the script only holds it.
        .stdout(in_use.map_or_else(Stdio::null, Stdio::from))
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
    use std::time::Instant;

    const GRACE: Duration = Duration::from_millis(500);

    #[test]
    fn sends_sigterm_first_and_sigkill_after_the_grace_period() {
        for (trap, handles_sigterm) in [
            ("trap 'echo > \"$0\"; exit 0' TERM", true),
            ("trap '' TERM", false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let ready = dir.path().join("ready");
            let marker = dir.path().join("terminated");
            let mut child = Command::new("sh")
                .arg("-c")
                .arg(format!(
                    "{trap}; echo > \"$1\"; while :; do sleep 0.05; done"
                ))
                .args([&marker, &ready])
                .spawn()
                .unwrap();
            assert!(wait_until(|| ready.exists()));
            let (mut watcher, pipe) = run_monitor(child.id(), GRACE, &[], None).unwrap();

            let start = Instant::now();
            drop(pipe);
            assert!(wait_until(|| child.try_wait().unwrap().is_some()));
            assert_eq!(marker.exists(), handles_sigterm);
            assert_eq!(start.elapsed() < GRACE, handles_sigterm);
            assert!(wait_until(|| watcher.try_wait().unwrap().is_some()));
        }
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
        let (mut watcher, pipe) = run_monitor(child.id(), GRACE, &[&data, &keyfile], None).unwrap();

        // What happens when this process exits.
        drop(pipe);
        // Reap `child` once killed so `kill -0` stops seeing a zombie.
        assert!(wait_until(|| child.try_wait().unwrap().is_some()));
        assert!(wait_until(|| watcher.try_wait().unwrap().is_some()));
        assert!(!data.exists() && !keyfile.exists());
        assert!(untouched.exists());
    }

    #[test]
    fn does_not_wait_for_a_zombie_to_be_reaped() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        std::fs::create_dir(&data).unwrap();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let grace = Duration::from_secs(60);
        let (mut watcher, pipe) = run_monitor(child.id(), grace, &[&data], None).unwrap();

        // `child` is only reaped after the watcher is done.
        drop(pipe);
        assert!(wait_until(|| watcher.try_wait().unwrap().is_some()));
        assert!(!data.exists());
        let _ = child.wait();
    }

    #[test]
    fn does_nothing_while_the_pipe_is_open() {
        let dir = tempfile::tempdir().unwrap();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let (mut watcher, _pipe) = run_monitor(child.id(), GRACE, &[dir.path()], None).unwrap();
        std::thread::sleep(Duration::from_millis(500));
        assert!(child.try_wait().unwrap().is_none() && dir.path().exists());
        let _ = watcher.kill();
        let _ = watcher.wait();
        let _ = child.kill();
        let _ = child.wait();
    }

    #[test]
    fn keeps_the_lock_until_the_child_is_stopped() {
        let dir = tempfile::tempdir().unwrap();
        let ready = dir.path().join("ready");
        let path = dir.path().join("lock");
        let lock = File::create(&path).unwrap();
        lock.lock_shared().unwrap();
        let locked = || File::open(&path).unwrap().try_lock().is_err();
        let mut child = Command::new("sh")
            .args([
                "-c",
                "trap '' TERM; echo > \"$0\"; while :; do sleep 0.05; done",
            ])
            .arg(&ready)
            .spawn()
            .unwrap();
        assert!(wait_until(|| ready.exists()));
        let (mut watcher, pipe) = run_monitor(child.id(), GRACE, &[], Some(lock)).unwrap();

        // This process exits, and so closes its own handle.
        drop(pipe);
        assert!(locked());
        assert!(wait_until(|| child.try_wait().unwrap().is_some()));
        assert!(wait_until(|| watcher.try_wait().unwrap().is_some()));
        assert!(!locked());
    }

    #[test]
    fn waits_without_helper_processes() {
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();
        let (mut watcher, _pipe) = run_monitor(child.id(), GRACE, &[], None).unwrap();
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
        let (mut watcher, _pipe) = run_monitor(child.id(), GRACE, &[], None).unwrap();
        assert_eq!(pgid(watcher.id()), watcher.id().to_string());
        assert_ne!(pgid(watcher.id()), pgid(std::process::id()));
        let _ = watcher.kill();
        let _ = watcher.wait();
        let _ = child.kill();
        let _ = child.wait();
    }
}
