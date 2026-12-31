//! The Windows counterpart of the shell watcher. mongod itself dies with this
//! process thanks to its job (see [`crate::process::adopt`]); the watcher
//! removes the files it leaves behind.

use std::fs::File;
use std::os::windows::process::CommandExt;
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::time::Duration;

use crate::error::{Error, Result};

/// A console of its own, so that Ctrl-C does not reach the watcher.
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Waits for EOF on stdin, for the process `MEMONGO_PID` to be gone and
/// removes the paths in `MEMONGO_CLEANUP`, separated by `|` (which no Windows
/// path contains). Passed in the environment: nothing is interpolated. Files
/// can stay busy for a moment after a process exits, hence the retries.
const SCRIPT: &str = r"
$null = [Console]::In.ReadToEnd()
Wait-Process -Id $env:MEMONGO_PID -Timeout 30 -ErrorAction SilentlyContinue
foreach ($path in $env:MEMONGO_CLEANUP -split '\|') {
  for ($i = 0; $i -lt 100 -and $path -and (Test-Path -LiteralPath $path); $i++) {
    Remove-Item -LiteralPath $path -Recurse -Force -ErrorAction SilentlyContinue
    Start-Sleep -Milliseconds 100
  }
}
";

/// Runs a subprocess that removes `cleanup` paths once the returned pipe is
/// closed, which also happens when this process exits. Kill it first when
/// cleaning up normally.
///
/// The grace period and the cache lock are not needed here: the job kills
/// mongod at once, and Windows does not delete a running executable.
pub fn run_monitor(
    child: u32,
    _grace: Duration,
    cleanup: &[&Path],
    _in_use: Option<File>,
) -> Result<(Child, ChildStdin)> {
    let paths: Vec<_> = cleanup.iter().map(|p| p.as_os_str()).collect();
    let mut watcher = Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", SCRIPT])
        .env("MEMONGO_PID", child.to_string())
        .env("MEMONGO_CLEANUP", paths.join("|".as_ref()))
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .creation_flags(CREATE_NO_WINDOW)
        .spawn()
        .map_err(|e| Error::Startup(format!("error starting watcher process: {e}")))?;
    let pipe = watcher.stdin.take().expect("piped");
    Ok((watcher, pipe))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn removes_paths_when_the_pipe_closes() {
        let dir = tempfile::tempdir().unwrap();
        // Paths with spaces and quotes must be passed through verbatim.
        let data = dir.path().join("data dir 'x' [1] $y");
        std::fs::create_dir(&data).unwrap();
        std::fs::write(data.join("f"), "x").unwrap();
        let keyfile = dir.path().join("key file");
        std::fs::write(&keyfile, "k").unwrap();
        let untouched = dir.path().join("untouched");
        std::fs::write(&untouched, "u").unwrap();

        let mut child = Command::new("cmd").args(["/c", "exit"]).spawn().unwrap();
        child.wait().unwrap();
        let (mut watcher, pipe) =
            run_monitor(child.id(), Duration::ZERO, &[&data, &keyfile], None).unwrap();
        std::thread::sleep(Duration::from_secs(2));
        assert!(data.exists() && keyfile.exists());

        // What happens when this process exits.
        drop(pipe);
        let deadline = Instant::now() + Duration::from_secs(60);
        while watcher.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline, "watcher still running");
            std::thread::sleep(Duration::from_millis(50));
        }
        assert!(!data.exists() && !keyfile.exists());
        assert!(untouched.exists());
    }
}
