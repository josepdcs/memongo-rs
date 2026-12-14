use std::process::{Child, Command, Stdio};

use crate::error::{Error, Result};

fn monitor_script(parent: u32, child: u32) -> String {
    format!("while kill -0 {parent}; do sleep 1; done; kill -9 {child} ")
}

/// Runs a subprocess that kills `child` when `parent` exits, so mongod is not
/// left orphaned if the host process dies.
pub fn run_monitor(parent: u32, child: u32) -> Result<Child> {
    Command::new("/bin/sh")
        .arg("-c")
        .arg(monitor_script(parent, child))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| Error::Startup(format!("error starting watcher process: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn script_is_parameterized_by_pids() {
        assert_eq!(
            monitor_script(12, 34),
            "while kill -0 12; do sleep 1; done; kill -9 34 "
        );
    }
}
