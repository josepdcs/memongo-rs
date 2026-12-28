//! Stops the server explicitly: `SIGTERM`, then `SIGKILL` only if mongod has
//! not exited within the shutdown timeout.
//!
//! Run with: `cargo run --example shutdown`
use std::time::{Duration, Instant};

use memongo::Options;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut server = Options::new("7.0.14")
        .shutdown_timeout(Duration::from_secs(10))
        .start()?;
    println!("running as pid {:?}", server.pid());

    let start = Instant::now();
    server.stop();
    println!(
        "stopped in {:?}; still running: {}",
        start.elapsed(),
        server.is_running()
    );
    Ok(())
}
