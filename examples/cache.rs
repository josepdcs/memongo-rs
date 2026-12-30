//! Lists and prunes the cached mongod binaries.
//!
//! It uses a cache of its own, so that nothing of yours is removed; use
//! `cache::default_path()` for the real one.
//!
//! Run with: `cargo run --example cache`
use memongo::Options;
use memongo::mongobin::cache::{self, Keep};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut server = Options::new("7.0.14").cache_path(dir.path()).start()?;

    for entry in cache::list(dir.path())? {
        println!(
            "mongod {} takes {} MB",
            entry.version.as_deref().unwrap_or("?"),
            entry.size / 1_000_000
        );
    }

    // What a running server uses is never removed.
    let nothing = Keep::NewestVersions(0);
    println!(
        "pruned while running: {}",
        cache::prune(dir.path(), nothing)?.len()
    );
    server.stop();
    println!(
        "pruned after stopping: {}",
        cache::prune(dir.path(), nothing)?.len()
    );
    Ok(())
}
