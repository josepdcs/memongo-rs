//! Downloads mongod through a mirror (Artifactory, Nexus, ...), for networks
//! that block `fastdl.mongodb.org`.
//!
//! Run with:
//! `MEMONGO_DOWNLOAD_MIRROR=https://repo.example.com/mongodb cargo run --example mirror`
//!
//! `Options::download_mirror` does the same from code. Without the variable,
//! MongoDB's own server stands in for the mirror.
use memongo::Options;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Shows where mongod is downloaded from.
    tracing_subscriber::fmt()
        .with_env_filter("memongo=info")
        .init();

    let mut options = Options::new("7.0.14");
    if std::env::var_os("MEMONGO_DOWNLOAD_MIRROR").is_none() {
        options = options.download_mirror("https://fastdl.mongodb.org");
    }
    // A cache of its own, so that the download really happens.
    let cache = tempfile::tempdir()?;
    let server = options.cache_path(cache.path()).start()?;

    println!("mongod is listening on port {}", server.port());
    Ok(())
}
