//! Starts MongoDB with custom options (a replica set) and shows memongo's
//! `tracing` events. Set e.g. `RUST_LOG=memongo=debug` to see more.
//!
//! Run with: `cargo run --example options`
use std::time::Duration;

use memongo::Options;
use mongodb::bson::doc;
use mongodb::sync::Client;
use tracing_subscriber::EnvFilter;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| "memongo=info".into()),
        )
        .init();

    let server = Options::new("7.0.14")
        .replica_set(true)
        .startup_timeout(Duration::from_secs(30))
        .start()?;

    println!("listening on port {}", server.port());
    let client = Client::with_uri_str(server.uri_with_random_db())?;
    let db = client.default_database().expect("uri has a database");
    db.collection("items").insert_one(doc! { "n": 1 }).run()?;
    println!(
        "count: {}",
        db.collection::<mongodb::bson::Document>("items")
            .count_documents(doc! {})
            .run()?
    );
    Ok(())
}
