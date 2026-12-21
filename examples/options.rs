//! Starts MongoDB with custom options: replica set, quiet logger and a
//! capturing sink.
//!
//! Run with: `cargo run --example options`
use std::sync::{Arc, Mutex};
use std::time::Duration;

use memongo::{LogLevel, Logger, Options};
use mongodb::bson::doc;
use mongodb::sync::Client;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = logs.clone();

    let server = Options::new("7.0.14")
        .replica_set(true)
        .startup_timeout(Duration::from_secs(30))
        .logger(Logger::with_sink(LogLevel::Debug, move |l| {
            sink.lock().unwrap().push(l.to_string())
        }))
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
    println!("captured {} log lines", logs.lock().unwrap().len());
    Ok(())
}
