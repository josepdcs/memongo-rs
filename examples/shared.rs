//! Shares one ephemeral MongoDB between several "tests" (threads here), each
//! isolated in its own random database. In a real suite, call
//! `memongo::shared` from every `#[test]`: only the first call starts mongod.
//!
//! Run with: `cargo run --example shared`
use mongodb::bson::{Document, doc};
use mongodb::sync::Client;

fn a_test(n: i32) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // A series: resolved once to the newest 8.0.x release for this system.
    let server = memongo::shared("8.0")?;
    let client = Client::with_uri_str(server.uri_with_random_db())?;
    let db = client.default_database().expect("uri has a database");
    let coll = db.collection::<Document>("items");
    coll.insert_one(doc! { "n": n }).run()?;
    // Each test only sees its own data.
    assert_eq!(coll.count_documents(doc! {}).run()?, 1);
    println!(
        "test {n}: mongod {} (pid {:?}), database {}",
        server.version().unwrap_or("?"),
        server.pid(),
        db.name()
    );
    Ok(())
}

fn main() {
    let tests: Vec<_> = (1..=4)
        .map(|n| std::thread::spawn(move || a_test(n)))
        .collect();
    for t in tests {
        t.join().unwrap().unwrap();
    }
    // The shared server is never dropped: a watcher process stops mongod and
    // removes its data once this process exits.
}
