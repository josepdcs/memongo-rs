//! Starts an ephemeral MongoDB, inserts a document and reads it back.
//!
//! Run with: `cargo run --example basic`
use mongodb::bson::doc;
use mongodb::sync::Client;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = memongo::start("7.0.14")?;
    let client = Client::with_uri_str(server.uri())?;

    let coll = client
        .database(&memongo::random_database())
        .collection("greetings");
    coll.insert_one(doc! { "msg": "hello memongo" }).run()?;

    let found = coll.find_one(doc! {}).run()?;
    println!("found: {found:?}");
    Ok(())
    // `server` is dropped here, which stops mongod and removes its data.
}
