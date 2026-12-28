//! Loads test data from `examples/fixtures/<database>/<collection>.json`, on
//! startup and into a database of its own.
//!
//! Run with: `cargo run --example fixtures`
use memongo::Options;
use mongodb::bson::{Document, doc};
use mongodb::sync::Client;

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/examples/fixtures");

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = Options::new("7.0.14").fixtures(FIXTURES).start()?;
    let client = Client::with_uri_str(server.uri())?;

    // Loaded on startup, into the database named after its directory.
    for item in client
        .database("shop")
        .collection::<Document>("items")
        .find(doc! {})
        .run()?
    {
        println!("item: {}", item?);
    }

    // Loaded on demand, e.g. into a fresh database for each test.
    let database = memongo::random_database();
    server.load_fixtures(&database, format!("{FIXTURES}/shop"))?;
    let customers = client
        .database(&database)
        .collection::<Document>("customers")
        .count_documents(doc! {})
        .run()?;
    println!("{database} has {customers} customers");
    Ok(())
}
