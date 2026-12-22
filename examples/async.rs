//! Starts an ephemeral MongoDB from async code with the `tokio` feature,
//! without blocking the runtime, and uses the async MongoDB driver.
//!
//! Run with: `cargo run --example async --features tokio`
use mongodb::Client;
use mongodb::bson::{Document, doc};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = memongo::Options::new("7.0.14").start_async().await?;

    let client = Client::with_uri_str(server.uri_with_random_db()).await?;
    let coll = client
        .default_database()
        .expect("uri has a database")
        .collection::<Document>("items");
    coll.insert_one(doc! { "async": true }).await?;
    println!("found: {:?}", coll.find_one(doc! {}).await?);
    Ok(())
    // `server` is dropped here, which stops mongod and removes its data.
}
