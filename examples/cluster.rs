//! A three-member replica set and a sharded cluster.
//!
//! Run with: `cargo run --example cluster`
use memongo::Options;
use mongodb::bson::{Document, doc};
use mongodb::sync::Client;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let replica_set = Options::new("7.0.14").replica_set_members(3).start()?;
    println!("replica set: {}", replica_set.uri());

    let cluster = Options::new("7.0.14").sharded(2).start()?;
    println!("mongos: {}", cluster.uri());
    let client = Client::with_uri_str(cluster.uri())?;
    let admin = client.database("admin");
    admin.run_command(doc! { "enableSharding": "shop" }).run()?;
    admin
        .run_command(doc! { "shardCollection": "shop.items", "key": { "_id": "hashed" } })
        .run()?;
    let items = client.database("shop").collection::<Document>("items");
    items
        .insert_many((0..100).map(|i| doc! { "_id": i }))
        .run()?;
    println!("items: {}", items.count_documents(doc! {}).run()?);
    Ok(())
}
