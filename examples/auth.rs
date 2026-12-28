//! Starts MongoDB with authentication, a root user and extra mongod arguments.
//!
//! Run with: `cargo run --example auth`
use memongo::Options;
use mongodb::bson::doc;
use mongodb::sync::Client;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server = Options::new("7.0.14")
        .root_user("root", "secret")
        .extra_args(["--setParameter", "enableTestCommands=1"])
        .start()?;

    let anonymous = Client::with_uri_str(server.uri())?;
    println!(
        "anonymous access rejected: {}",
        anonymous.list_database_names().run().is_err()
    );

    let client = Client::with_uri_str(server.uri_with_credentials())?;
    let reply = client
        .database("admin")
        .run_command(doc! { "getParameter": 1, "enableTestCommands": 1 })
        .run()?;
    println!("root sees: {reply}");
    Ok(())
}
