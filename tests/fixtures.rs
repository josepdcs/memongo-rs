//! Fixture loading. Tests needing a real mongod run only with
//! `MEMONGO_MONGOD_BIN` set.

use std::path::Path;

use memongo::{Error, Options};
use mongodb::bson::{Document, doc};
use mongodb::sync::Client;

fn write(dir: &Path, name: &str, contents: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, contents).unwrap();
}

#[test]
fn mistakes_are_reported_before_mongod_is_started() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), "db/items.json", "{\"n\": 1}\n{oops}\n");
    // No binary at all: the fixtures are checked first.
    let opts = Options::default()
        .mongod_bin("/nonexistent")
        .fixtures(dir.path());
    let err = opts.clone().start().unwrap_err().to_string();
    assert!(
        err.contains("items.json") && err.contains("line 2"),
        "{err}"
    );

    // Neither is the version resolved, which this one would fail.
    let err = Options::new("8.x")
        .fixtures(dir.path())
        .start()
        .unwrap_err();
    assert!(matches!(err, Error::Fixture(_)), "{err}");

    let err = opts.auth(true).start().unwrap_err();
    assert!(matches!(err, Error::Fixture(_)), "{err}");
    assert!(err.to_string().contains("root_user"), "{err}");
}

#[test]
fn fixtures_are_loaded_into_a_real_mongod() {
    let Some(bin) = std::env::var_os("MEMONGO_MONGOD_BIN") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    write(
        dir.path(),
        "shop/items.json",
        r#"[{"_id": 1, "price": {"$numberDecimal": "9.99"}},
            {"_id": 2, "at": {"$date": "2020-01-01T00:00:00Z"}}]"#,
    );
    write(dir.path(), "shop/empty.json", "[]");
    for (replica_set, root_user) in [(false, false), (false, true), (true, false), (true, true)] {
        let mut opts = Options::default()
            .mongod_bin(bin.clone())
            .replica_set(replica_set)
            .fixtures(dir.path());
        if root_user {
            // A password that SCRAM has to normalize.
            opts = opts.root_user("root", "p%40ss @/ñ\u{aa}");
        }
        let server = opts.start().unwrap();
        let client = Client::with_uri_str(server.uri_with_credentials()).unwrap();
        let count = |database: &str, collection: &str| {
            client
                .database(database)
                .collection::<Document>(collection)
                .count_documents(doc! {})
                .run()
                .unwrap()
        };
        assert_eq!(count("shop", "items"), 2);
        let mut collections = client
            .database("shop")
            .list_collection_names()
            .run()
            .unwrap();
        collections.sort();
        assert_eq!(collections, ["empty", "items"]);

        // Loading into another database, after startup.
        server
            .load_fixtures("other", dir.path().join("shop"))
            .unwrap();
        assert_eq!(count("other", "items"), 2);
        let err = server
            .load_fixtures("other", dir.path().join("shop"))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("items.json: document #1: E11000"),
            "{replica_set} {root_user}: {err}"
        );
    }

    // A user name that SCRAM has to escape. The driver does not, so only
    // memongo's own loading can check it.
    let server = Options::default()
        .mongod_bin(bin)
        .root_user("ro=ot,1", "secret")
        .fixtures(dir.path())
        .start()
        .unwrap();
    server
        .load_fixtures("other", dir.path().join("shop"))
        .unwrap();
}
