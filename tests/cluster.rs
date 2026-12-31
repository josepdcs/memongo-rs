//! Multi-member replica sets and sharded clusters against real binaries: these
//! run only with `MEMONGO_MONGOD_BIN` set, and the sharded one also needs
//! `mongos` next to it.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use memongo::{Options, Server};
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::{Acknowledgment, WriteConcern};
use mongodb::sync::Client;
#[cfg(unix)]
use rustix::io::Errno;
#[cfg(unix)]
use rustix::process::{Pid, test_kill_process};

fn mongod() -> Option<PathBuf> {
    std::env::var_os("MEMONGO_MONGOD_BIN").map(PathBuf::from)
}

fn primary(client: &Client) -> String {
    let hello = client
        .database("admin")
        .run_command(doc! { "hello": 1 })
        .run()
        .or_else(|_| {
            client
                .database("admin")
                .run_command(doc! { "isMaster": 1 })
                .run()
        })
        .unwrap();
    hello.get_str("primary").unwrap().to_string()
}

/// Whether every process in `pids` is gone and was reaped (`ESRCH`: a zombie
/// can still be signalled).
#[cfg(unix)]
fn all_gone(pids: &[u32]) -> bool {
    pids.iter().all(|&pid| {
        let pid = Pid::from_raw(pid.try_into().unwrap()).unwrap();
        test_kill_process(pid) == Err(Errno::SRCH)
    })
}

/// Whether no process in `pids` is running.
#[cfg(windows)]
fn all_gone(pids: &[u32]) -> bool {
    pids.iter().all(|pid| {
        let out = std::process::Command::new("tasklist")
            .args(["/NH", "/FI", &format!("PID eq {pid}")])
            .output()
            .unwrap();
        !String::from_utf8_lossy(&out.stdout).contains(&format!(" {pid} "))
    })
}

fn kill(pid: u32) {
    let pid = pid.to_string();
    #[cfg(unix)]
    let (program, args) = ("kill", ["-9", &pid]);
    #[cfg(windows)]
    let (program, args) = ("taskkill", ["/F", "/PID", &pid]);
    let status = std::process::Command::new(program)
        .args(args)
        .status()
        .unwrap();
    assert!(status.success());
    std::thread::sleep(Duration::from_millis(500));
}

fn write_to_all(server: &Server, members: u32) {
    let client = Client::with_uri_str(server.uri_with_credentials()).unwrap();
    client
        .database("t")
        .collection::<Document>("c")
        .insert_one(doc! {})
        .write_concern(
            WriteConcern::builder()
                .w(Acknowledgment::Nodes(members))
                .w_timeout(Duration::from_secs(20))
                .build(),
        )
        .run()
        .unwrap();
}

#[test]
fn a_three_member_replica_set_fails_over() {
    let Some(bin) = mongod() else {
        return;
    };
    for auth in [false, true] {
        let mut opts = Options::default()
            .mongod_bin(bin.clone())
            .replica_set_members(3);
        if auth {
            opts = opts.root_user("root", "secret");
        }
        let start = Instant::now();
        let server = opts.start().unwrap();
        println!("started in {:?}: {}", start.elapsed(), server.uri());
        assert_eq!(server.uri().matches("localhost:").count(), 3);
        let pids = server.pids();
        assert_eq!(pids.len(), 3);
        write_to_all(&server, 3);

        let client = Client::with_uri_str(server.uri_with_credentials()).unwrap();
        let old = primary(&client);
        // The reply, or an error if mongod drops the connection, does not
        // matter: the new primary does.
        let _ = client
            .database("admin")
            .run_command(doc! { "replSetStepDown": 60, "force": true })
            .run();
        let deadline = Instant::now() + Duration::from_secs(30);
        let new = loop {
            let client = Client::with_uri_str(server.uri_with_credentials()).unwrap();
            let hello = client
                .database("admin")
                .run_command(doc! { "isMaster": 1 })
                .run()
                .unwrap();
            match hello.get("primary").and_then(Bson::as_str) {
                Some(new) if new != old => break new.to_string(),
                _ => assert!(Instant::now() < deadline, "no new primary"),
            }
            std::thread::sleep(Duration::from_millis(100));
        };
        println!("failed over from {old} to {new}");
        write_to_all(&server, 3);

        let database = memongo::random_database();
        let fixtures = tempfile::tempdir().unwrap();
        std::fs::write(fixtures.path().join("items.json"), "[{}]").unwrap();
        server.load_fixtures(&database, fixtures.path()).unwrap();

        // Reconfigured members are listed apart (passive) or not at all
        // (hidden): the primary must still be found.
        let client = Client::with_uri_str(server.uri_with_credentials()).unwrap();
        let admin = client.database("admin");
        let mut config = admin
            .run_command(doc! { "replSetGetConfig": 1 })
            .run()
            .unwrap()
            .get_document("config")
            .unwrap()
            .clone();
        let version = config.get_i32("version").unwrap();
        config.insert("version", version + 1);
        let current = primary(&client);
        for hidden in [false, true] {
            let members = config.get_array_mut("members").unwrap();
            let secondary = members
                .iter_mut()
                .filter_map(Bson::as_document_mut)
                .find(|m| m.get_str("host").unwrap() != current)
                .unwrap();
            secondary.insert("priority", 0);
            secondary.insert("hidden", hidden);
            admin
                .run_command(doc! { "replSetReconfig": config.clone() })
                .run()
                .unwrap();
            let database = memongo::random_database();
            server.load_fixtures(&database, fixtures.path()).unwrap();
            let version = config.get_i32("version").unwrap();
            config.insert("version", version + 1);
        }

        // A majority is enough to keep running.
        kill(pids[0]);
        assert!(server.is_running());
        assert_eq!(server.pids().len(), 2);
        kill(pids[1]);
        assert!(!server.is_running());
        assert!(server.pids().is_empty());
        assert!(all_gone(&pids));
    }
}

#[test]
fn a_sharded_cluster_distributes_a_collection() {
    let mongos = format!("mongos{}", std::env::consts::EXE_SUFFIX);
    let Some(bin) = mongod().filter(|b| b.with_file_name(mongos).exists()) else {
        return;
    };
    for (auth, members) in [(false, 1), (true, 3)] {
        let mut opts = Options::default().mongod_bin(bin.clone()).sharded(2);
        if members > 1 {
            opts = opts.replica_set_members(members);
        }
        if auth {
            opts = opts.root_user("root", "secret");
        }
        let start = Instant::now();
        let server = opts.start().unwrap();
        println!("started in {:?}", start.elapsed());
        assert_eq!(server.replica_set(), None);
        let pids = server.pids();
        // The config server, two shards and mongos.
        assert_eq!(pids.len(), 2 + 2 * members as usize);
        assert_eq!(server.pid(), pids.last().copied());

        let client = Client::with_uri_str(server.uri_with_credentials()).unwrap();
        let admin = client.database("admin");
        let shards = admin.run_command(doc! { "listShards": 1 }).run().unwrap();
        assert_eq!(shards.get_array("shards").unwrap().len(), 2);
        admin
            .run_command(doc! { "enableSharding": "t" })
            .run()
            .unwrap();
        admin
            .run_command(doc! { "shardCollection": "t.c", "key": { "_id": "hashed" } })
            .run()
            .unwrap();
        let collection = client.database("t").collection::<Document>("c");
        let documents = (0..100).map(|i| doc! { "_id": i });
        collection.insert_many(documents).run().unwrap();
        assert_eq!(collection.count_documents(doc! {}).run().unwrap(), 100);
        drop(client);

        let start = Instant::now();
        drop(server);
        println!("dropped in {:?}", start.elapsed());
        assert!(all_gone(&pids));
    }
}
