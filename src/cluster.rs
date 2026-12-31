//! Turning freshly started processes into replica sets and sharded clusters.

use std::thread;
use std::time::{Duration, Instant};

use bson::{Bson, Document, doc};
use tracing::warn;

use crate::error::{Error, Result};
use crate::scram;
use crate::trace::TARGET;
use crate::wire::{CommandError, Connection};

/// Every member votes, and mongod allows this many voting members.
pub(crate) const MAX_MEMBERS: u32 = 7;

/// How long a member gets to answer when looking for the primary of a running
/// set, where some may be down.
const MEMBER_TIMEOUT: Duration = Duration::from_secs(1);

fn host(port: u16) -> String {
    // Name members `localhost` explicitly: mongod would otherwise use the
    // machine's hostname, which may not resolve or may point at an address
    // mongod is not bound to, breaking replica set discovery in clients.
    format!("localhost:{port}")
}

/// Initiates the replica set `name` made of the mongods on `ports` and waits
/// until one of them is the primary and the others are secondaries, giving up
/// at `deadline`. Returns the primary's port. `election_timeout` only matters
/// with several members.
pub(crate) fn init_replica_set(
    name: &str,
    ports: &[u16],
    config_server: bool,
    election_timeout: Duration,
    deadline: Instant,
) -> Result<u16> {
    let fail = |what: &str, e: CommandError| {
        warn!(target: TARGET, "error while {what}: {e}");
        match e {
            CommandError::Timeout => Error::StartupTimeout,
            e => Error::Replica(format!("{what}: {e}")),
        }
    };
    let connect = |port| {
        Connection::open(port, deadline).map_err(|e| fail("connecting to localhost database", e))
    };
    let mut admin = connect(ports[0])?;
    admin
        .run("admin", doc! { "ping": 1 })
        .map_err(|e| fail("pinging localhost database", e))?;

    let members: Vec<Document> = (0..)
        .zip(ports)
        .map(|(id, &port)| doc! { "_id": id, "host": host(port) })
        .collect();
    let mut config = doc! { "_id": name, "members": members };
    if config_server {
        config.insert("configsvr", true);
    }
    if ports.len() > 1 {
        let election = i64::try_from(election_timeout.as_millis())
            .unwrap_or(i64::MAX)
            .max(1);
        config.insert(
            "settings",
            doc! {
                "electionTimeoutMillis": election,
                "heartbeatIntervalMillis": (election / 4).max(1),
            },
        );
    }
    admin
        .run("admin", doc! { "replSetInitiate": config })
        .map_err(|e| fail("initiating replica set", e))?;

    let mut connections: Vec<Option<Connection>> = ports.iter().map(|_| None).collect();
    connections[0] = Some(admin);
    loop {
        let mut primary = None;
        let mut secondaries = 0;
        for (connection, &port) in connections.iter_mut().zip(ports) {
            let member = match connection {
                Some(member) => member,
                None => connection.insert(connect(port)?),
            };
            match member_state(member).map(|(state, _)| state) {
                Ok(State::Primary) => primary = Some(port),
                Ok(State::Secondary) => secondaries += 1,
                Ok(State::Other) => {}
                // mongod 4.0 may close connections when its state changes.
                Err(CommandError::Io(_)) => *connection = None,
                Err(e) => return Err(fail("waiting for the replica set primary", e)),
            }
        }
        if let Some(primary) = primary
            && secondaries == ports.len() - 1
        {
            return Ok(primary);
        }
        thread::sleep(Duration::from_millis(50));
    }
}

/// The port of the current primary of the replica set `name`, initiated on the
/// ports `members`, looking only at the `live` ones.
pub(crate) fn find_primary(
    name: &str,
    members: &[u16],
    live: &[u16],
    deadline: Instant,
) -> Option<u16> {
    let ours: Vec<String> = members.iter().map(|&p| host(p)).collect();
    loop {
        for &port in live {
            let deadline = deadline.min(Instant::now() + MEMBER_TIMEOUT);
            let state = Connection::open(port, deadline).and_then(|mut c| member_state(&mut c));
            // The port of a member that exited may be taken by another mongod
            // by now: it has to be a primary of this very set.
            if let Ok((State::Primary, hello)) = state
                && hello.get_str("setName").is_ok_and(|set| set == name)
                && lists_only(&hello, &ours, &host(port))
            {
                return Some(port);
            }
        }
        if Instant::now() >= deadline {
            return None;
        }
        thread::sleep(Duration::from_millis(100));
    }
}

/// Whether the members `hello` lists, `me` among them, are some of `ours`.
/// Not all of them need to be: reconfiguring the set can hide or remove
/// members. A set using a single reused port would only list itself.
fn lists_only(hello: &Document, ours: &[String], me: &str) -> bool {
    let listed: Vec<&str> = ["hosts", "passives", "arbiters"]
        .iter()
        .filter_map(|key| hello.get_array(key).ok())
        .flatten()
        .filter_map(Bson::as_str)
        .collect();
    listed.len() > 1 && listed.contains(&me) && listed.iter().all(|&h| ours.iter().any(|o| o == h))
}

enum State {
    Primary,
    Secondary,
    Other,
}

/// The member's state, and the reply telling it. Uses `hello`, falling back to
/// the legacy `isMaster` on servers that lack it (e.g. 4.4.0 and 4.4.1;
/// `hello` was backported only to later patches).
fn member_state(member: &mut Connection) -> std::result::Result<(State, Document), CommandError> {
    const COMMAND_NOT_FOUND: i32 = 59;
    let (reply, primary) = match member.run("admin", doc! { "hello": 1 }) {
        Ok(reply) => (reply, "isWritablePrimary"),
        Err(CommandError::Server {
            code: COMMAND_NOT_FOUND,
            ..
        }) => (member.run("admin", doc! { "isMaster": 1 })?, "ismaster"),
        Err(e) => return Err(e),
    };
    let state = if reply.get_bool(primary).is_ok_and(|yes| yes) {
        State::Primary
    } else if reply.get_bool("secondary").is_ok_and(|yes| yes) {
        State::Secondary
    } else {
        State::Other
    };
    Ok((state, reply))
}

/// Adds the replica sets `shards` (name and members' ports) to the cluster of
/// the mongos on `port`, authenticating first with `credentials`, if any.
pub(crate) fn add_shards(
    port: u16,
    credentials: Option<(&str, &str)>,
    shards: &[(String, Vec<u16>)],
    deadline: Instant,
) -> Result<()> {
    let fail = |what: &str, e: CommandError| match e {
        CommandError::Timeout => {
            warn!(target: TARGET, "timed out {what}");
            Error::StartupTimeout
        }
        e => Error::Sharding(format!("{what}: {e}")),
    };
    let mut mongos = Connection::open(port, deadline).map_err(|e| fail("connecting", e))?;
    if let Some((user, password)) = credentials {
        scram::authenticate(&mut mongos, user, password).map_err(|e| fail("authenticating", e))?;
    }
    for (name, ports) in shards {
        let hosts: Vec<String> = ports.iter().copied().map(host).collect();
        let shard = format!("{name}/{}", hosts.join(","));
        mongos
            .run("admin", doc! { "addShard": shard })
            .map_err(|e| fail("adding a shard", e))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::tests::fake_server;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    const ELECTION: Duration = Duration::from_secs(3);

    fn names(commands: &[Document]) -> Vec<String> {
        commands
            .iter()
            .filter_map(|c| c.keys().next().cloned())
            .collect()
    }

    #[test]
    fn initiates_a_replica_set_falling_back_to_is_master() {
        // Like MongoDB 4.4.0: no `hello`, and primary only after a while.
        let polls = AtomicUsize::new(0);
        let (port, received) = fake_server(move |c| {
            Some(if c.contains_key("hello") {
                doc! { "ok": 0.0, "code": 59, "errmsg": "no such command" }
            } else if c.contains_key("isMaster") {
                let n = polls.fetch_add(1, Ordering::SeqCst);
                doc! { "ok": 1.0, "ismaster": n > 0 }
            } else {
                doc! { "ok": 1.0 }
            })
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        assert_eq!(
            init_replica_set("rs0", &[port], false, ELECTION, deadline).unwrap(),
            port
        );
        assert_eq!(
            names(&received.lock().unwrap()),
            [
                "ping",
                "replSetInitiate",
                "hello",
                "isMaster",
                "hello",
                "isMaster"
            ]
        );
    }

    #[test]
    fn only_a_live_member_of_this_set_is_taken_as_primary() {
        let server = || {
            let reply = Arc::new(Mutex::new(doc! { "ok": 1.0, "isWritablePrimary": true }));
            let shared = reply.clone();
            let (port, received) = fake_server(move |_| Some(shared.lock().unwrap().clone()));
            (port, reply, received)
        };
        let set = |reply: &Mutex<Document>, hosts: &[u16], passives: &[u16]| {
            let hosts: Vec<String> = hosts.iter().copied().map(host).collect();
            let passives: Vec<String> = passives.iter().copied().map(host).collect();
            let mut reply = reply.lock().unwrap();
            reply.insert("setName", "rs0");
            reply.insert("hosts", hosts);
            reply.insert("passives", passives);
        };
        // Reused ports: a standalone, a set on its own and one with strangers.
        let (standalone, _, _) = server();
        let (alone, alone_reply, _) = server();
        let (mixed, mixed_reply, _) = server();
        let (dead, _, contacted) = server();
        // One member is passive (priority 0) and one hidden (not listed).
        let (primary, primary_reply, _) = server();
        let hidden = 1;
        let members = [standalone, alone, mixed, dead, primary, hidden];
        set(&alone_reply, &[alone], &[]);
        set(&mixed_reply, &[mixed, 2], &[]);
        set(&primary_reply, &[primary, dead], &[standalone]);

        let deadline = Instant::now() + Duration::from_secs(5);
        let live = [standalone, alone, mixed, primary];
        assert_eq!(
            find_primary("rs0", &members, &live, deadline),
            Some(primary)
        );
        assert!(contacted.lock().unwrap().is_empty());
    }

    #[test]
    fn waits_for_a_primary_and_every_secondary() {
        let deadline = Instant::now() + Duration::from_secs(5);
        // The last member becomes a secondary only after a few polls.
        let polls = AtomicUsize::new(0);
        let (first, initiated) = fake_server(|_| Some(doc! { "ok": 1.0, "secondary": true }));
        let (second, _) = fake_server(|_| Some(doc! { "ok": 1.0, "isWritablePrimary": true }));
        let (third, polled) = fake_server(move |_| {
            let ready = polls.fetch_add(1, Ordering::SeqCst) >= 3;
            Some(doc! { "ok": 1.0, "secondary": ready })
        });
        let ports = [first, second, third];
        assert_eq!(
            init_replica_set("rs0", &ports, false, ELECTION, deadline).unwrap(),
            second
        );
        assert_eq!(polled.lock().unwrap().len(), 4);
        let initiated = initiated.lock().unwrap();
        let config = initiated[1].get_document("replSetInitiate").unwrap();
        assert_eq!(config.get_array("members").unwrap().len(), 3);
        assert_eq!(
            config.get_document("settings").unwrap(),
            &doc! { "electionTimeoutMillis": 3000_i64, "heartbeatIntervalMillis": 750_i64 }
        );
    }
}
