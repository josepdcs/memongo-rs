use std::fs;
use std::io::{BufRead, BufReader, Read};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Sender};
use std::thread;
use std::time::Instant;

use mongodb::bson::{doc, Bson};
use regex::Regex;

use crate::error::{Error, Result};
use crate::logger::Logger;
use crate::monitor;
use crate::options::Options;
use crate::random::random_database;

const MONGO_CONNECTION_TEMPLATE: &str = "mongodb://localhost:{}/?directConnection=true";

/// A running MongoDB server. The server is stopped and its data removed when
/// the value is dropped, or earlier by calling [`Server::stop`].
#[derive(Debug)]
pub struct Server {
    child: Option<Child>,
    watcher: Option<Child>,
    db_dir: Option<PathBuf>,
    keyfile: Option<PathBuf>,
    logger: Logger,
    port: u16,
}

/// Runs a MongoDB server of the given version with default options.
pub fn start(version: &str) -> Result<Server> {
    start_with_options(Options {
        mongo_version: version.to_string(),
        ..Default::default()
    })
}

// ephemeralForTest was removed in MongoDB 7.0.
fn wiredtiger_only(version: &str) -> bool {
    version
        .split('.')
        .next()
        .and_then(|m| m.parse::<u32>().ok())
        .is_some_and(|m| m >= 7)
}

/// Like [`start`], but accepts options.
pub fn start_with_options(mut opts: Options) -> Result<Server> {
    opts.fill_defaults()?;
    let logger = opts.get_logger();
    logger.info(format!("Starting MongoDB with options {opts:?}"));

    let bin_path = opts.get_or_download_bin_path()?;
    logger.debug(format!("Using binary {}", bin_path.display()));

    // Even the ephemeralForTest engine needs a dbpath.
    let db_dir = tempfile::Builder::new().tempdir()?.keep();

    let mut engine = "ephemeralForTest";
    let mut args: Vec<String> = vec![
        "--dbpath".into(),
        db_dir.to_string_lossy().into_owned(),
        "--port".into(),
        opts.port.to_string(),
    ];
    if opts.should_use_replica {
        engine = "wiredTiger";
        args.extend(["--replSet".into(), "rs0".into()]);
    } else if wiredtiger_only(&opts.mongo_version) {
        engine = "wiredTiger";
    }
    if engine == "wiredTiger" {
        args.extend(["--bind_ip".into(), "localhost".into()]);
    }

    let mut keyfile = None;
    if opts.auth {
        args.push("--auth".into());
        // A keyfile is required when auth and a replica set are combined
        if opts.should_use_replica {
            // Ephemeral test database: a fixed key is fine here. For real
            // deployments follow MongoDB's keyfile documentation.
            let path = db_dir.with_extension("keyfile");
            if let Err(e) = write_keyfile(&path) {
                let _ = fs::remove_dir_all(&db_dir);
                return Err(e.into());
            }
            args.extend(["--keyFile".into(), path.to_string_lossy().into_owned()]);
            keyfile = Some(path);
        }
    }
    args.extend(["--storageEngine".into(), engine.into()]);

    let cleanup = |child: Option<&mut Child>| {
        if let Some(c) = child {
            if let Err(e) = c.kill() {
                logger.warn(format!("error stopping mongo process: {e}"));
            }
            let _ = c.wait();
        }
        if let Err(e) = fs::remove_dir_all(&db_dir) {
            logger.warn(format!("error removing data directory: {e}"));
        }
        if let Some(k) = &keyfile {
            let _ = fs::remove_file(k);
        }
    };

    logger.debug("Starting mongod");
    let mut child = match Command::new(&bin_path)
        .args(&args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(c) => c,
        Err(e) => {
            cleanup(None);
            return Err(e.into());
        }
    };

    let (tx, rx) = mpsc::channel();
    spawn_stdout_handler(child.stdout.take().expect("piped"), logger.clone(), tx);
    spawn_stderr_handler(child.stderr.take().expect("piped"), logger.clone());

    logger.debug("Started mongod; starting watcher");

    // The watcher kills mongod if this process dies, so it isn't reparented
    // under init.
    let watcher = match monitor::run_monitor(std::process::id(), child.id()) {
        Ok(w) => w,
        Err(e) => {
            cleanup(Some(&mut child));
            return Err(e);
        }
    };

    logger.debug("Started watcher; waiting for mongod to report port number");
    let startup = Instant::now();

    let port = match rx.recv_timeout(opts.startup_timeout) {
        Ok(Startup::Port(p)) => p,
        Ok(Startup::Failed(msg)) => {
            let mut w = watcher;
            let _ = w.kill();
            let _ = w.wait();
            cleanup(Some(&mut child));
            return Err(Error::Startup(msg));
        }
        Err(_) => {
            let mut w = watcher;
            let _ = w.kill();
            let _ = w.wait();
            cleanup(Some(&mut child));
            return Err(Error::StartupTimeout);
        }
    };

    logger.debug(format!(
        "mongod started up and reported a port number after {:?}",
        startup.elapsed()
    ));

    let mut server = Server {
        child: Some(child),
        watcher: Some(watcher),
        db_dir: Some(db_dir),
        keyfile,
        logger: logger.clone(),
        port,
    };

    if opts.should_use_replica {
        // On failure `server` is dropped, which stops mongod and cleans up.
        init_replica_set(opts.port, &logger)?;
        logger.debug("Started mongo replica");
    }
    server.logger = logger;
    Ok(server)
}

fn write_keyfile(path: &std::path::Path) -> std::io::Result<()> {
    fs::write(path, b"insecurekeyfile")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // mongod rejects keyfiles readable by group/others
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

fn init_replica_set(port: u16, logger: &Logger) -> Result<()> {
    let uri = MONGO_CONNECTION_TEMPLATE.replace("{}", &port.to_string());
    let fail = |what: &str, e: mongodb::error::Error| {
        logger.warn(format!("error while {what}: {e}"));
        Error::Replica(format!("{what}: {e}"))
    };

    let client = mongodb::sync::Client::with_uri_str(&uri)
        .map_err(|e| fail("connecting to localhost database", e))?;
    let admin = client.database("admin");
    admin
        .run_command(doc! { "ping": 1 })
        .run()
        .map_err(|e| fail("pinging localhost database", e))?;
    admin
        .run_command(doc! { "replSetInitiate": Bson::Null })
        .run()
        .map_err(|e| fail("initiating replica set", e))?;
    Ok(())
}

impl Server {
    /// The port the server is listening on.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// A `mongodb://` URI to connect to.
    pub fn uri(&self) -> String {
        format!("mongodb://localhost:{}", self.port)
    }

    /// A `mongodb://` URI with a random database name, e.g.
    /// `mongodb://localhost:1234/somerandomname`.
    pub fn uri_with_random_db(&self) -> String {
        format!("mongodb://localhost:{}/{}", self.port, random_database())
    }

    /// Kills the mongo server and removes its data. Safe to call repeatedly.
    pub fn stop(&mut self) {
        if let Some(mut c) = self.child.take() {
            match c.kill() {
                Ok(()) => {
                    let _ = c.wait();
                }
                Err(e) => self
                    .logger
                    .warn(format!("error stopping mongod process: {e}")),
            }
        }
        if let Some(mut w) = self.watcher.take() {
            match w.kill() {
                Ok(()) => {
                    let _ = w.wait();
                }
                Err(e) => self
                    .logger
                    .warn(format!("error stopping watcher process: {e}")),
            }
        }
        if let Some(dir) = self.db_dir.take() {
            if let Err(e) = fs::remove_dir_all(dir) {
                self.logger
                    .warn(format!("error removing data directory: {e}"));
            }
        }
        if let Some(k) = self.keyfile.take() {
            let _ = fs::remove_file(k);
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

enum Startup {
    Port(u16),
    Failed(String),
}

// Cribbed from mongodb-memory-server's MongoInstance.ts
struct StartupPatterns {
    ready: Regex,
    in_use: Regex,
    already_running: Regex,
    permission_denied: Regex,
    data_dir_not_found: Regex,
    shutting_down: Regex,
}

impl StartupPatterns {
    fn new() -> Self {
        let re = |s| Regex::new(s).expect("valid regex");
        StartupPatterns {
            ready: re(r"waiting for connections.*port\D*(\d+)"),
            in_use: re("addr already in use"),
            already_running: re("mongod already running"),
            permission_denied: re("mongod permission denied"),
            data_dir_not_found: re("data directory .*? not found"),
            shutting_down: re("shutting down with code"),
        }
    }

    /// Classifies a lowercased line; `None` if it says nothing about startup.
    fn classify(&self, line: &str) -> Option<Startup> {
        let fail = |m: &str| Some(Startup::Failed(m.to_string()));
        if let Some(c) = self.ready.captures(line) {
            return Some(match c[1].parse() {
                Ok(p) => Startup::Port(p),
                Err(_) => Startup::Failed(format!(
                    "could not parse port from mongod log line: {line}"
                )),
            });
        }
        if self.in_use.is_match(line) {
            fail("address in use")
        } else if self.already_running.is_match(line) {
            fail("already running")
        } else if self.permission_denied.is_match(line) {
            fail("permission denied")
        } else if self.data_dir_not_found.is_match(line) {
            fail("data directory not found")
        } else if self.shutting_down.is_match(line) {
            fail("server shut down")
        } else {
            None
        }
    }
}

/// Relays mongod's stdout to the logger and reports exactly one startup
/// message (port or failure) on `tx`.
fn spawn_stdout_handler(stdout: impl Read + Send + 'static, log: Logger, tx: Sender<Startup>) {
    thread::spawn(move || {
        let patterns = StartupPatterns::new();
        let mut sent = false;
        for line in BufReader::new(stdout).lines() {
            let line = match line {
                Ok(l) => l,
                Err(e) => {
                    log.warn(format!("reading mongod stdout failed: {e}"));
                    break;
                }
            };
            log.debug(format!("[Mongod stdout] {line}"));
            if !sent {
                if let Some(msg) = patterns.classify(&line.to_lowercase()) {
                    // Receiver may be gone after a timeout; that's fine.
                    let _ = tx.send(msg);
                    sent = true;
                }
            }
        }
        if !sent {
            let _ = tx.send(Startup::Failed(
                "mongod exited before startup completed".into(),
            ));
        }
    });
}

fn spawn_stderr_handler(stderr: impl Read + Send + 'static, log: Logger) {
    thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            match line {
                Ok(l) => log.debug(format!("[Mongod stderr] {l}")),
                Err(e) => {
                    log.warn(format!("reading mongod stderr failed: {e}"));
                    break;
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn classify(line: &str) -> Option<Startup> {
        StartupPatterns::new().classify(&line.to_lowercase())
    }

    #[test]
    fn wiredtiger_for_7_and_newer() {
        assert!(!wiredtiger_only("6.0.4"));
        assert!(wiredtiger_only("7.0.14"));
        assert!(wiredtiger_only("8.2.0"));
        assert!(wiredtiger_only("10.0.0"));
    }

    #[test]
    fn detects_ready_port_in_json_and_legacy_logs() {
        let json = r#"{"msg":"Waiting for connections","attr":{"port":27017,"ssl":"off"}}"#;
        assert!(matches!(classify(json), Some(Startup::Port(27017))));
        let legacy = "[initandlisten] waiting for connections on port 31337";
        assert!(matches!(classify(legacy), Some(Startup::Port(31337))));
    }

    #[test]
    fn detects_startup_failures() {
        for (line, want) in [
            ("addr already in use", "address in use"),
            ("mongod already running", "already running"),
            ("mongod permission denied", "permission denied"),
            ("data directory /x not found", "data directory not found"),
            ("shutting down with code:48", "server shut down"),
        ] {
            match classify(line) {
                Some(Startup::Failed(m)) => assert_eq!(m, want),
                _ => panic!("expected failure for {line}"),
            }
        }
        assert!(classify("something unrelated").is_none());
    }

    #[cfg(unix)]
    mod with_fake_mongod {
        use super::super::*;
        use crate::logger::LogLevel;
        use std::os::unix::fs::PermissionsExt;
        use std::time::Duration;

        fn fake_mongod(script: &str) -> (tempfile::TempDir, PathBuf) {
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("mongod");
            fs::write(&p, format!("#!/bin/sh\n{script}\n")).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            (dir, p)
        }

        fn opts(bin: PathBuf) -> Options {
            Options {
                mongod_bin: Some(bin),
                log_level: LogLevel::Silent,
                startup_timeout: Duration::from_secs(3),
                ..Default::default()
            }
        }

        #[test]
        fn starts_and_stops() {
            let (_d, bin) = fake_mongod(
                r#"echo 'waiting for connections on port 4242'; exec sleep 30"#,
            );
            let mut s = start_with_options(opts(bin)).unwrap();
            assert_eq!(s.port(), 4242);
            assert_eq!(s.uri(), "mongodb://localhost:4242");
            assert!(s.uri_with_random_db().starts_with("mongodb://localhost:4242/"));
            let dir = s.db_dir.clone().unwrap();
            assert!(dir.exists());
            s.stop();
            assert!(!dir.exists());
            s.stop(); // idempotent
        }

        #[test]
        fn reports_startup_failure() {
            let (_d, bin) = fake_mongod("echo 'addr already in use'; exec sleep 30");
            let err = start_with_options(opts(bin)).unwrap_err();
            assert!(err.to_string().contains("address in use"), "{err}");
        }

        #[test]
        fn reports_early_exit() {
            let (_d, bin) = fake_mongod("exit 1");
            let err = start_with_options(opts(bin)).unwrap_err();
            assert!(err.to_string().contains("exited before startup"), "{err}");
        }

        #[test]
        fn times_out() {
            let (_d, bin) = fake_mongod("exec sleep 30");
            let mut o = opts(bin);
            o.startup_timeout = Duration::from_millis(500);
            assert!(matches!(start_with_options(o), Err(Error::StartupTimeout)));
        }
    }
}
