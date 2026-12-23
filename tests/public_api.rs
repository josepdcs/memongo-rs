use std::sync::{Arc, Mutex};
use std::time::Duration;

use memongo::mongobin::{SystemInfo, make_download_spec_for};
use memongo::{DB_NAME_CHARS, DB_NAME_LEN, Error, LogLevel, Logger, Options, random_database};

#[test]
fn random_database_is_valid_and_unique() {
    let a = random_database();
    assert_eq!(a.len(), DB_NAME_LEN);
    assert!(a.chars().all(|c| DB_NAME_CHARS.contains(c)));
    assert_ne!(a, random_database());
}

#[test]
fn logger_with_sink_respects_level() {
    let lines = Arc::new(Mutex::new(Vec::<String>::new()));
    let sink = lines.clone();
    let logger = Logger::with_sink(LogLevel::Info, move |l| sink.lock().unwrap().push(l.into()));
    logger.debug("hidden");
    logger.info("shown");
    logger.warn("also shown");
    let got = lines.lock().unwrap();
    assert_eq!(got.len(), 2);
    assert!(got[0].contains("shown"));
}

#[test]
fn log_levels_are_ordered() {
    assert!(LogLevel::Debug < LogLevel::Info);
    assert!(LogLevel::Info < LogLevel::Warn);
    assert!(LogLevel::Warn < LogLevel::Silent);
    assert_eq!(LogLevel::default(), LogLevel::Info);
}

#[test]
fn download_spec_for_ubuntu_x86() {
    let dir = tempfile::tempdir().unwrap();
    let rel = dir.path().join("os-release");
    std::fs::write(&rel, "ID=ubuntu\nVERSION_ID=\"22.04\"\n").unwrap();
    let sys = SystemInfo {
        os: "linux".into(),
        arch: "x86_64".into(),
        etc_os_release: rel,
        ..Default::default()
    };
    let url = make_download_spec_for("6.0.0", &sys)
        .unwrap()
        .download_url();
    assert!(url.starts_with("https://"), "{url}");
    assert!(url.contains("6.0.0"), "{url}");
}

#[test]
fn unsupported_version_is_an_error() {
    let sys = SystemInfo::default();
    assert!(make_download_spec_for("not-a-version", &sys).is_err());
}

#[test]
fn start_without_any_source_fails() {
    if std::env::var_os("MEMONGO_MONGOD_BIN").is_some()
        || std::env::var_os("MEMONGO_DOWNLOAD_URL").is_some()
    {
        return;
    }
    let err = memongo::start_with_options(Options::default()).unwrap_err();
    assert!(matches!(err, Error::MissingVersion), "{err}");
}

// reqwest's blocking client panics when used on a thread that drives an
// async runtime; start_with_options must shield callers from that.
#[tokio::test]
async fn can_be_called_from_an_async_test() {
    let cache = tempfile::tempdir().unwrap();
    let err = Options::default()
        .download_url("http://127.0.0.1:9/mongodb-linux-x86_64-0.0.0.tgz")
        .cache_path(cache.path())
        .log_level(LogLevel::Silent)
        .start();
    if std::env::var_os("MEMONGO_MONGOD_BIN").is_none() {
        assert!(matches!(err, Err(Error::Download(_))), "{err:?}");
    }
}

#[cfg(unix)]
mod with_fake_mongod {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn fake_mongod(script: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("mongod");
        std::fs::write(
            &p,
            format!(
                "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo 'db version v6.0.4'; exit 0; }}\n{script}\n"
            ),
        )
        .unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        (dir, p)
    }

    fn opts(bin: std::path::PathBuf) -> Options {
        Options::default()
            .mongod_bin(bin)
            .log_level(LogLevel::Silent)
            .startup_timeout(Duration::from_secs(3))
    }

    #[cfg(feature = "tokio")]
    mod with_tokio_feature {
        use super::*;
        use std::sync::atomic::{AtomicU32, Ordering};

        // mongod becomes ready after 1 s; meanwhile a ticker task must keep
        // running on the same runtime, proving start_async does not block it.
        async fn start_does_not_block_runtime() {
            let (_d, bin) =
                fake_mongod("sleep 1; echo 'waiting for connections on port 4545'; exec sleep 30");
            let ticks = Arc::new(AtomicU32::new(0));
            let t = ticks.clone();
            let ticker = tokio::spawn(async move {
                loop {
                    t.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            });
            let server = opts(bin).start_async().await.unwrap();
            ticker.abort();
            assert_eq!(server.port(), 4545);
            assert!(
                ticks.load(Ordering::SeqCst) >= 5,
                "runtime was blocked: {} ticks",
                ticks.load(Ordering::SeqCst)
            );
        }

        #[tokio::test(flavor = "current_thread")]
        async fn start_async_on_current_thread_runtime() {
            start_does_not_block_runtime().await;
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
        async fn start_async_on_multi_thread_runtime() {
            // The test body runs on the `block_on` thread, not on the worker:
            // spawn it so that it shares the only worker with the ticker.
            tokio::spawn(start_does_not_block_runtime()).await.unwrap();
        }

        #[tokio::test(flavor = "current_thread")]
        async fn start_async_reports_errors() {
            let (_d, bin) = fake_mongod("echo 'addr already in use'; exec sleep 30");
            let err = memongo::start_with_options_async(opts(bin))
                .await
                .unwrap_err();
            assert!(matches!(err, Error::Startup(_)), "{err}");
        }

        #[tokio::test(flavor = "current_thread")]
        async fn start_async_without_any_source_fails() {
            if std::env::var_os("MEMONGO_MONGOD_BIN").is_some()
                || std::env::var_os("MEMONGO_DOWNLOAD_URL").is_some()
            {
                return;
            }
            let err = Options::default().start_async().await.unwrap_err();
            assert!(matches!(err, Error::MissingVersion), "{err}");
        }

        // The startup thread has already sent the Server, but the caller's
        // future is dropped before receiving it: the Server must be stopped
        // off the caller's thread, since stopping blocks.
        #[test]
        fn cancelled_after_send_stops_off_thread() {
            use std::future::Future;
            use std::sync::Condvar;
            use std::task::{Context, Wake, Waker};

            // Records when the future is woken, i.e. when the result is sent.
            #[derive(Default)]
            struct Woken(Mutex<bool>, Condvar);
            impl Wake for Woken {
                fn wake(self: Arc<Self>) {
                    *self.0.lock().unwrap() = true;
                    self.1.notify_all();
                }
            }

            let dir = tempfile::tempdir().unwrap();
            let gate = dir.path().join("gate");
            // mongod only reports it is ready once the test opens the gate.
            let (_d, bin) = fake_mongod(&format!(
                "while [ ! -e {} ]; do sleep 0.05; done\n\
                 echo 'waiting for connections on port 4747'; exec sleep 30",
                gate.display()
            ));
            let stop_threads = Arc::new(Mutex::new(Vec::<String>::new()));
            let sink = stop_threads.clone();
            let mut o = opts(bin);
            o.logger = Some(Logger::with_sink(LogLevel::Debug, move |l| {
                if l.contains("Stopping mongod") {
                    let name = std::thread::current().name().unwrap_or("?").to_string();
                    sink.lock().unwrap().push(name);
                }
            }));

            let woken = Arc::new(Woken::default());
            let waker = Waker::from(woken.clone());
            let mut fut = Box::pin(o.start_async());
            // Startup cannot complete before the gate opens: always pending.
            assert!(
                fut.as_mut()
                    .poll(&mut Context::from_waker(&waker))
                    .is_pending()
            );
            std::fs::write(&gate, "").unwrap();

            // Wait until the result has been sent, without receiving it.
            let (sent, _) = woken
                .1
                .wait_timeout_while(woken.0.lock().unwrap(), Duration::from_secs(10), |w| !*w)
                .unwrap();
            assert!(*sent, "startup did not complete");
            drop(sent);
            drop(fut);

            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while stop_threads.lock().unwrap().is_empty() && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(20));
            }
            assert_eq!(*stop_threads.lock().unwrap(), ["memongo-cleanup"]);
        }

        #[tokio::test(flavor = "current_thread")]
        async fn dropped_start_future_still_cleans_up() {
            let dir = tempfile::tempdir().unwrap();
            let pid_file = dir.path().join("pid");
            let (_d, bin) = fake_mongod(&format!(
                "echo $$ > {}; sleep 1; echo 'waiting for connections on port 4646'; exec sleep 30",
                pid_file.display()
            ));
            let fut = opts(bin).start_async();
            // Cancel the start while mongod is still starting up.
            assert!(
                tokio::time::timeout(Duration::from_millis(300), fut)
                    .await
                    .is_err()
            );
            let pid = std::fs::read_to_string(&pid_file).unwrap();
            let alive = || {
                std::process::Command::new("kill")
                    .args(["-0", pid.trim()])
                    .status()
                    .unwrap()
                    .success()
            };
            // Startup finishes in the background, then the Server is dropped.
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            while alive() && std::time::Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(100));
            }
            assert!(!alive(), "mongod {} still running", pid.trim());
        }
    }

    #[test]
    fn server_exposes_port_and_uris() {
        let (_d, bin) = fake_mongod("echo 'waiting for connections on port 4343'; exec sleep 30");
        let mut server = opts(bin).start().unwrap();
        assert_eq!(server.port(), 4343);
        assert_eq!(server.uri(), "mongodb://localhost:4343");
        let uri = server.uri_with_random_db();
        let db = uri.strip_prefix("mongodb://localhost:4343/").unwrap();
        assert_eq!(db.len(), DB_NAME_LEN);
        server.stop();
        server.stop();
    }

    #[test]
    fn custom_logger_receives_messages() {
        let (_d, bin) = fake_mongod("echo 'waiting for connections on port 4344'; exec sleep 30");
        let lines = Arc::new(Mutex::new(Vec::<String>::new()));
        let sink = lines.clone();
        let mut o = opts(bin);
        o.log_level = LogLevel::Debug;
        o.logger = Some(Logger::with_sink(LogLevel::Debug, move |l| {
            sink.lock().unwrap().push(l.into())
        }));
        let _server = memongo::start_with_options(o).unwrap();
        assert!(!lines.lock().unwrap().is_empty());
    }

    #[test]
    fn startup_failure_is_reported() {
        let (_d, bin) = fake_mongod("echo 'addr already in use'; exec sleep 30");
        let err = memongo::start_with_options(opts(bin)).unwrap_err();
        assert!(matches!(err, Error::Startup(_)), "{err}");
    }

    #[test]
    fn startup_timeout_is_reported() {
        let (_d, bin) = fake_mongod("exec sleep 30");
        let mut o = opts(bin);
        o.startup_timeout = Duration::from_millis(500);
        assert!(matches!(
            memongo::start_with_options(o),
            Err(Error::StartupTimeout)
        ));
    }
}

/// Needs a real mongod: runs only with `MEMONGO_MONGOD_BIN` set.
#[test]
fn root_user_can_run_privileged_commands() {
    let Some(bin) = std::env::var_os("MEMONGO_MONGOD_BIN") else {
        return;
    };
    for replica_set in [false, true] {
        let server = Options::default()
            .mongod_bin(bin.clone())
            .log_level(LogLevel::Silent)
            .replica_set(replica_set)
            .root_user("root", "p%40ss@/w:rd")
            .extra_args(["--setParameter", "enableTestCommands=1"])
            .start()
            .unwrap();
        assert_eq!(server.credentials(), Some(("root", "p%40ss@/w:rd")));

        let anonymous = mongodb::sync::Client::with_uri_str(server.uri()).unwrap();
        assert!(anonymous.list_database_names().run().is_err());

        let client = mongodb::sync::Client::with_uri_str(server.uri_with_credentials()).unwrap();
        let admin = client.database("admin");
        admin
            .run_command(mongodb::bson::doc! { "listDatabases": 1 })
            .run()
            .unwrap();
        let reply = admin
            .run_command(mongodb::bson::doc! { "getParameter": 1, "enableTestCommands": 1 })
            .run()
            .unwrap();
        assert_eq!(reply.get_bool("enableTestCommands"), Ok(true));
    }
}
