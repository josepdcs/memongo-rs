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
    let err = memongo::start_with_options(Options {
        download_url: "http://127.0.0.1:9/mongodb-linux-x86_64-0.0.0.tgz".into(),
        cache_path: Some(cache.path().into()),
        log_level: LogLevel::Silent,
        ..Default::default()
    });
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
        Options {
            mongod_bin: Some(bin),
            log_level: LogLevel::Silent,
            startup_timeout: Duration::from_secs(3),
            ..Default::default()
        }
    }

    #[test]
    fn server_exposes_port_and_uris() {
        let (_d, bin) = fake_mongod("echo 'waiting for connections on port 4343'; exec sleep 30");
        let mut server = memongo::start_with_options(opts(bin)).unwrap();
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
