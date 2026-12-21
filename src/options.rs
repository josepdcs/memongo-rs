use std::net::TcpListener;
use std::path::PathBuf;
use std::time::Duration;

use crate::error::{Error, Result};
use crate::logger::{LogLevel, Logger};
use crate::mongobin;

/// Configuration options for a launched MongoDB binary.
///
/// ```no_run
/// use std::time::Duration;
///
/// let server = memongo::start_with_options(memongo::Options {
///     mongo_version: "8.0.4".into(),
///     should_use_replica: true,
///     startup_timeout: Duration::from_secs(30),
///     ..Default::default()
/// })?;
/// # Ok::<(), memongo::Error>(())
/// ```
#[derive(Debug, Clone, Default)]
pub struct Options {
    /// Run as a single-node replica set (`rs0`) instead of standalone; needed
    /// for transactions and change streams. [`crate::start_with_options`]
    /// returns once the node is a writable primary.
    pub should_use_replica: bool,

    /// Port to run MongoDB on. 0 means a random (OS-assigned) free port, or
    /// `MEMONGO_MONGOD_PORT` if set.
    pub port: u16,

    /// Cache for downloaded mongod binaries. Defaults to the system cache
    /// location (`MEMONGO_CACHE_PATH`, `$XDG_CACHE_HOME/memongo`, ...).
    pub cache_path: Option<PathBuf>,

    /// Version of MongoDB to download (e.g. `"8.0.4"`) if `download_url` and
    /// `mongod_bin` are not given. It also selects the storage engine; when
    /// empty, it is detected by running `mongod --version`.
    pub mongo_version: String,

    /// If given, mongod is downloaded from this URL instead of the
    /// auto-detected one (also `MEMONGO_DOWNLOAD_URL`).
    pub download_url: String,

    /// If given, this binary is run instead of downloading one (also
    /// `MEMONGO_MONGOD_BIN`).
    pub mongod_bin: Option<PathBuf>,

    /// Logger for messages. Defaults to printing to stdout at `log_level`.
    pub logger: Option<Logger>,

    /// Level to log at. Defaults to [`LogLevel::Info`].
    pub log_level: LogLevel,

    /// How long to wait for mongod to become ready, excluding download time.
    /// It covers detecting the version (when `mongo_version` is empty),
    /// starting mongod (including port collision retries) and, with
    /// `should_use_replica`, initiating the replica set and electing a
    /// primary. Zero means the default of 10 seconds.
    pub startup_timeout: Duration,

    /// Maximum time to download the mongod tarball. The download also fails
    /// if the server sends no data for a minute. Zero means the default of
    /// 10 minutes ([`mongobin::DEFAULT_DOWNLOAD_TIMEOUT`]).
    pub download_timeout: Duration,

    /// Pass `--auth` to mongod.
    pub auth: bool,
}

const DEFAULT_STARTUP_TIMEOUT: Duration = Duration::from_secs(10);

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

impl Options {
    /// Resolves environment variables and defaults. Returns whether the port
    /// was picked automatically (and may therefore be retried on collision).
    pub(crate) fn fill_defaults(&mut self) -> Result<bool> {
        if self.mongod_bin.is_none() {
            self.mongod_bin = env("MEMONGO_MONGOD_BIN").map(PathBuf::from);
        }
        if self.mongod_bin.is_none() {
            // No local binary: we need a cache path and a download URL.
            if self.cache_path.is_none() {
                self.cache_path = Some(default_cache_path());
            }

            if self.download_url.is_empty() {
                self.download_url = env("MEMONGO_DOWNLOAD_URL").unwrap_or_default();
            }
            if self.download_url.is_empty() {
                if self.mongo_version.is_empty() {
                    return Err(Error::MissingVersion);
                }
                self.download_url =
                    mongobin::make_download_spec(&self.mongo_version)?.download_url();
            }
        }

        if self.port == 0
            && let Some(p) = env("MEMONGO_MONGOD_PORT")
        {
            self.port = p
                .parse()
                .map_err(|e: std::num::ParseIntError| Error::InvalidPortEnv(e.to_string()))?;
        }
        let auto_port = self.port == 0;
        if auto_port {
            self.port = get_free_port().map_err(Error::FreePort)?;
        }

        if self.startup_timeout.is_zero() {
            self.startup_timeout = DEFAULT_STARTUP_TIMEOUT;
        }
        if self.download_timeout.is_zero() {
            self.download_timeout = mongobin::DEFAULT_DOWNLOAD_TIMEOUT;
        }
        Ok(auto_port)
    }

    pub(crate) fn get_logger(&self) -> Logger {
        self.logger
            .clone()
            .unwrap_or_else(|| Logger::new(self.log_level))
    }

    pub(crate) fn get_or_download_bin_path(&self) -> Result<PathBuf> {
        if let Some(bin) = &self.mongod_bin {
            return Ok(bin.clone());
        }
        let cache = self.cache_path.as_deref().expect("filled by fill_defaults");
        mongobin::get_or_download_mongod(
            &self.download_url,
            cache,
            self.download_timeout,
            &self.get_logger(),
        )
    }
}

fn default_cache_path() -> PathBuf {
    if let Some(p) = env("MEMONGO_CACHE_PATH") {
        return p.into();
    }
    if let Some(x) = env("XDG_CACHE_HOME") {
        return PathBuf::from(x).join("memongo");
    }
    let home = PathBuf::from(std::env::var("HOME").unwrap_or_default());
    if std::env::consts::OS == "macos" {
        home.join("Library").join("Caches").join("memongo")
    } else {
        home.join(".cache").join("memongo")
    }
}

pub(crate) fn get_free_port() -> std::io::Result<u16> {
    Ok(TcpListener::bind(("127.0.0.1", 0))?.local_addr()?.port())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_a_binary_source() {
        // mongod_bin set explicitly avoids env/download resolution
        let mut o = Options {
            mongod_bin: Some("/bin/true".into()),
            ..Default::default()
        };
        let auto_port = o.fill_defaults().unwrap();
        assert_ne!(o.port, 0);
        assert_eq!(
            auto_port,
            env("MEMONGO_MONGOD_PORT").is_none_or(|p| p.parse::<u16>() == Ok(0))
        );
        assert_eq!(o.startup_timeout, Duration::from_secs(10));
        assert_eq!(o.download_timeout, Duration::from_secs(600));
    }

    #[test]
    fn explicit_download_url_skips_version() {
        let mut o = Options {
            download_url: "https://example.com/x.tgz".into(),
            cache_path: Some("/tmp/cache".into()),
            port: 1234,
            ..Default::default()
        };
        if std::env::var_os("MEMONGO_MONGOD_BIN").is_none() {
            o.fill_defaults().unwrap();
            assert_eq!(o.port, 1234);
            assert_eq!(o.download_url, "https://example.com/x.tgz");
        }
    }

    #[test]
    fn free_port_is_nonzero() {
        assert_ne!(get_free_port().unwrap(), 0);
    }
}
