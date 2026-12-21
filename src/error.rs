use thiserror::Error;

/// Errors returned by memongo.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum Error {
    /// Automatic download is not available for this OS, distro or
    /// architecture. Set `download_url` or `mongod_bin` instead.
    #[error("memongo does not support automatic downloading on your system: {0}")]
    UnsupportedSystem(String),

    /// The requested MongoDB version is malformed or too old.
    #[error("memongo does not support MongoDB version \"{version}\": {msg}")]
    UnsupportedMongoVersion {
        /// The version that was requested.
        version: String,
        /// Why it is not supported.
        msg: String,
    },

    /// None of `mongo_version`, `download_url` or `mongod_bin` (or their
    /// environment variables) was given.
    #[error("one of mongo_version, download_url, or mongod_bin must be given")]
    MissingVersion,

    /// `MEMONGO_MONGOD_PORT` is not a valid port number.
    #[error("error parsing MEMONGO_MONGOD_PORT: {0}")]
    InvalidPortEnv(String),

    /// No free port could be found.
    #[error("error finding a free port: {0}")]
    FreePort(std::io::Error),

    /// Downloading, verifying or extracting `mongod` failed.
    #[error("download error: {0}")]
    Download(String),

    /// `mongod` could not be started or exited during startup. The message
    /// includes mongod's last output lines.
    #[error("mongod startup failed: {0}")]
    Startup(String),

    /// `mongod` did not report it was ready within
    /// [`Options::startup_timeout`](crate::Options::startup_timeout).
    #[error("timed out waiting for mongod to start")]
    StartupTimeout,

    /// The single-node replica set could not be initiated.
    #[error("replica set error: {0}")]
    Replica(String),

    /// Any other I/O error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// `Result` alias using memongo's [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;
