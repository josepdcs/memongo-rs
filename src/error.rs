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

    /// Listing or pruning the [cache](crate::mongobin::cache) failed, or
    /// `MEMONGO_CACHE_MAX_AGE_DAYS` is not a number of days.
    #[error("cache error: {0}")]
    Cache(String),

    /// `mongod` could not be started or exited during startup. The message
    /// includes mongod's last output lines.
    #[error("mongod startup failed: {0}")]
    Startup(String),

    /// `mongod` did not report it was ready within
    /// [`Options::startup_timeout`](crate::Options::startup_timeout).
    #[error("timed out waiting for mongod to start")]
    StartupTimeout,

    /// The replica set could not be initiated.
    #[error("replica set error: {0}")]
    Replica(String),

    /// A sharded cluster ([`Options::shards`](crate::Options::shards)) could
    /// not be set up.
    #[error("sharded cluster error: {0}")]
    Sharding(String),

    /// The root user requested with
    /// [`Options::root_user`](crate::Options::root_user) could not be created.
    #[error("error creating the root user: {0}")]
    CreateUser(String),

    /// Loading [fixtures](crate::Options::fixtures) failed: the message names
    /// the file and, for malformed or rejected data, the line or document.
    #[error("error loading fixtures: {0}")]
    Fixture(String),

    /// Any other I/O error.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// `Result` alias using memongo's [`enum@Error`].
pub type Result<T> = std::result::Result<T, Error>;

impl Error {
    /// A copy of this error, to report one failure to several callers.
    /// `std::io::Error` is not `Clone`: OS errors are rebuilt from their
    /// errno, so `raw_os_error()` is preserved; other I/O errors keep their
    /// kind and message but lose their source.
    pub(crate) fn duplicate(&self) -> Error {
        let io = |e: &std::io::Error| match e.raw_os_error() {
            Some(code) => std::io::Error::from_raw_os_error(code),
            None => std::io::Error::new(e.kind(), e.to_string()),
        };
        match self {
            Error::UnsupportedSystem(m) => Error::UnsupportedSystem(m.clone()),
            Error::UnsupportedMongoVersion { version, msg } => Error::UnsupportedMongoVersion {
                version: version.clone(),
                msg: msg.clone(),
            },
            Error::MissingVersion => Error::MissingVersion,
            Error::InvalidPortEnv(m) => Error::InvalidPortEnv(m.clone()),
            Error::FreePort(e) => Error::FreePort(io(e)),
            Error::Download(m) => Error::Download(m.clone()),
            Error::Cache(m) => Error::Cache(m.clone()),
            Error::Startup(m) => Error::Startup(m.clone()),
            Error::StartupTimeout => Error::StartupTimeout,
            Error::Replica(m) => Error::Replica(m.clone()),
            Error::Sharding(m) => Error::Sharding(m.clone()),
            Error::CreateUser(m) => Error::CreateUser(m.clone()),
            Error::Fixture(m) => Error::Fixture(m.clone()),
            Error::Io(e) => Error::Io(io(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_keeps_variant_and_message() {
        let errors = [
            Error::Startup("boom".into()),
            Error::StartupTimeout,
            Error::Io(std::io::Error::new(std::io::ErrorKind::NotFound, "gone")),
            Error::UnsupportedMongoVersion {
                version: "1.0.0".into(),
                msg: "old".into(),
            },
        ];
        for e in &errors {
            let d = e.duplicate();
            assert_eq!(std::mem::discriminant(e), std::mem::discriminant(&d));
            assert_eq!(e.to_string(), d.to_string());
        }
        let Error::Io(d) = errors[2].duplicate() else {
            unreachable!()
        };
        assert_eq!(d.kind(), std::io::ErrorKind::NotFound);

        let os = Error::Io(std::io::Error::from_raw_os_error(2));
        let Error::Io(d) = os.duplicate() else {
            unreachable!()
        };
        assert_eq!(d.raw_os_error(), Some(2));
        assert_eq!(os.to_string(), Error::Io(d).to_string());
    }
}
