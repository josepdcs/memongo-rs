use thiserror::Error;

/// Errors returned by memongo.
#[derive(Debug, Error)]
pub enum Error {
    #[error("memongo does not support automatic downloading on your system: {0}")]
    UnsupportedSystem(String),

    #[error("memongo does not support MongoDB version \"{version}\": {msg}")]
    UnsupportedMongoVersion { version: String, msg: String },

    #[error("one of mongo_version, download_url, or mongod_bin must be given")]
    MissingVersion,

    #[error("error parsing MEMONGO_MONGOD_PORT: {0}")]
    InvalidPortEnv(String),

    #[error("error finding a free port: {0}")]
    FreePort(std::io::Error),

    #[error("download error: {0}")]
    Download(String),

    #[error("mongod startup failed: {0}")]
    Startup(String),

    #[error("timed out waiting for mongod to start")]
    StartupTimeout,

    #[error("replica set error: {0}")]
    Replica(String),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, Error>;
