use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

use crate::error::{Error, Result};
use crate::mongobin::{self, catalog};
use crate::process::exe;

/// Configuration options for a launched MongoDB binary.
///
/// Build it with [`Options::new`] (or [`Options::default`]) and the builder
/// methods, then call [`Options::start`]:
///
/// ```no_run
/// use std::time::Duration;
///
/// let server = memongo::Options::new("8.0.4")
///     .replica_set(true)
///     .startup_timeout(Duration::from_secs(30))
///     .start()?;
/// # Ok::<(), memongo::Error>(())
/// ```
///
/// The fields are public so they can be inspected or assigned, but the struct
/// is `#[non_exhaustive]`: new options can be added without breaking your
/// code, so it cannot be built with a struct literal.
///
/// ```compile_fail,E0639
/// let opts = memongo::Options { port: 27017, ..Default::default() };
/// ```
#[derive(Clone, Default)]
#[non_exhaustive]
#[must_use = "Options do nothing until passed to `start` or `start_with_options`"]
pub struct Options {
    /// Run as a single-node replica set (`rs0`) instead of standalone; needed
    /// for transactions and change streams. [`crate::start_with_options`]
    /// returns once the node is a writable primary.
    pub replica_set: bool,

    /// Members of the replica set, up to 7 (mongod's voting limit); 0 and 1
    /// mean a single node. With [`shards`](Self::shards), the members of each
    /// shard. Startup returns once there is a primary and every other member
    /// is a secondary.
    pub replica_set_members: u32,

    /// Run a sharded cluster with this many shards (each a replica set of
    /// [`replica_set_members`](Self::replica_set_members)), a config server
    /// and a `mongos`, which clients connect to; 0 means no sharding.
    /// [`auth`](Self::auth) needs [`root_user`](Self::root_user) then, and
    /// `mongos` must be next to [`mongod_bin`](Self::mongod_bin), if given.
    /// [`extra_args`](Self::extra_args) and
    /// [`storage_engine`](Self::storage_engine) apply to the shards only.
    pub shards: u32,

    /// Port to run MongoDB on. 0 means a random (OS-assigned) free port, or
    /// `MEMONGO_MONGOD_PORT` if set.
    pub port: u16,

    /// Cache for downloaded mongod binaries. Defaults to the system cache
    /// location (`MEMONGO_CACHE_PATH`, `$XDG_CACHE_HOME/memongo`, ...).
    pub cache_path: Option<PathBuf>,

    /// If not zero, starting a server also removes the cached binaries unused
    /// for this long, as [`mongobin::cache::prune`] does (also
    /// `MEMONGO_CACHE_MAX_AGE_DAYS`, in days). Nothing is removed by default,
    /// nor when a local binary is used.
    pub prune_unused_after: Duration,

    /// Version of MongoDB to download if `download_url` and `mongod_bin` are
    /// not given: an exact release (`"8.0.4"`), a series (`"8.0"`, `"8"`) or
    /// `"latest"`, which resolve to the newest release with a build for this
    /// system (see the [crate docs](crate#versions)). It also selects the
    /// storage engine; when empty, or partial with a local binary, it is
    /// detected by running `mongod --version`.
    pub mongo_version: String,

    /// If given, mongod is downloaded from this URL instead of the
    /// auto-detected one (also `MEMONGO_DOWNLOAD_URL`).
    pub download_url: Option<String>,

    /// Base URL replacing `https://fastdl.mongodb.org` in auto-detected
    /// download URLs (also `MEMONGO_DOWNLOAD_MIRROR`), e.g. an Artifactory or
    /// Nexus proxy: the platform path (`/linux/mongodb-linux-...tgz`) is
    /// appended to it, and the `.sha256` checksum is looked up there too.
    /// Ignored when `download_url`, `MEMONGO_DOWNLOAD_URL` or a local binary
    /// is used.
    ///
    /// Partial versions (`"8.0"`, `"latest"`) pick the newest release that is
    /// cached or that the mirror serves. They still need MongoDB's catalog at
    /// `downloads.mongodb.org`; use an exact version where it is blocked.
    ///
    /// Downloads also honour the standard `HTTPS_PROXY`, `HTTP_PROXY` and
    /// `NO_PROXY` variables.
    pub download_mirror: Option<String>,

    /// If given, this binary is run instead of downloading one (also
    /// `MEMONGO_MONGOD_BIN`).
    pub mongod_bin: Option<PathBuf>,

    /// How long to wait for mongod to become ready, excluding download time.
    /// It covers detecting the version (when `mongo_version` is empty),
    /// starting mongod (including port collision retries) and, with
    /// replica set and electing a
    /// primary. Zero means the default of 10 seconds, or 60 with several
    /// replica set members or shards.
    pub startup_timeout: Duration,

    /// Maximum time to download the mongod tarball. The download also fails
    /// if the server sends no data for a minute. Zero means the default of
    /// 10 minutes ([`mongobin::DEFAULT_DOWNLOAD_TIMEOUT`]).
    pub download_timeout: Duration,

    /// How long [`Server::stop`](crate::Server::stop) waits for mongod to
    /// exit after `SIGTERM` before sending `SIGKILL`. Zero means the default
    /// of 5 seconds. Dropping the server waits 500 ms at most, or less if this
    /// is shorter. The watcher process, which stops mongod if this process
    /// exits without doing so (e.g. a shared server), waits this long too.
    pub shutdown_timeout: Duration,

    /// How long replica set members wait without hearing from the primary
    /// before electing a new one (`electionTimeoutMillis`; heartbeats are
    /// sent four times as often). Only used with several members; zero means
    /// the default of 2 seconds, instead of mongod's 10. Raise it on slow
    /// machines that see spurious elections, keeping it well under
    /// [`startup_timeout`](Self::startup_timeout): the first election can
    /// take this long.
    pub election_timeout: Duration,

    /// Pass `--auth` to mongod.
    pub auth: bool,

    /// Extra command-line arguments appended to mongod's, e.g.
    /// `["--setParameter", "enableTestCommands=1", "--notablescan"]`.
    ///
    /// memongo manages `--dbpath`, `--port`, `--storageEngine`, `--bind_ip`
    /// and, depending on the other options, `--replSet`, `--auth` and
    /// `--keyFile`. Repeating one of them here is passed through as is and
    /// usually makes mongod refuse to start; use
    /// [`storage_engine`](Self::storage_engine), [`port`](Self::port),
    /// [`auth`](Self::auth) and [`replica_set`](Self::replica_set) instead.
    pub extra_args: Vec<String>,

    /// Storage engine to force (`"wiredTiger"`, `"ephemeralForTest"`, ...).
    /// By default it is chosen from the MongoDB version and `replica_set`.
    pub storage_engine: Option<String>,

    /// Credentials `(username, password)` of a root user created right after
    /// startup. Implies [`auth`](Self::auth). Read them back with
    /// [`Server::credentials`](crate::Server::credentials) or connect with
    /// [`Server::uri_with_credentials`](crate::Server::uri_with_credentials).
    pub root_user: Option<(String, String)>,
    /// Directory of test data loaded before the server is returned, laid out
    /// as `<database>/<collection>.json` (or `.bson`); see
    /// [`Server::load_fixtures`](crate::Server::load_fixtures) for the file
    /// formats. A relative path is resolved against the current directory
    /// (the package root under `cargo test`). Loading does not count towards
    /// `startup_timeout`. With [`auth`](Self::auth), it needs
    /// [`root_user`](Self::root_user).
    pub fixtures: Option<PathBuf>,
}

/// Like the derived one, but without the root password: options are logged.
impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Destructured so that a new field cannot be forgotten here.
        let Options {
            replica_set,
            replica_set_members,
            shards,
            port,
            cache_path,
            prune_unused_after,
            mongo_version,
            download_url,
            download_mirror,
            mongod_bin,
            startup_timeout,
            download_timeout,
            shutdown_timeout,
            election_timeout,
            auth,
            extra_args,
            storage_engine,
            root_user,
            fixtures,
        } = self;
        f.debug_struct("Options")
            .field("replica_set", replica_set)
            .field("replica_set_members", replica_set_members)
            .field("shards", shards)
            .field("port", port)
            .field("cache_path", cache_path)
            .field("prune_unused_after", prune_unused_after)
            .field("mongo_version", mongo_version)
            .field("download_url", download_url)
            .field("download_mirror", download_mirror)
            .field("mongod_bin", mongod_bin)
            .field("startup_timeout", startup_timeout)
            .field("download_timeout", download_timeout)
            .field("shutdown_timeout", shutdown_timeout)
            .field("election_timeout", election_timeout)
            .field("auth", auth)
            .field("extra_args", extra_args)
            .field("storage_engine", storage_engine)
            .field("fixtures", fixtures)
            .field(
                "root_user",
                &root_user.as_ref().map(|(user, _)| (user, Redacted)),
            )
            .finish()
    }
}

/// Stands for a secret in `Debug` output.
pub(crate) struct Redacted;

impl fmt::Debug for Redacted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("<redacted>")
    }
}

/// Whether [`Options::resolve`] resolves partial versions, which may need
/// network access.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Versions {
    Resolve,
    Keep,
}

const DEFAULT_STARTUP_TIMEOUT: Duration = Duration::from_secs(10);
/// For several processes, which also have to elect primaries.
const DEFAULT_CLUSTER_STARTUP_TIMEOUT: Duration = Duration::from_secs(60);
const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
/// mongod's own default, 10 seconds, is meant for real networks.
const DEFAULT_ELECTION_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

impl Options {
    /// Options for MongoDB `version` (e.g. `"8.0.4"`); everything else uses
    /// its default. Equivalent to `Options::default().mongo_version(version)`.
    pub fn new(version: impl Into<String>) -> Self {
        Self::default().mongo_version(version)
    }

    /// Starts a server with these options. Same as
    /// [`start_with_options`](crate::start_with_options).
    pub fn start(self) -> Result<crate::Server> {
        crate::start_with_options(self)
    }

    /// Returns a server with these options shared by every caller in this
    /// process, starting it on first use. Same as
    /// [`shared_with_options`](crate::shared_with_options).
    ///
    /// ```no_run
    /// let server = memongo::Options::new("8.0.4").replica_set(true).start_shared()?;
    /// # Ok::<(), memongo::Error>(())
    /// ```
    pub fn start_shared(self) -> Result<&'static crate::Server> {
        crate::shared_with_options(self)
    }

    /// Async version of [`Options::start_shared`]. Same as
    /// [`shared_with_options_async`](crate::shared_with_options_async).
    #[cfg(feature = "tokio")]
    #[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
    pub async fn start_shared_async(self) -> Result<&'static crate::Server> {
        crate::shared_with_options_async(self).await
    }

    /// Async version of [`Options::start`]. Same as
    /// [`start_with_options_async`](crate::start_with_options_async).
    ///
    /// ```no_run
    /// # async fn f() -> memongo::Result<()> {
    /// let server = memongo::Options::new("8.0.4").replica_set(true).start_async().await?;
    /// # Ok(())
    /// # }
    /// ```
    #[cfg(feature = "tokio")]
    #[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
    pub async fn start_async(self) -> Result<crate::Server> {
        crate::start_with_options_async(self).await
    }

    /// Sets [`mongo_version`](Self::mongo_version).
    pub fn mongo_version(mut self, version: impl Into<String>) -> Self {
        self.mongo_version = version.into();
        self
    }

    /// Sets [`replica_set`](Self::replica_set).
    pub fn replica_set(mut self, enabled: bool) -> Self {
        self.replica_set = enabled;
        self
    }

    /// Sets [`replica_set_members`](Self::replica_set_members) and enables
    /// [`replica_set`](Self::replica_set).
    pub fn replica_set_members(mut self, members: u32) -> Self {
        self.replica_set_members = members;
        self.replica_set = true;
        self
    }

    /// Sets [`shards`](Self::shards).
    pub fn sharded(mut self, shards: u32) -> Self {
        self.shards = shards;
        self
    }

    /// Sets [`port`](Self::port).
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Sets [`cache_path`](Self::cache_path).
    pub fn cache_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.cache_path = Some(path.into());
        self
    }

    /// Sets [`prune_unused_after`](Self::prune_unused_after).
    pub fn prune_unused_after(mut self, age: Duration) -> Self {
        self.prune_unused_after = age;
        self
    }

    /// Sets [`download_url`](Self::download_url).
    pub fn download_url(mut self, url: impl Into<String>) -> Self {
        self.download_url = Some(url.into());
        self
    }

    /// Sets [`download_mirror`](Self::download_mirror).
    pub fn download_mirror(mut self, base_url: impl Into<String>) -> Self {
        self.download_mirror = Some(base_url.into());
        self
    }

    /// Sets [`mongod_bin`](Self::mongod_bin).
    pub fn mongod_bin(mut self, path: impl Into<PathBuf>) -> Self {
        self.mongod_bin = Some(path.into());
        self
    }

    /// Sets [`startup_timeout`](Self::startup_timeout).
    pub fn startup_timeout(mut self, timeout: Duration) -> Self {
        self.startup_timeout = timeout;
        self
    }

    /// Sets [`download_timeout`](Self::download_timeout).
    pub fn download_timeout(mut self, timeout: Duration) -> Self {
        self.download_timeout = timeout;
        self
    }

    /// Sets [`election_timeout`](Self::election_timeout).
    pub fn election_timeout(mut self, timeout: Duration) -> Self {
        self.election_timeout = timeout;
        self
    }

    /// Sets [`shutdown_timeout`](Self::shutdown_timeout).
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }

    /// Sets [`auth`](Self::auth).
    pub fn auth(mut self, enabled: bool) -> Self {
        self.auth = enabled;
        self
    }

    /// Sets [`extra_args`](Self::extra_args), replacing any previous ones.
    pub fn extra_args<I, S>(mut self, args: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.extra_args = args.into_iter().map(Into::into).collect();
        self
    }

    /// Sets [`storage_engine`](Self::storage_engine).
    pub fn storage_engine(mut self, engine: impl Into<String>) -> Self {
        self.storage_engine = Some(engine.into());
        self
    }

    /// Sets [`root_user`](Self::root_user) and enables [`auth`](Self::auth).
    pub fn root_user(mut self, username: impl Into<String>, password: impl Into<String>) -> Self {
        self.root_user = Some((username.into(), password.into()));
        self.auth = true;
        self
    }

    /// Sets [`fixtures`](Self::fixtures).
    pub fn fixtures(mut self, dir: impl Into<PathBuf>) -> Self {
        self.fixtures = Some(dir.into());
        self
    }

    /// Resolves environment variables and defaults. Returns whether the port
    /// was picked automatically (and may therefore be retried on collision).
    pub(crate) fn fill_defaults(&mut self) -> Result<bool> {
        if self.startup_timeout.is_zero() {
            self.startup_timeout = if self.members() > 1 || self.shards > 0 {
                DEFAULT_CLUSTER_STARTUP_TIMEOUT
            } else {
                DEFAULT_STARTUP_TIMEOUT
            };
        }
        if self.download_timeout.is_zero() {
            self.download_timeout = mongobin::DEFAULT_DOWNLOAD_TIMEOUT;
        }
        if self.shutdown_timeout.is_zero() {
            self.shutdown_timeout = DEFAULT_SHUTDOWN_TIMEOUT;
        }
        self.resolve(&env, Versions::Resolve)?;
        self.resolve_pruning(&env)?;
        let auto_port = self.port == 0;
        if auto_port {
            self.port = get_free_port().map_err(Error::FreePort)?;
        }
        Ok(auto_port)
    }

    /// Resolves where mongod comes from (binary, download URL and cache, from
    /// the options, the environment or the defaults) and the port from
    /// `MEMONGO_MONGOD_PORT`. Port 0 stays 0 ("any free port"). `env` looks up
    /// environment variables; it is a parameter so that tests can fake it.
    ///
    /// When mongod is downloaded, a partial `mongo_version` (`"8.0"`, `"9"`,
    /// `"latest"`) is resolved to an exact release, unless `versions` is
    /// [`Versions::Keep`]; the download URL is then left unset.
    pub(crate) fn resolve(
        &mut self,
        env: &dyn Fn(&str) -> Option<String>,
        versions: Versions,
    ) -> Result<()> {
        if self.mongod_bin.is_none() {
            self.mongod_bin = env("MEMONGO_MONGOD_BIN").map(PathBuf::from);
        }
        if self.mongod_bin.is_none() {
            // No local binary: we need a cache path and a download URL.
            if self.cache_path.is_none() {
                self.cache_path = Some(default_cache_path(env));
            }

            self.download_mirror = self
                .download_mirror
                .take()
                .filter(|m| !m.is_empty())
                .or_else(|| env("MEMONGO_DOWNLOAD_MIRROR"));

            self.download_url = match self.download_url.take().filter(|u| !u.is_empty()) {
                Some(url) => Some(url),
                None => match env("MEMONGO_DOWNLOAD_URL") {
                    Some(url) => Some(url),
                    None if self.mongo_version.is_empty() => return Err(Error::MissingVersion),
                    None if !catalog::is_exact(&self.mongo_version) => match versions {
                        Versions::Keep => None,
                        Versions::Resolve => {
                            let cache = self.cache_path.as_deref().expect("set above");
                            let timeout = match self.download_timeout {
                                t if t.is_zero() => mongobin::DEFAULT_DOWNLOAD_TIMEOUT,
                                t => t,
                            };
                            self.mongo_version = catalog::resolve_version(
                                &self.mongo_version,
                                cache,
                                timeout,
                                self.download_mirror.as_deref(),
                            )?;
                            Some(derived_download_url(
                                &self.mongo_version,
                                self.download_mirror.as_deref(),
                            )?)
                        }
                    },
                    None => Some(derived_download_url(
                        &self.mongo_version,
                        self.download_mirror.as_deref(),
                    )?),
                },
            };
        }

        if self.port == 0
            && let Some(p) = env("MEMONGO_MONGOD_PORT")
        {
            self.port = p
                .parse()
                .map_err(|e: std::num::ParseIntError| Error::InvalidPortEnv(e.to_string()))?;
        }
        Ok(())
    }

    /// The mongod to run and, for a sharded cluster, the mongos next to it.
    /// Cached ones come with a file keeping [`mongobin::cache::prune`] away
    /// while open.
    pub(crate) fn get_or_download_bin_paths(
        &self,
    ) -> Result<(PathBuf, Option<PathBuf>, Option<File>)> {
        let sharded = self.shards > 0;
        if let Some(mongod) = &self.mongod_bin {
            let mongos = sharded.then(|| mongod.with_file_name(exe("mongos")));
            if let Some(mongos) = mongos.as_ref().filter(|m| !m.exists()) {
                return Err(Error::Sharding(format!(
                    "a sharded cluster needs mongos next to mongod_bin, but {} does not exist",
                    mongos.display()
                )));
            }
            return Ok((mongod.clone(), mongos, None));
        }
        let cache = self.cache_path.as_deref().expect("filled by fill_defaults");
        let url = self
            .download_url
            .as_deref()
            .expect("filled by fill_defaults");
        let (mongod, mongos_name) = (exe("mongod"), exe("mongos"));
        let mut names: Vec<&str> = vec![&mongod];
        if sharded {
            names.push(&mongos_name);
        }
        let (dir, in_use) =
            mongobin::get_or_download_binaries(url, cache, self.download_timeout, &names)?;
        let mongos = sharded.then(|| dir.join(&mongos_name));
        Ok((dir.join(&mongod), mongos, in_use))
    }

    /// Falls back to `MEMONGO_CACHE_MAX_AGE_DAYS` for
    /// [`prune_unused_after`](Self::prune_unused_after).
    fn resolve_pruning(&mut self, env: &dyn Fn(&str) -> Option<String>) -> Result<()> {
        if self.prune_unused_after.is_zero()
            && let Some(days) = env("MEMONGO_CACHE_MAX_AGE_DAYS")
        {
            let days: u64 = days.parse().map_err(|e| {
                Error::Cache(format!("error parsing MEMONGO_CACHE_MAX_AGE_DAYS: {e}"))
            })?;
            self.prune_unused_after = Duration::from_secs(days.saturating_mul(24 * 60 * 60));
        }
        Ok(())
    }

    /// [`election_timeout`](Self::election_timeout) with its default applied.
    pub(crate) fn effective_election_timeout(&self) -> Duration {
        if self.election_timeout.is_zero() {
            DEFAULT_ELECTION_TIMEOUT
        } else {
            self.election_timeout
        }
    }

    /// The members of each replica set.
    pub(crate) fn members(&self) -> u32 {
        if self.replica_set || self.shards > 0 {
            self.replica_set_members.max(1)
        } else {
            1
        }
    }
}

pub(crate) fn default_cache_path(env: &dyn Fn(&str) -> Option<String>) -> PathBuf {
    if let Some(p) = env("MEMONGO_CACHE_PATH") {
        return p.into();
    }
    if let Some(x) = env("XDG_CACHE_HOME") {
        return PathBuf::from(x).join("memongo");
    }
    let home = PathBuf::from(env("HOME").unwrap_or_default());
    match std::env::consts::OS {
        "macos" => home.join("Library").join("Caches").join("memongo"),
        "windows" => env("LOCALAPPDATA")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                let profile = PathBuf::from(env("USERPROFILE").unwrap_or_default());
                profile.join("AppData").join("Local")
            })
            .join("memongo"),
        _ => home.join(".cache").join("memongo"),
    }
}

/// The download URL for `version` on this host, on `mirror` if given.
/// Deriving it reads `/etc/os-release`, which does not change while the
/// process runs, and shared-server lookups resolve it on every call, so the
/// upstream URL is cached.
fn derived_download_url(version: &str, mirror: Option<&str>) -> Result<String> {
    static CACHE: LazyLock<Mutex<HashMap<String, String>>> = LazyLock::new(Default::default);
    if let Some(url) = CACHE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(version)
    {
        return Ok(mongobin::mirrored(url.clone(), mirror));
    }
    let url = mongobin::make_download_spec(version)?.download_url();
    CACHE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(version.to_string(), url.clone());
    Ok(mongobin::mirrored(url, mirror))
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
        let mut o = Options::default().mongod_bin("/bin/true");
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
        let mut o = Options::default()
            .download_url("https://example.com/x.tgz")
            .cache_path("/tmp/cache")
            .port(1234);
        if std::env::var_os("MEMONGO_MONGOD_BIN").is_none() {
            o.fill_defaults().unwrap();
            assert_eq!(o.port, 1234);
            assert_eq!(o.download_url.as_deref(), Some("https://example.com/x.tgz"));
        }
    }

    #[test]
    fn builder_sets_every_field() {
        let o = Options::new("8.0.4")
            .replica_set(true)
            .port(4321)
            .cache_path("/tmp/c")
            .download_url("https://example.com/m.tgz")
            .mongod_bin("/usr/bin/mongod")
            .startup_timeout(Duration::from_secs(5))
            .download_timeout(Duration::from_secs(50))
            .auth(true)
            .extra_args(["--notablescan"])
            .storage_engine("wiredTiger")
            .root_user("admin", "pw");
        assert_eq!(o.extra_args, ["--notablescan"]);
        assert_eq!(o.storage_engine.as_deref(), Some("wiredTiger"));
        assert_eq!(o.root_user, Some(("admin".into(), "pw".into())));
        assert_eq!(o.mongo_version, "8.0.4");
        assert!(o.replica_set);
        assert_eq!(o.port, 4321);
        assert_eq!(o.cache_path.as_deref(), Some("/tmp/c".as_ref()));
        assert_eq!(o.download_url.as_deref(), Some("https://example.com/m.tgz"));
        assert_eq!(o.mongod_bin.as_deref(), Some("/usr/bin/mongod".as_ref()));
        assert_eq!(o.startup_timeout, Duration::from_secs(5));
        assert_eq!(o.download_timeout, Duration::from_secs(50));
        assert!(o.auth);
    }

    #[test]
    fn debug_redacts_the_root_password() {
        let out = format!("{:?}", Options::new("8.0.4").root_user("admin", "s3cr3t"));
        assert!(out.contains("admin") && out.contains("<redacted>"), "{out}");
        assert!(!out.contains("s3cr3t"), "{out}");
    }

    #[test]
    fn new_only_sets_version() {
        let o = Options::new("7.0.14");
        assert_eq!(o.mongo_version, "7.0.14");
        assert!(!o.replica_set && !o.auth);
        assert_eq!(o.port, 0);
        assert!(o.download_url.is_none() && o.mongod_bin.is_none());
    }

    #[test]
    fn empty_download_url_counts_as_unset() {
        if std::env::var_os("MEMONGO_MONGOD_BIN").is_some()
            || std::env::var_os("MEMONGO_DOWNLOAD_URL").is_some()
        {
            return;
        }
        let mut o = Options::default().download_url("").cache_path("/tmp/cache");
        assert!(matches!(o.fill_defaults(), Err(Error::MissingVersion)));
    }

    #[test]
    fn cache_max_age_comes_from_the_variable_unless_set() {
        let resolve = |mut o: Options, days: &str| {
            o.resolve_pruning(&|name| (name == "MEMONGO_CACHE_MAX_AGE_DAYS").then(|| days.into()))
                .map(|()| o.prune_unused_after)
        };
        let day = Duration::from_secs(24 * 60 * 60);
        assert_eq!(resolve(Options::default(), "30").unwrap(), day * 30);
        let set = Options::default().prune_unused_after(day);
        assert_eq!(resolve(set, "30").unwrap(), day);
        let err = resolve(Options::default(), "a month").unwrap_err();
        assert!(matches!(err, Error::Cache(_)), "{err}");
    }

    #[test]
    fn mirror_applies_to_derived_urls_only() {
        let url = |o: Options, vars: &[(&str, &str)]| {
            let mut o = o.cache_path("/tmp/c");
            let env = |name: &str| {
                vars.iter()
                    .find(|(k, _)| *k == name)
                    .map(|(_, v)| v.to_string())
            };
            o.resolve(&env, Versions::Resolve).unwrap();
            o.download_url.unwrap()
        };
        let upstream = url(Options::new("8.0.4"), &[]);
        let path = upstream.strip_prefix("https://fastdl.mongodb.org").unwrap();
        let env_mirror = [("MEMONGO_DOWNLOAD_MIRROR", "https://env.example/m")];
        assert_eq!(
            url(Options::new("8.0.4"), &env_mirror),
            format!("https://env.example/m{path}")
        );
        // The option wins over the variable.
        let option = Options::new("8.0.4").download_mirror("https://opt.example");
        assert_eq!(
            url(option.clone(), &env_mirror),
            format!("https://opt.example{path}")
        );
        let explicit = "https://example.com/x.tgz";
        assert_eq!(
            url(option.clone().download_url(explicit), &env_mirror),
            explicit
        );
        assert_eq!(url(option, &[("MEMONGO_DOWNLOAD_URL", explicit)]), explicit);
    }

    #[test]
    fn free_port_is_nonzero() {
        assert_ne!(get_free_port().unwrap(), 0);
    }
}
