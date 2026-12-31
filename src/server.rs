use std::collections::VecDeque;
use std::fmt;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Sender};
use std::sync::{LazyLock, Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use bson::doc;
use regex::Regex;
use tracing::field::Empty;
use tracing::{Span, debug, info, info_span, warn};

use crate::cluster::{MAX_MEMBERS, add_shards, find_primary, init_replica_set};
use crate::error::{Error, Result};
use crate::fixtures;
use crate::mongobin::cache::{self, Keep};
use crate::monitor;
use crate::options::{Options, Redacted};
use crate::process::{adopt, has_exited, terminate};
use crate::random::random_database;
use crate::trace::{MONGOD_TARGET, TARGET, with_dispatcher};
use crate::wire::{CommandError, Connection};

const REPLICA_SET_NAME: &str = "rs0";
const CONFIG_SET_NAME: &str = "configRepl";
const AUTH_NEEDS_ROOT_USER: &str = "loading fixtures with auth needs Options::root_user";
const PORT_ATTEMPTS: usize = 3;
/// How long loading fixtures waits for a primary, e.g. during a failover.
const PRIMARY_TIMEOUT: Duration = Duration::from_secs(30);
const STARTUP_OUTPUT_LINES: usize = 20;
/// Longest grace period between SIGTERM and SIGKILL when a server is dropped.
const DROP_GRACE: Duration = Duration::from_millis(500);

/// A running MongoDB server: a standalone mongod, a replica set or a sharded
/// cluster. It is stopped and its data removed when the value is dropped, or
/// earlier by calling [`Server::stop`].
#[derive(Debug)]
#[must_use = "the server is stopped as soon as the `Server` is dropped"]
pub struct Server {
    /// Behind a mutex so that a shared `&'static Server` can check and
    /// release its processes and files without being dropped.
    procs: Mutex<Processes>,
    /// Where clients connect: the first member's port, or the mongos'.
    port: u16,
    /// The ports in the URI: every replica set member, or the mongos.
    hosts: Vec<u16>,
    replica_set: Option<String>,
    version: Option<String>,
    credentials: Option<Credentials>,
    /// Whether mongod was started with `--auth`.
    auth: bool,
    shutdown_timeout: Duration,
}

/// The root user's name and password; the latter is kept out of `Debug`.
struct Credentials(String, String);

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Credentials")
            .field(&self.0)
            .field(&Redacted)
            .finish()
    }
}

/// What [`Server::shutdown`] has to stop or remove.
#[derive(Debug, Default)]
struct Processes {
    /// Config server, shards and mongos, in this order, if sharded.
    nodes: Vec<Node>,
    keyfile: Option<PathBuf>,
    /// Keeps cached binaries from being pruned while they run.
    in_use: Option<File>,
}

/// One mongod or mongos process.
#[derive(Debug, Default)]
struct Node {
    port: u16,
    /// Nodes of one replica set (or the mongos alone) share a group, which
    /// works while a majority of its `group_size` nodes run.
    group: u32,
    group_size: u32,
    mongos: bool,
    child: Option<Child>,
    watcher: Option<Child>,
    /// The watcher cleans up when this pipe is closed, i.e. when this
    /// process exits; see [`monitor::run_monitor`].
    watcher_pipe: Option<ChildStdin>,
    db_dir: Option<PathBuf>,
}

/// Runs a MongoDB server of the given version (e.g. `"8.0.4"`) with default
/// options.
///
/// The `mongod` binary is downloaded and cached on first use.
pub fn start(version: &str) -> Result<Server> {
    Options::new(version).start()
}

/// Async version of [`start`]: awaits instead of blocking the calling thread.
///
/// ```no_run
/// # async fn f() -> memongo::Result<()> {
/// let server = memongo::start_async("8.0.4").await?;
/// # Ok(())
/// # }
/// ```
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub async fn start_async(version: &str) -> Result<Server> {
    Options::new(version).start_async().await
}

// ephemeralForTest was removed in MongoDB 7.0.
fn wiredtiger_only(version: &str) -> bool {
    version
        .split('.')
        .next()
        .and_then(|m| m.parse::<u32>().ok())
        .is_none_or(|m| m >= 7)
}

/// Like [`start`], but accepts options.
///
/// This call blocks while downloading and starting mongod. It may be called
/// from inside an async runtime (e.g. a `#[tokio::test]`): the blocking work
/// runs on a dedicated thread. With the `tokio` feature,
#[cfg_attr(feature = "tokio", doc = "[`start_with_options_async`]")]
#[cfg_attr(not(feature = "tokio"), doc = "`start_with_options_async`")]
/// avoids blocking the caller altogether.
pub fn start_with_options(opts: Options) -> Result<Server> {
    // The download and the replica set setup use blocking clients that would
    // panic if run on a thread driving an async runtime.
    let start = thread::Builder::new()
        .name("memongo-start".into())
        .spawn(with_dispatcher(move || start_blocking(opts)))?;
    match start.join() {
        Ok(r) => r,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// Async version of [`start_with_options`].
///
/// Downloading and starting mongod run on a dedicated thread while the
/// returned future awaits the result, so the async runtime keeps making
/// progress. It works on any runtime flavor (and does not need a tokio
/// runtime at all).
///
/// If the future is dropped before completing, startup still finishes in the
/// background and the server is then stopped and cleaned up.
#[cfg(feature = "tokio")]
#[cfg_attr(docsrs, doc(cfg(feature = "tokio")))]
pub async fn start_with_options_async(opts: Options) -> Result<Server> {
    use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

    let (tx, rx) = tokio::sync::oneshot::channel();
    thread::Builder::new()
        .name("memongo-start".into())
        .spawn(with_dispatcher(move || {
            let result = catch_unwind(AssertUnwindSafe(|| start_blocking(opts)));
            // If the receiver is gone, stop the server right here: we are
            // already off the async runtime.
            if let Err(mut undelivered) = tx.send(Delivery(Some(result))) {
                drop(undelivered.0.take());
            }
        }))?;
    match rx.await.map(|mut d| d.0.take()) {
        Ok(Some(Ok(result))) => result,
        Ok(Some(Err(panic))) => resume_unwind(panic),
        Ok(None) | Err(_) => Err(Error::Startup(
            "the memongo startup thread ended without a result".into(),
        )),
    }
}

/// The startup result sent to an async caller. If the caller's future is
/// cancelled after the result was sent but before it was received, the
/// receiver drops it on the async runtime's thread: stop the server on a
/// separate thread then, since [`Server::stop`] blocks.
#[cfg(feature = "tokio")]
struct Delivery(Option<thread::Result<Result<Server>>>);

#[cfg(feature = "tokio")]
impl Drop for Delivery {
    fn drop(&mut self) {
        if let Some(Ok(Ok(server))) = self.0.take() {
            // If spawning fails, the closure, and with it the server, is
            // dropped right here instead.
            let _ = thread::Builder::new()
                .name("memongo-cleanup".into())
                .spawn(with_dispatcher(move || drop(server)));
        }
    }
}

/// Like `thread::spawn`, but names the thread: unnamed threads would show
/// up under their parent's name in debuggers and `/proc`.
fn spawn_named<T: Send + 'static>(
    name: &str,
    f: impl FnOnce() -> T + Send + 'static,
) -> thread::JoinHandle<T> {
    thread::Builder::new()
        .name(name.into())
        .spawn(with_dispatcher(f))
        .expect("failed to spawn thread")
}

/// Downloads and starts mongod on the calling thread, which must not be
/// driving an async runtime (see [`start_with_options`]).
pub(crate) fn start_blocking(mut opts: Options) -> Result<Server> {
    let span = info_span!(
        target: TARGET,
        "memongo_start",
        port = Empty,
        version = Empty,
        replica_set = opts.replica_set,
    );
    let _entered = span.enter();

    if opts.members() > MAX_MEMBERS {
        return Err(Error::Replica(format!(
            "a replica set takes up to {MAX_MEMBERS} members, not {}",
            opts.members()
        )));
    }
    if opts.shards > 0 && opts.auth && opts.root_user.is_none() {
        return Err(Error::Sharding(
            "a sharded cluster with auth needs Options::root_user".into(),
        ));
    }

    // Read before anything else (even resolving the version, which may need
    // the network), so that mistakes are reported early.
    if opts.fixtures.is_some() && (opts.auth && opts.root_user.is_none()) {
        return Err(Error::Fixture(AUTH_NEEDS_ROOT_USER.into()));
    }
    let fixtures = opts
        .fixtures
        .as_deref()
        .map(fixtures::read_databases)
        .transpose()?;

    let auto_port = opts.fill_defaults()?;
    span.record("port", opts.port);
    let exact = crate::mongobin::catalog::is_exact(&opts.mongo_version);
    if exact {
        span.record("version", opts.mongo_version.as_str());
    }
    info!(target: TARGET, "Starting MongoDB with options {opts:?}");

    let (bin_path, mongos_path, in_use) = opts.get_or_download_bin_paths()?;
    debug!(target: TARGET, "Using binary {}", bin_path.display());
    // After locking and marking what is about to be run, which is kept.
    if !opts.prune_unused_after.is_zero()
        && opts.mongod_bin.is_none()
        && let Some(cache_path) = &opts.cache_path
    {
        match cache::prune(cache_path, Keep::UsedWithin(opts.prune_unused_after)) {
            Ok(removed) => {
                for entry in removed {
                    info!(target: TARGET, "Pruned unused {}", entry.path.display());
                }
            }
            Err(e) => warn!(target: TARGET, "{e}"),
        }
    }

    // Everything after acquiring the binary shares the startup budget:
    // version detection, every launch attempt and replica set setup.
    let deadline = Instant::now() + opts.startup_timeout;

    // Unknown, or partial (`"8.0"`) with a local binary or custom URL. A
    // partial version is dropped first: if detection fails, the
    // unknown-version fallback (wiredTiger) applies, not the series' engine.
    if !exact {
        opts.mongo_version.clear();
        match detect_version(&bin_path, deadline) {
            Some(v) => {
                span.record("version", v.as_str());
                debug!(target: TARGET, "Detected mongod version {v}");
                opts.mongo_version = v;
            }
            None => warn!(
                target: TARGET,
                "could not detect the version of {}; assuming MongoDB 7.0+",
                bin_path.display()
            ),
        }
    }

    let server = launch(
        &opts,
        &bin_path,
        mongos_path.as_deref(),
        auto_port,
        deadline,
        in_use,
    )?;
    if let Some(fixtures) = &fixtures {
        fixtures::load(server.primary()?, server.credentials(), fixtures)?;
    }
    Ok(server)
}

/// Runs `mongod --version` and extracts `x.y.z` from `db version vx.y.z`,
/// giving up at `deadline`.
fn detect_version(bin: &Path, deadline: Instant) -> Option<String> {
    let mut child = spawn(
        Command::new(bin)
            .arg("--version")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null()),
    )
    .ok()?;

    // Read on a helper thread: stdout may stay open after the process exits
    // (e.g. a wrapper script leaving a background child behind).
    let mut stdout = child.stdout.take()?;
    let (tx, rx) = mpsc::channel();
    spawn_named("memongo-version", move || {
        let mut out = String::new();
        let _ = tx.send(stdout.read_to_string(&mut out).map(|_| out));
    });
    let out = rx.recv_timeout(deadline.saturating_duration_since(Instant::now()));

    // Reap the process; kill it if it is still running (no-op otherwise).
    let _ = child.kill();
    let _ = child.wait();
    parse_version_output(&out.ok()?.ok()?)
}

/// Spawns `cmd`, retrying briefly on `ETXTBSY`. A freshly written binary
/// (e.g. just downloaded) can be briefly "busy" when another thread forks
/// while its write handle is still open: the forked child holds a copy of
/// the handle until it execs.
fn spawn(cmd: &mut Command) -> std::io::Result<Child> {
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match cmd.spawn() {
            Err(e)
                if e.kind() == std::io::ErrorKind::ExecutableFileBusy
                    && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(10));
            }
            r => return r,
        }
    }
}

fn parse_version_output(out: &str) -> Option<String> {
    static VERSION: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"db version v(\d+\.\d+\.\d+)").expect("valid regex"));
    VERSION.captures(out).map(|c| c[1].to_string())
}

fn is_addr_in_use(msg: &str) -> bool {
    msg.starts_with(ADDR_IN_USE)
}

fn launch(
    opts: &Options,
    bin_path: &Path,
    mongos_path: Option<&Path>,
    auto_port: bool,
    deadline: Instant,
    in_use: Option<File>,
) -> Result<Server> {
    let members = opts.members();
    let election = opts.effective_election_timeout();
    let auth = opts.auth || opts.root_user.is_some();

    // From here on, dropping `server` stops its processes and removes their
    // files.
    let mut server = Server {
        procs: Mutex::default(),
        port: opts.port,
        hosts: Vec::new(),
        replica_set: None,
        credentials: None,
        auth,
        shutdown_timeout: opts.shutdown_timeout,
        version: crate::mongobin::catalog::is_exact(&opts.mongo_version)
            .then(|| opts.mongo_version.clone()),
    };

    server.procs_mut().in_use = in_use;

    // A keyfile is required when auth and a replica set are combined; it also
    // authenticates the members of a sharded cluster to each other.
    let mut keyfile = None;
    if auth && (opts.replica_set || opts.shards > 0) {
        // Ephemeral test database: a fixed key is fine here. For real
        // deployments follow MongoDB's keyfile documentation.
        let path = tempfile::Builder::new()
            .prefix("memongo-")
            .suffix(".keyfile")
            .tempfile()?
            .into_temp_path()
            .keep()
            .map_err(|e| Error::Io(e.error))?;
        server.procs_mut().keyfile = Some(path.clone());
        write_keyfile(&path)?;
        keyfile = Some(path.to_string_lossy().into_owned());
    }

    let nodes = Nodes {
        opts,
        bin_path,
        keyfile,
        deadline,
    };
    // Where clients connect takes the requested port; the rest any free one.
    let client_port = (opts.port, auto_port);

    if let Some(mongos_path) = mongos_path {
        let config = nodes.start_set(&mut server, CONFIG_SET_NAME, 0, Role::Config, None)?;
        init_replica_set(CONFIG_SET_NAME, &config, true, election, deadline)?;
        let mut shards = Vec::new();
        for i in 0..opts.shards {
            let name = format!("shard{i}");
            let ports = nodes.start_set(&mut server, &name, i + 1, Role::Shard, None)?;
            init_replica_set(&name, &ports, false, election, deadline)?;
            shards.push((name, ports));
        }
        let port = nodes.start_mongos(
            &mut server,
            mongos_path,
            &format!("{CONFIG_SET_NAME}/localhost:{}", config[0]),
            opts.shards + 1,
            client_port,
        )?;
        server.port = port;
        server.hosts = vec![port];
        server.create_root_user(port, opts, deadline)?;
        add_shards(port, server.credentials(), &shards, deadline)?;
        debug!(target: TARGET, "Started sharded cluster");
    } else if opts.replica_set {
        let ports = nodes.start_set(
            &mut server,
            REPLICA_SET_NAME,
            0,
            Role::Member,
            Some(client_port),
        )?;
        let primary = init_replica_set(REPLICA_SET_NAME, &ports, false, election, deadline)?;
        server.port = ports[0];
        server.hosts = ports;
        server.replica_set = Some(REPLICA_SET_NAME.into());
        debug!(target: TARGET, "Started mongo replica");
        server.create_root_user(primary, opts, deadline)?;
    } else {
        debug_assert_eq!(members, 1);
        let port = nodes.start_mongod(&mut server, None, 0, Role::Member, client_port)?;
        server.port = port;
        server.hosts = vec![port];
        server.create_root_user(port, opts, deadline)?;
    }
    Ok(server)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// A standalone or a plain replica set member.
    Member,
    Shard,
    Config,
}

/// What every process of a server is started with.
struct Nodes<'a> {
    opts: &'a Options,
    bin_path: &'a Path,
    keyfile: Option<String>,
    deadline: Instant,
}

impl Nodes<'_> {
    /// Starts the members of the replica set `name` (the config server has
    /// just one) and returns their ports. The first one listens on
    /// `first_port`, if given.
    fn start_set(
        &self,
        server: &mut Server,
        name: &str,
        group: u32,
        role: Role,
        first_port: Option<(u16, bool)>,
    ) -> Result<Vec<u16>> {
        let members = match role {
            Role::Config => 1,
            _ => self.opts.members(),
        };
        (0..members)
            .map(|i| {
                let port = match first_port {
                    Some(port) if i == 0 => port,
                    _ => (free_port()?, true),
                };
                self.start_mongod(server, Some(name), group, role, port)
            })
            .collect()
    }

    fn start_mongod(
        &self,
        server: &mut Server,
        set: Option<&str>,
        group: u32,
        role: Role,
        port: (u16, bool),
    ) -> Result<u16> {
        // The config server is internal: the user's choices are for the data.
        let data = role != Role::Config;
        let mut engine = "ephemeralForTest";
        let mut args: Vec<String> = Vec::new();
        if let Some(set) = set {
            engine = "wiredTiger";
            args.extend(["--replSet".into(), set.into()]);
        } else if wiredtiger_only(&self.opts.mongo_version) {
            engine = "wiredTiger";
        }
        match role {
            Role::Member => {}
            Role::Shard => args.push("--shardsvr".into()),
            Role::Config => args.push("--configsvr".into()),
        }
        if engine == "wiredTiger" {
            args.extend(["--bind_ip".into(), "localhost".into()]);
        }
        if let Some(e) = self.opts.storage_engine.as_deref().filter(|_| data) {
            engine = e;
        }
        if server.auth {
            args.push("--auth".into());
        }
        if let Some(keyfile) = &self.keyfile {
            args.extend(["--keyFile".into(), keyfile.clone()]);
        }
        args.extend(["--storageEngine".into(), engine.into()]);
        if data {
            args.extend(self.opts.extra_args.iter().cloned());
        }
        let node = Node {
            group,
            group_size: match role {
                Role::Config => 1,
                _ => self.opts.members(),
            },
            ..Default::default()
        };
        self.start(server, node, self.bin_path, args, port)
    }

    fn start_mongos(
        &self,
        server: &mut Server,
        bin_path: &Path,
        config_db: &str,
        group: u32,
        port: (u16, bool),
    ) -> Result<u16> {
        let mut args: Vec<String> = vec![
            "--configdb".into(),
            config_db.into(),
            "--bind_ip".into(),
            "localhost".into(),
        ];
        if let Some(keyfile) = &self.keyfile {
            args.extend(["--keyFile".into(), keyfile.clone()]);
        }
        let node = Node {
            group,
            group_size: 1,
            mongos: true,
            ..Default::default()
        };
        self.start(server, node, bin_path, args, port)
    }

    /// Starts `node`, retrying on another port if `port` was picked
    /// automatically and taken meanwhile, and adds it to `server`.
    fn start(
        &self,
        server: &mut Server,
        node: Node,
        bin_path: &Path,
        args: Vec<String>,
        (mut port, auto_port): (u16, bool),
    ) -> Result<u16> {
        let mut attempt = 1;
        loop {
            let group = (node.group, node.group_size, node.mongos);
            match self.try_start(server, group, bin_path, &args, port) {
                Err(Error::Startup(msg))
                    if auto_port && is_addr_in_use(&msg) && attempt < PORT_ATTEMPTS =>
                {
                    attempt += 1;
                    port = free_port()?;
                    warn!(
                        target: TARGET,
                        "port was taken before mongod could bind it; retrying on port {port}"
                    );
                }
                r => return r,
            }
        }
    }

    fn try_start(
        &self,
        server: &mut Server,
        (group, group_size, mongos): (u32, u32, bool),
        bin_path: &Path,
        args: &[String],
        port: u16,
    ) -> Result<u16> {
        let shutdown_timeout = server.shutdown_timeout;
        let mut node = Node {
            port,
            group,
            group_size,
            mongos,
            ..Default::default()
        };
        let mut all_args = Vec::new();
        if !mongos {
            // Even the ephemeralForTest engine needs a dbpath.
            let db_dir = tempfile::Builder::new()
                .prefix("memongo-")
                .tempdir()?
                .keep();
            all_args.extend(["--dbpath".into(), db_dir.to_string_lossy().into_owned()]);
            node.db_dir = Some(db_dir);
        }
        all_args.extend(["--port".into(), port.to_string()]);
        all_args.extend_from_slice(args);

        debug!(target: TARGET, "Starting {} with args {all_args:?}", bin_path.display());
        let child = spawn(
            Command::new(bin_path)
                .args(&all_args)
                .stdin(Stdio::null())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped()),
        );
        let procs = server.procs_mut();
        let keyfile = procs.keyfile.clone();
        let in_use = procs.in_use.as_ref().and_then(|f| f.try_clone().ok());
        // Owned by the server from here on, so that errors clean it up.
        procs.nodes.push(node);
        let node = procs.nodes.last_mut().expect("just pushed");
        let child =
            node.child.insert(child.map_err(|e| {
                Error::Startup(format!("error running {}: {e}", bin_path.display()))
            })?);
        adopt(child)
            .map_err(|e| Error::Startup(format!("error tying mongod to this process: {e}")))?;

        // Install the watcher first, before running any other code (a
        // subscriber can block): it stops the process and removes its files
        // if this one dies, so it isn't reparented under init and no data is
        // left behind.
        let mut cleanup: Vec<&Path> = node.db_dir.iter().map(PathBuf::as_path).collect();
        cleanup.extend(keyfile.as_deref());
        let (watcher, pipe) = monitor::run_monitor(child.id(), shutdown_timeout, &cleanup, in_use)?;
        node.watcher = Some(watcher);
        node.watcher_pipe = Some(pipe);

        let (tx, rx) = mpsc::channel();
        // Not a child of the startup span: the readers live as long as mongod.
        let output_span = info_span!(target: MONGOD_TARGET, parent: None, "mongod", port);
        spawn_stdout_handler(child.stdout.take().expect("piped"), output_span.clone(), tx);
        spawn_stderr_handler(child.stderr.take().expect("piped"), output_span);
        debug!(target: TARGET, "Started mongod and its watcher; waiting for its port number");
        let startup = Instant::now();

        let result = match rx.recv_timeout(self.deadline.saturating_duration_since(startup)) {
            Ok(Startup::Port(p)) => Ok(p),
            Ok(Startup::Failed(msg)) => Err(Error::Startup(msg)),
            Err(_) => Err(Error::StartupTimeout),
        };
        match result {
            Ok(port) => {
                node.port = port;
                debug!(
                    target: TARGET,
                    "mongod started up and reported a port number after {:?}",
                    startup.elapsed()
                );
                Ok(port)
            }
            Err(e) => {
                let failed = procs.nodes.pop().expect("pushed above");
                release(vec![failed], shutdown_timeout.min(DROP_GRACE));
                Err(e)
            }
        }
    }
}

fn free_port() -> Result<u16> {
    crate::options::get_free_port().map_err(Error::FreePort)
}

fn write_keyfile(path: &Path) -> std::io::Result<()> {
    fs::write(path, b"insecurekeyfile")?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // mongod rejects keyfiles readable by group/others
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

/// Creates the root user through the localhost exception, giving up at
/// `deadline`.
fn create_root_user(port: u16, user: &str, password: &str, deadline: Instant) -> Result<()> {
    let fail = |what: &str, e: CommandError| match e {
        CommandError::Timeout => {
            warn!(target: TARGET, "timed out creating the root user");
            Error::StartupTimeout
        }
        e => Error::CreateUser(format!("{what}: {e}")),
    };
    Connection::open(port, deadline)
        .map_err(|e| fail("connecting to localhost database", e))?
        .run(
            "admin",
            doc! {
                "createUser": user,
                "pwd": password,
                "roles": [{ "role": "root", "db": "admin" }],
            },
        )
        .map_err(|e| fail("running createUser", e))?;
    Ok(())
}

/// Encodes everything but RFC 3986 unreserved characters, `%` included.
fn percent_encode(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

impl Server {
    /// The port clients connect to: that of mongod, of the first replica set
    /// member or of `mongos`.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// A `mongodb://` URI to connect to, e.g. `mongodb://localhost:27017`.
    /// With several replica set members it lists them all:
    /// `mongodb://localhost:1,localhost:2,localhost:3/?replicaSet=rs0`.
    pub fn uri(&self) -> String {
        match self.set_param() {
            Some(set) => format!("mongodb://{}/?{set}", self.authority()),
            None => format!("mongodb://{}", self.authority()),
        }
    }

    fn authority(&self) -> String {
        if self.hosts.len() < 2 {
            return format!("localhost:{}", self.port);
        }
        let hosts: Vec<String> = self
            .hosts
            .iter()
            .map(|p| format!("localhost:{p}"))
            .collect();
        hosts.join(",")
    }

    /// Needed in URIs listing several members, so that drivers treat them as
    /// one replica set.
    fn set_param(&self) -> Option<String> {
        let set = self.replica_set.as_ref().filter(|_| self.hosts.len() > 1);
        set.map(|name| format!("replicaSet={name}"))
    }

    /// The `(username, password)` of the root user created with
    /// [`Options::root_user`], if any.
    pub fn credentials(&self) -> Option<(&str, &str)> {
        self.credentials
            .as_ref()
            .map(|Credentials(u, p)| (u.as_str(), p.as_str()))
    }

    /// Like [`uri`](Self::uri), with the root user's (percent-encoded)
    /// credentials and `authSource=admin`, e.g.
    /// `mongodb://user:pass@localhost:27017/?authSource=admin`. Without a
    /// root user it is the same as [`uri`](Self::uri).
    pub fn uri_with_credentials(&self) -> String {
        let Some((user, password)) = self.credentials() else {
            return self.uri();
        };
        let uri = format!(
            "mongodb://{}:{}@{}/?authSource=admin",
            percent_encode(user),
            percent_encode(password),
            self.authority()
        );
        match self.set_param() {
            Some(set) => format!("{uri}&{set}"),
            None => uri,
        }
    }

    /// A `mongodb://` URI with a random database name, e.g.
    /// `mongodb://localhost:1234/somerandomname`.
    pub fn uri_with_random_db(&self) -> String {
        let uri = format!("mongodb://{}/{}", self.authority(), random_database());
        match self.set_param() {
            Some(set) => format!("{uri}?{set}"),
            None => uri,
        }
    }

    /// The exact MongoDB version running, e.g. `"8.0.4"`: the requested
    /// one, the release a partial version (`"8.0"`, `"latest"`) resolved to,
    /// or the version detected from a local binary. `None` if it could not
    /// be detected.
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Inserts test data into `database`, one collection per
    /// `<collection>.json` or `<collection>.bson` file of `dir`.
    ///
    /// `.json` files hold [Extended JSON]: an array of documents, or one
    /// document after another, as `mongoexport` writes them. `.bson` files are
    /// `mongodump`'s, named as their metadata file says; indexes are not
    /// restored, and `--oplog` is not replayed. Other
    /// files, and `system.*` collections, are ignored. All files are read
    /// before anything is inserted; inserting over existing `_id`s fails.
    ///
    /// Works with [`shared`](crate::shared) servers too: give each test its own
    /// database.
    ///
    /// ```no_run
    /// # fn main() -> memongo::Result<()> {
    /// let server = memongo::shared("8.0")?;
    /// let database = memongo::random_database();
    /// server.load_fixtures(&database, "tests/fixtures/shop")?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// This call blocks; in async code, consider
    /// [`Options::fixtures`](crate::Options::fixtures), which loads them as
    /// part of startup.
    ///
    /// # Errors
    ///
    /// [`Error::Fixture`] if a file cannot be read or parsed, a document is
    /// rejected, mongod is not running, or it runs with `--auth` and has no
    /// [`root_user`](crate::Options::root_user).
    ///
    /// [Extended JSON]: https://www.mongodb.com/docs/manual/reference/mongodb-extended-json/
    pub fn load_fixtures(&self, database: &str, dir: impl AsRef<Path>) -> Result<()> {
        let fixtures = fixtures::read_database(database, dir.as_ref())?;
        if !self.is_running() {
            return Err(Error::Fixture("mongod is not running".into()));
        }
        if self.auth && self.credentials.is_none() {
            return Err(Error::Fixture(AUTH_NEEDS_ROOT_USER.into()));
        }
        let primary = self.primary().map_err(|e| Error::Fixture(e.to_string()))?;
        fixtures::load(primary, self.credentials(), &fixtures)
    }

    /// The replica set name (`"rs0"`) if the server runs as a replica set
    /// (not a sharded cluster).
    pub fn replica_set(&self) -> Option<&str> {
        self.replica_set.as_deref()
    }

    /// Whether the server is still running: `false` once
    /// [`stop`](Self::stop) was called or if it failed, i.e. mongod or mongos
    /// exited on its own (e.g. it crashed) or a replica set lost the majority
    /// of its members. The data of exited processes is removed right away, and
    /// after a failure everything is stopped and removed.
    pub fn is_running(&self) -> bool {
        let mut procs = self.procs();
        if procs.nodes.is_empty() {
            return false;
        }
        // `try_wait` reaps the exited ones.
        let mut dead = Vec::new();
        let mut alive = Vec::new();
        for mut node in std::mem::take(&mut procs.nodes) {
            let status = node.child.as_mut().map(Child::try_wait);
            match status {
                Some(Ok(None)) => alive.push(node),
                _ => dead.push(node),
            }
        }
        procs.nodes = alive;
        if dead.is_empty() {
            return true;
        }
        let healthy = dead.iter().all(|d| {
            let left = procs.nodes.iter().filter(|n| n.group == d.group).count();
            left * 2 > d.group_size as usize
        });
        let rest = (!healthy).then(|| std::mem::take(&mut *procs));
        drop(procs);
        // Their PIDs may be reused now: disarm their watchers, which would
        // otherwise kill those PIDs when this process exits.
        release(dead, Duration::ZERO);
        match rest {
            Some(rest) => {
                release_all(rest, Duration::ZERO);
                false
            }
            None => true,
        }
    }

    /// The OS process id of `mongod` (of the first member of a replica set,
    /// or of `mongos` if sharded), or `None` once stopped.
    pub fn pid(&self) -> Option<u32> {
        let procs = self.procs();
        let node = procs.nodes.iter().find(|n| n.mongos);
        node.or_else(|| procs.nodes.first())?
            .child
            .as_ref()
            .map(Child::id)
    }

    /// The OS process ids of every process of the server.
    pub fn pids(&self) -> Vec<u32> {
        let procs = self.procs();
        let children = procs.nodes.iter().filter_map(|n| n.child.as_ref());
        children.map(Child::id).collect()
    }

    /// Stops the mongo server and removes its data. Safe to call repeatedly.
    ///
    /// Its processes are asked to shut down (with `SIGTERM` on Unix) and are
    /// killed if still running after [`Options::shutdown_timeout`]. Dropping
    /// the server does the same, but waits 500 ms at most.
    pub fn stop(&mut self) {
        self.shutdown(self.shutdown_timeout);
    }

    fn procs(&self) -> MutexGuard<'_, Processes> {
        self.procs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn procs_mut(&mut self) -> &mut Processes {
        self.procs.get_mut().unwrap_or_else(PoisonError::into_inner)
    }

    /// The port of the process that takes writes, waiting for a replica set
    /// to have a primary.
    fn primary(&self) -> Result<u16> {
        let Some(set) = self.replica_set.as_deref().filter(|_| self.hosts.len() > 1) else {
            return Ok(self.port);
        };
        let live: Vec<u16> = self.procs().nodes.iter().map(|n| n.port).collect();
        let deadline = Instant::now() + PRIMARY_TIMEOUT;
        find_primary(set, &self.hosts, &live, deadline)
            .ok_or_else(|| Error::Replica("the replica set has no primary".into()))
    }

    /// Creates the root user of `opts`, if any, through `port`.
    fn create_root_user(&mut self, port: u16, opts: &Options, deadline: Instant) -> Result<()> {
        if let Some((user, password)) = &opts.root_user {
            create_root_user(port, user, password, deadline)?;
            self.credentials = Some(Credentials(user.clone(), password.clone()));
            debug!(target: TARGET, "Created root user");
        }
        Ok(())
    }

    /// [`stop`](Self::stop) through a shared reference, for shared servers
    /// that are never dropped.
    pub(crate) fn shutdown(&self, grace: Duration) {
        // Take everything and release the lock before running the subscriber
        // (user code) and blocking on the processes.
        let procs = std::mem::take(&mut *self.procs());
        for node in &procs.nodes {
            if let Some(c) = &node.child {
                debug!(target: TARGET, port = node.port, "Stopping mongod (pid {})", c.id());
            }
        }
        release_all(procs, grace);
    }
}

/// Sends SIGTERM to `child` unless it already exited. Neither this nor
/// [`wait_exit`] reaps it: its PID stays reserved, so the watcher can remain
/// armed in case this process dies meanwhile.
/// Waits until `deadline` for `child` to exit. Returns `false` if it is still
/// running.
fn wait_exit(child: &Child, deadline: Instant) -> bool {
    while Instant::now() < deadline {
        if has_exited(child) {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    has_exited(child)
}

/// Removes `dir`, retrying on Windows, where files can stay busy for a moment
/// after the process using them exits.
fn remove_dir(dir: &Path) -> std::io::Result<()> {
    let retries = if cfg!(windows) { 100 } else { 0 };
    for _ in 0..retries {
        if fs::remove_dir_all(dir).is_ok() {
            return Ok(());
        }
        thread::sleep(Duration::from_millis(50));
    }
    fs::remove_dir_all(dir)
}

/// Stops the processes and their watchers. They are given `grace` to exit
/// after being asked to (`SIGTERM` on Unix) before being killed (not asked if
/// zero). Each watcher is stopped before its process is reaped: after that the
/// PID may be reused, and the watcher must not be left able to signal it.
fn release(mut nodes: Vec<Node>, grace: Duration) {
    if !grace.is_zero() {
        // All at once, the mongos (the last one) first.
        for child in nodes.iter().rev().filter_map(|n| n.child.as_ref()) {
            terminate(child);
        }
        let deadline = Instant::now() + grace;
        for child in nodes.iter().filter_map(|n| n.child.as_ref()) {
            if !wait_exit(child, deadline) {
                debug!(target: TARGET, "mongod still running after {grace:?}; killing it");
            }
        }
    }
    let kill = |name: &str, p: &mut Child| {
        if let Err(e) = p.kill() {
            warn!(target: TARGET, "error stopping {name} process: {e}");
        }
    };
    // No-op if they already exited. Does not reap.
    for child in nodes.iter_mut().filter_map(|n| n.child.as_mut()) {
        kill("mongod", child);
    }
    for node in nodes {
        // Always reap, even if kill failed because it already exited.
        if let Some(mut w) = node.watcher {
            kill("watcher", &mut w);
            let _ = w.wait();
        }
        if let Some(mut c) = node.child {
            let _ = c.wait();
        }
        // Closing the pipe would trigger the watcher, which is gone by now.
        drop(node.watcher_pipe);
        if let Some(dir) = node.db_dir
            && let Err(e) = remove_dir(&dir)
        {
            warn!(target: TARGET, "error removing data directory: {e}");
        }
    }
}

/// [`release`]s every process and removes the keyfile.
fn release_all(procs: Processes, grace: Duration) {
    release(procs.nodes, grace);
    if let Some(k) = procs.keyfile {
        let _ = fs::remove_file(k);
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown(self.shutdown_timeout.min(DROP_GRACE));
    }
}

enum Startup {
    Port(u16),
    Failed(String),
}

const ADDR_IN_USE: &str = "address in use";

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
            in_use: re("addr(ess)? already in use|only one usage of each socket address"),
            already_running: re("mongod (instance )?already running"),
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
                Err(_) => {
                    Startup::Failed(format!("could not parse port from mongod log line: {line}"))
                }
            });
        }
        if self.in_use.is_match(line) {
            fail(ADDR_IN_USE)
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

/// Relays mongod's stdout to `tracing` and reports exactly one startup
/// message (port or failure) on `tx`. Failures include mongod's last output
/// lines to ease diagnosis.
fn spawn_stdout_handler(stdout: impl Read + Send + 'static, span: Span, tx: Sender<Startup>) {
    spawn_named("memongo-stdout", move || {
        let _entered = span.enter();
        let patterns = StartupPatterns::new();
        let mut recent = VecDeque::with_capacity(STARTUP_OUTPUT_LINES);
        let mut sent = false;
        let with_output = |msg: String, recent: &VecDeque<String>| {
            let lines: Vec<&str> = recent.iter().map(String::as_str).collect();
            Startup::Failed(format!("{msg}; last mongod output:\n{}", lines.join("\n")))
        };
        let read = for_each_line(stdout, |line| {
            debug!(target: MONGOD_TARGET, stream = "stdout", "{line}");
            if sent {
                return;
            }
            if recent.len() == STARTUP_OUTPUT_LINES {
                recent.pop_front();
            }
            let msg = patterns.classify(&line.to_lowercase());
            recent.push_back(line);
            if let Some(msg) = msg {
                let msg = match msg {
                    Startup::Failed(m) => with_output(m, &recent),
                    port => port,
                };
                // Receiver may be gone after a timeout; that's fine.
                let _ = tx.send(msg);
                sent = true;
                recent.clear();
            }
        });
        if let Err(e) = read {
            warn!(target: TARGET, "reading mongod stdout failed: {e}");
        }
        if !sent {
            let _ = tx.send(with_output(
                "mongod exited before startup completed".into(),
                &recent,
            ));
        }
    });
}

fn spawn_stderr_handler(stderr: impl Read + Send + 'static, span: Span) {
    spawn_named("memongo-stderr", move || {
        let _entered = span.enter();
        let read = for_each_line(
            stderr,
            |line| debug!(target: MONGOD_TARGET, stream = "stderr", "{line}"),
        );
        if let Err(e) = read {
            warn!(target: TARGET, "reading mongod stderr failed: {e}");
        }
    });
}

/// Calls `f` with every line of `r` until EOF. Invalid UTF-8 is replaced
/// rather than ending the stream, so mongod's output keeps being relayed.
fn for_each_line(r: impl Read, mut f: impl FnMut(String)) -> std::io::Result<()> {
    let mut r = BufReader::new(r);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        if r.read_until(b'\n', &mut buf)? == 0 {
            return Ok(());
        }
        while matches!(buf.last(), Some(b'\n' | b'\r')) {
            buf.pop();
        }
        f(String::from_utf8_lossy(&buf).into_owned());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn classify(line: &str) -> Option<Startup> {
        StartupPatterns::new().classify(&line.to_lowercase())
    }

    #[test]
    fn parses_mongod_version_output() {
        let out = "db version v7.0.14\nBuild Info: {\n    \"version\": \"7.0.14\"\n}";
        assert_eq!(parse_version_output(out).as_deref(), Some("7.0.14"));
        assert_eq!(
            parse_version_output("db version v3.6.23\ngit version: x").as_deref(),
            Some("3.6.23")
        );
        assert_eq!(parse_version_output("nope"), None);
    }

    #[test]
    fn wiredtiger_for_7_and_newer() {
        assert!(wiredtiger_only(""));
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
            (
                r#"{"msg":"error listening on socket","attr":{"error":"address already in use"}}"#,
                "address in use",
            ),
            ("mongod already running", "already running"),
            ("mongod permission denied", "permission denied"),
            ("data directory /x not found", "data directory not found"),
            ("shutting down with code:48", "server shut down"),
        ] {
            match classify(line) {
                Some(Startup::Failed(m)) => assert_eq!(m, want, "{line}"),
                _ => panic!("expected failure for {line}"),
            }
        }
        assert!(classify("something unrelated").is_none());
    }

    #[cfg(unix)]
    mod with_fake_mongod {
        use super::super::*;
        use rustix::process::Pid;
        use std::os::unix::fs::PermissionsExt;
        use std::time::Duration;

        fn fake_mongod(script: &str) -> (tempfile::TempDir, PathBuf) {
            let dir = tempfile::tempdir().unwrap();
            let p = dir.path().join("mongod");
            fs::write(
                &p,
                format!(
                    "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo 'db version v6.0.4'; exit 0; }}\n{script}\n"
                ),
            )
            .unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            (dir, p)
        }

        fn opts(bin: PathBuf) -> Options {
            Options::default()
                .mongod_bin(bin)
                .startup_timeout(Duration::from_secs(3))
        }

        #[test]
        fn starts_and_stops() {
            let (_d, bin) =
                fake_mongod(r#"echo 'waiting for connections on port 4242'; exec sleep 30"#);
            let mut s = start_with_options(opts(bin)).unwrap();
            assert_eq!(s.port(), 4242);
            assert_eq!(s.uri(), "mongodb://localhost:4242");
            assert!(
                s.uri_with_random_db()
                    .starts_with("mongodb://localhost:4242/")
            );
            let dir = s.procs().nodes[0].db_dir.clone().unwrap();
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

        fn fake_args_mongod(dir: &Path, version_output: &str) -> PathBuf {
            let p = dir.join("mongod");
            fs::write(
                &p,
                format!(
                    "#!/bin/sh\n[ \"$1\" = --version ] && {{ echo '{version_output}'; exit 0; }}\n\
                     echo \"$@\" > {args}\necho 'waiting for connections on port 4141'\nexec sleep 30\n",
                    args = dir.join("args").display()
                ),
            )
            .unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        }

        #[test]
        fn storage_engine_follows_detected_version() {
            for (out, engine, version) in [
                ("db version v6.0.4", "ephemeralForTest", Some("6.0.4")),
                ("db version v7.0.14", "wiredTiger", Some("7.0.14")),
                ("garbage", "wiredTiger", None),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let bin = fake_args_mongod(dir.path(), out);
                let s = start_with_options(opts(bin)).unwrap();
                let args = fs::read_to_string(dir.path().join("args")).unwrap();
                assert!(
                    args.contains(&format!("--storageEngine {engine}")),
                    "{out}: {args}"
                );
                assert_eq!(s.version(), version);
                drop(s);
            }
        }

        #[test]
        fn extra_args_and_storage_engine_reach_mongod() {
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "db version v7.0.14");
            let o = opts(bin).storage_engine("inMemory").extra_args([
                "--notablescan",
                "--setParameter",
                "enableTestCommands=1",
            ]);
            let _s = start_with_options(o).unwrap();
            let args = fs::read_to_string(dir.path().join("args")).unwrap();
            assert!(args.contains("--storageEngine inMemory"), "{args}");
            assert!(
                args.trim_end()
                    .ends_with("--notablescan --setParameter enableTestCommands=1"),
                "{args}"
            );
        }

        #[test]
        fn credentials_uri_is_encoded() {
            let mut s = start_with_options(opts(fake_args_mongod(
                tempfile::tempdir().unwrap().keep().as_path(),
                "db version v7.0.14",
            )))
            .unwrap();
            assert_eq!(s.uri_with_credentials(), s.uri());
            s.credentials = Some(Credentials("ad min".into(), "p@ss/w:rd".into()));
            assert!(!format!("{s:?}").contains("p@ss"));
            assert_eq!(s.credentials(), Some(("ad min", "p@ss/w:rd")));
            let uri = s.uri_with_credentials();
            assert_eq!(
                uri,
                format!(
                    "mongodb://ad%20min:p%40ss%2Fw%3Ard@localhost:{}/?authSource=admin",
                    s.port()
                )
            );
        }

        #[test]
        fn credentials_uri_round_trips_through_the_driver() {
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "db version v7.0.14");
            let mut s = start_with_options(opts(bin)).unwrap();
            let (user, password) = ("u%41 +&ñ", "p%40ss%!$'()*,;=?#[]@:/");
            s.credentials = Some(Credentials(user.into(), password.into()));
            let parsed = mongodb::options::ClientOptions::parse(s.uri_with_credentials())
                .run()
                .unwrap()
                .credential
                .unwrap();
            assert_eq!(parsed.username.as_deref(), Some(user));
            assert_eq!(parsed.password.as_deref(), Some(password));
        }

        #[test]
        fn undetectable_partial_version_falls_back_to_wiredtiger() {
            // "6.0" alone would select ephemeralForTest, which 7.0+ lacks.
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "garbage");
            let s = start_with_options(opts(bin).mongo_version("6.0")).unwrap();
            let args = fs::read_to_string(dir.path().join("args")).unwrap();
            assert!(args.contains("--storageEngine wiredTiger"), "{args}");
            assert_eq!(s.version(), None);
        }

        #[test]
        fn partial_version_with_a_local_binary_is_detected() {
            // No catalog lookup for a local binary: its actual version wins.
            for partial in ["6.0", "6", "latest"] {
                let dir = tempfile::tempdir().unwrap();
                let bin = fake_args_mongod(dir.path(), "db version v6.0.4");
                let s = start_with_options(opts(bin).mongo_version(partial)).unwrap();
                assert_eq!(s.version(), Some("6.0.4"), "{partial}");
                let args = fs::read_to_string(dir.path().join("args")).unwrap();
                assert!(args.contains("--storageEngine ephemeralForTest"), "{args}");
            }
        }

        #[test]
        fn explicit_version_skips_detection() {
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "db version v7.0.14");
            let mut o = opts(bin);
            o.mongo_version = "6.0.4".into();
            let _s = start_with_options(o).unwrap();
            let args = fs::read_to_string(dir.path().join("args")).unwrap();
            assert!(args.contains("--storageEngine ephemeralForTest"), "{args}");
        }

        #[test]
        fn failure_includes_mongod_output() {
            let (_d, bin) =
                fake_mongod("echo 'boom: bad option'; echo 'shutting down with code:2'");
            let err = start_with_options(opts(bin)).unwrap_err().to_string();
            assert!(err.contains("server shut down"), "{err}");
            assert!(err.contains("boom: bad option"), "{err}");
        }

        #[test]
        fn missing_binary_is_reported_with_path() {
            let err = start_with_options(opts("/nonexistent/mongod".into()))
                .unwrap_err()
                .to_string();
            assert!(err.contains("/nonexistent/mongod"), "{err}");
        }

        #[test]
        fn is_running_tracks_mongod_exit_and_stop() {
            let (_d, bin) =
                fake_mongod("echo 'waiting for connections on port 4141'; sleep 0.3; exit 0");
            let s = start_with_options(opts(bin)).unwrap();
            assert!(s.is_running());
            let (watcher_pid, db_dir) = {
                let node = &s.procs().nodes[0];
                (
                    node.watcher.as_ref().unwrap().id(),
                    node.db_dir.clone().unwrap(),
                )
            };
            let deadline = Instant::now() + Duration::from_secs(5);
            while s.is_running() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(20));
            }
            assert!(!s.is_running(), "exit was not detected");
            // Detecting the exit reaps mongod, so its PID may be reused: the
            // watcher must be gone (it would kill that PID at process exit),
            // and the data directory released.
            let alive = |pid: u32| {
                Command::new("kill")
                    .args(["-0", &pid.to_string()])
                    .stderr(Stdio::null())
                    .status()
                    .unwrap()
                    .success()
            };
            assert!(!alive(watcher_pid), "watcher still armed");
            assert!(!db_dir.exists());
            assert_eq!(s.pid(), None);

            let (_d, bin) =
                fake_mongod("echo 'waiting for connections on port 4142'; exec sleep 30");
            let mut s = start_with_options(opts(bin)).unwrap();
            assert!(s.is_running());
            s.stop();
            assert!(!s.is_running());
        }

        #[test]
        fn exposes_pid_until_stopped() {
            let (_d, bin) =
                fake_mongod("echo 'waiting for connections on port 4040'; exec sleep 30");
            let mut s = start_with_options(opts(bin)).unwrap();
            assert!(s.pid().is_some());
            assert!(s.replica_set().is_none());
            s.stop();
            assert!(s.pid().is_none());
        }

        fn raw_script(dir: &Path, body: &str) -> PathBuf {
            let p = dir.join("mongod");
            fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
            fs::set_permissions(&p, fs::Permissions::from_mode(0o755)).unwrap();
            p
        }

        #[test]
        fn version_probe_shares_startup_budget() {
            for body in [
                // Stalls on --version
                "exec sleep 30",
                // Exits, but a background child keeps stdout open
                "[ \"$1\" = --version ] && { sleep 30 & echo 'db version v7.0.14'; exit 0; }\nexec sleep 30",
            ] {
                let dir = tempfile::tempdir().unwrap();
                let mut o = opts(raw_script(dir.path(), body));
                o.startup_timeout = Duration::from_millis(500);
                let start = Instant::now();
                let r = start_with_options(o);
                assert!(matches!(r, Err(Error::StartupTimeout)), "{body}: {r:?}");
                assert!(
                    start.elapsed() < Duration::from_secs(3),
                    "{body}: {:?}",
                    start.elapsed()
                );
            }
        }

        /// A fake mongod running `trap` before reporting it is ready.
        fn trapping_mongod(trap: &str) -> (tempfile::TempDir, PathBuf) {
            fake_mongod(&format!(
                "{trap}\necho 'waiting for connections on port 4141'\nwhile :; do sleep 0.05; done"
            ))
        }

        #[test]
        fn stop_and_drop_let_mongod_handle_sigterm() {
            for stop in [true, false] {
                let dir = tempfile::tempdir().unwrap();
                let marker = dir.path().join("terminated");
                let (_d, bin) =
                    trapping_mongod(&format!("trap 'echo > {}; exit 0' TERM", marker.display()));
                let mut s = start_with_options(opts(bin)).unwrap();
                let start = Instant::now();
                if stop {
                    s.stop();
                    // Well within the grace period: it was not waited out.
                    assert!(start.elapsed() < Duration::from_secs(3));
                }
                drop(s);
                assert!(marker.exists(), "stop: {stop}");
            }
        }

        #[test]
        fn kills_mongod_ignoring_sigterm_after_grace_period() {
            let short = Duration::from_millis(200);
            let long = Duration::from_secs(30);
            // (shutdown_timeout, stop() instead of drop, expected wait)
            for (timeout, stop, grace) in [
                (short, true, short),
                (short, false, short),
                (long, false, DROP_GRACE),
            ] {
                let (_d, bin) = trapping_mongod("trap '' TERM");
                let mut s = start_with_options(opts(bin).shutdown_timeout(timeout)).unwrap();
                let pid = Pid::from_raw(s.pid().unwrap() as i32).unwrap();
                let start = Instant::now();
                if stop {
                    s.stop();
                }
                drop(s);
                let elapsed = start.elapsed();
                assert!(
                    elapsed >= grace && elapsed < grace + Duration::from_secs(2),
                    "{timeout:?}, stop: {stop}: {elapsed:?}"
                );
                // Killed and reaped.
                assert!(rustix::process::test_kill_process(pid).is_err());
            }
        }

        #[test]
        fn uris_list_every_member() {
            let dir = tempfile::tempdir().unwrap();
            let bin = fake_args_mongod(dir.path(), "db version v7.0.14");
            let mut s = start_with_options(opts(bin)).unwrap();
            s.hosts = vec![1, 2, 3];
            s.replica_set = Some("rs0".into());
            let hosts = "localhost:1,localhost:2,localhost:3";
            assert_eq!(s.uri(), format!("mongodb://{hosts}/?replicaSet=rs0"));
            let uri = s.uri_with_random_db();
            let db = uri
                .strip_prefix(&format!("mongodb://{hosts}/"))
                .and_then(|u| u.strip_suffix("?replicaSet=rs0"));
            assert!(db.is_some_and(|db| !db.is_empty()), "{uri}");
            s.credentials = Some(Credentials("u".into(), "p".into()));
            assert_eq!(
                s.uri_with_credentials(),
                format!("mongodb://u:p@{hosts}/?authSource=admin&replicaSet=rs0")
            );
        }

        #[test]
        fn a_member_failing_to_start_stops_the_others() {
            let dir = tempfile::tempdir().unwrap();
            // The third process exits; the others report they are ready.
            let bin = raw_script(
                dir.path(),
                &format!(
                    "cd {}\nfor n in 1 2 3; do mkdir $n 2>/dev/null && break; done\n\
                     [ $n = 3 ] && exit 1\necho $$ > $n/pid; echo \"$2\" > $n/dbpath\n\
                     echo 'waiting for connections on port 4141'\nexec sleep 30",
                    dir.path().display()
                ),
            );
            let mut o = opts(bin).replica_set_members(3);
            o.mongo_version = "7.0.14".into();
            let err = start_with_options(o).unwrap_err();
            assert!(err.to_string().contains("exited before startup"), "{err}");
            for n in ["1", "2"] {
                let read = |f: &str| fs::read_to_string(dir.path().join(n).join(f)).unwrap();
                let pid = Pid::from_raw(read("pid").trim().parse().unwrap()).unwrap();
                assert!(rustix::process::test_kill_process(pid).is_err());
                assert!(!Path::new(read("dbpath").trim()).exists());
            }
        }

        #[test]
        fn rejects_topologies_mongod_cannot_run() {
            let opts = || opts("/nonexistent/mongod".into());
            let err = start_with_options(opts().replica_set_members(8)).unwrap_err();
            assert!(err.to_string().contains("up to 7 members"), "{err}");
            let err = start_with_options(opts().sharded(1).auth(true)).unwrap_err();
            assert!(matches!(err, Error::Sharding(_)), "{err}");
            let err = start_with_options(opts().sharded(1)).unwrap_err();
            assert!(err.to_string().contains("mongos"), "{err}");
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
