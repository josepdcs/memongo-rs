//! Resolving partial MongoDB versions (`"8.0"`, `"9"`, `"latest"`) with
//! MongoDB's download catalog.
//!
//! The newest production release in the requested series whose build for
//! this host exists is picked. Existence is checked by looking up the URL
//! memongo would download in the catalog: `current.json` (the latest patch
//! of each maintained series, ~0.5 MB) first, then `full.json` (every
//! release, ~50 MB), then a few direct requests to cover catalog gaps.
//! Catalogs are cached in the cache directory as compact indexes and
//! revalidated with their ETag once a day; when offline, stale indexes and
//! then cached binaries are used.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use regex::Regex;
use reqwest::StatusCode;
use reqwest::header::{ETAG, IF_NONE_MATCH};
use serde::Deserialize;

use super::get_or_download::{DeadlineReader, directory_name_for_url, http_client};
use super::{DOWNLOAD_BASE_URL, mirrored};
use crate::error::{Error, Result};
use crate::process::exe;
use crate::trace::TARGET;
use tracing::{debug, info, warn};

pub(crate) const CURRENT_CATALOG_URL: &str = "https://downloads.mongodb.org/current.json";
pub(crate) const FULL_CATALOG_URL: &str = "https://downloads.mongodb.org/full.json";

/// How long a cached catalog index is used without revalidating it.
const TTL: Duration = Duration::from_secs(24 * 60 * 60);
/// Newest candidates checked with direct requests when no catalog lists a
/// build for this host.
const PROBES: usize = 5;
/// Releases checked on a download mirror before giving up: more than
/// [`PROBES`], since a mirror may lag several releases behind.
const MIRROR_PROBES: usize = 20;
const INDEX_HEADER: &str = "# memongo catalog index v1";

type Version = [u32; 3];

/// A requested version: exact, or a series to pick the newest release from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VersionSpec {
    Exact,
    Major(u32),
    Minor(u32, u32),
    Latest,
}

impl VersionSpec {
    pub(crate) fn parse(s: &str) -> Option<Self> {
        if s == "latest" {
            return Some(VersionSpec::Latest);
        }
        let parts = s
            .split('.')
            .map(|p| p.parse::<u32>().ok())
            .collect::<Option<Vec<_>>>()?;
        match parts[..] {
            [major] => Some(VersionSpec::Major(major)),
            [major, minor] => Some(VersionSpec::Minor(major, minor)),
            [_, _, _] => Some(VersionSpec::Exact),
            _ => None,
        }
    }

    fn matches(self, v: Version) -> bool {
        match self {
            VersionSpec::Exact => false,
            VersionSpec::Major(major) => v[0] == major,
            VersionSpec::Minor(major, minor) => v[..2] == [major, minor],
            VersionSpec::Latest => true,
        }
    }
}

/// Whether `version` names an exact release (`x.y.z`).
pub(crate) fn is_exact(version: &str) -> bool {
    VersionSpec::parse(version) == Some(VersionSpec::Exact)
}

fn parse_version(s: &str) -> Option<Version> {
    let mut parts = s.split('.').map(|p| p.parse::<u32>().ok());
    let v = [parts.next()??, parts.next()??, parts.next()??];
    parts.next().is_none().then_some(v)
}

fn format_version(v: Version) -> String {
    format!("{}.{}.{}", v[0], v[1], v[2])
}

/// Production releases and the community tarball URLs listed for each.
#[derive(Debug, Default, PartialEq)]
pub(crate) struct Catalog(BTreeMap<Version, Vec<String>>);

impl Catalog {
    /// Parses MongoDB's catalog JSON, keeping production releases and their
    /// community (`fastdl.mongodb.org`) tarballs only.
    pub(crate) fn from_json(r: impl Read) -> Result<Catalog> {
        #[derive(Deserialize)]
        struct Raw {
            versions: Vec<RawVersion>,
        }
        #[derive(Deserialize)]
        struct RawVersion {
            version: String,
            #[serde(default)]
            production_release: bool,
            #[serde(default)]
            downloads: Vec<RawDownload>,
        }
        #[derive(Deserialize)]
        struct RawDownload {
            archive: Option<RawArchive>,
        }
        #[derive(Deserialize)]
        struct RawArchive {
            url: String,
        }

        let raw: Raw = serde_json::from_reader(BufReader::new(r))
            .map_err(|e| Error::Download(format!("error parsing MongoDB's catalog: {e}")))?;
        let mut catalog = BTreeMap::new();
        for v in raw.versions.into_iter().filter(|v| v.production_release) {
            let Some(version) = parse_version(&v.version) else {
                continue;
            };
            let urls = v
                .downloads
                .into_iter()
                .filter_map(|d| d.archive.map(|a| a.url))
                .filter(|u| {
                    u.starts_with("https://fastdl.mongodb.org/")
                        && (u.ends_with(".tgz") || u.ends_with(".zip"))
                })
                .collect();
            catalog.insert(version, urls);
        }
        Ok(Catalog(catalog))
    }

    /// The newest release matching `spec` that [`lists`](Self::lists) a build
    /// for this host.
    fn pick(&self, spec: VersionSpec, url_for: &dyn Fn(&str) -> Option<String>) -> Option<Version> {
        self.versions(spec).find(|&v| self.lists(v, url_for))
    }

    /// Whether `url_for(v)` (the URL memongo would download on this host,
    /// possibly on a mirror) is listed for `v`.
    fn lists(&self, v: Version, url_for: &dyn Fn(&str) -> Option<String>) -> bool {
        let Some(url) = url_for(&format_version(v)).and_then(|u| url::Url::parse(&u).ok()) else {
            return false;
        };
        // The catalog lists upstream URLs: compare the paths only.
        self.0.get(&v).is_some_and(|urls| {
            urls.iter().any(|u| {
                u.strip_prefix(DOWNLOAD_BASE_URL)
                    .is_some_and(|path| url.path().ends_with(path))
            })
        })
    }

    fn versions(&self, spec: VersionSpec) -> impl Iterator<Item = Version> + '_ {
        self.0
            .keys()
            .rev()
            .copied()
            .filter(move |&v| spec.matches(v))
    }

    fn write_index(&self, w: &mut impl Write, etag: Option<&str>) -> std::io::Result<()> {
        writeln!(w, "{INDEX_HEADER}")?;
        writeln!(w, "etag {}", etag.unwrap_or("-"))?;
        for (&v, urls) in &self.0 {
            let version = format_version(v);
            writeln!(w, "{version}")?;
            for url in urls {
                writeln!(w, "{version} {url}")?;
            }
        }
        Ok(())
    }

    /// Reads an index written by `write_index`: `(catalog, etag)`.
    fn read_index(r: impl Read) -> Option<(Catalog, Option<String>)> {
        let mut lines = BufReader::new(r).lines();
        if lines.next()?.ok()? != INDEX_HEADER {
            return None;
        }
        let etag = lines.next()?.ok()?.strip_prefix("etag ")?.to_string();
        let mut catalog: BTreeMap<Version, Vec<String>> = BTreeMap::new();
        for line in lines {
            let line = line.ok()?;
            let (version, url) = match line.split_once(' ') {
                Some((v, url)) => (v, Some(url)),
                None => (line.as_str(), None),
            };
            let urls = catalog.entry(parse_version(version)?).or_default();
            urls.extend(url.map(str::to_string));
        }
        Some((Catalog(catalog), (etag != "-").then_some(etag)))
    }
}

/// Resolves `version` to an exact release for this host: exact versions are
/// returned as is, without any network access; `"x.y"`, `"x"` and
/// `"latest"` pick the newest matching release whose build for this host
/// exists. With a `mirror`, existence is checked there; the catalog itself
/// always comes from MongoDB. Results are memoized for the life of the
/// process.
pub(crate) fn resolve_version(
    version: &str,
    cache_dir: &Path,
    timeout: Duration,
    mirror: Option<&str>,
) -> Result<String> {
    let url_for = |v: &str| {
        let url = super::make_download_spec(v).ok()?.download_url();
        Some(mirrored(url, mirror))
    };
    let sources = [CURRENT_CATALOG_URL, FULL_CATALOG_URL];
    resolve_for_mirror(
        version, cache_dir, timeout, mirror, &sources, &url_for, &probe,
    )
}

/// Resolutions per `(version, cache dir, mirror)`. Each entry is locked while
/// it is being resolved, so concurrent first callers wait for one result
/// instead of resolving independently (and possibly differently).
type Resolved = Mutex<HashMap<ResolvedKey, Arc<Mutex<Option<String>>>>>;
type ResolvedKey = (String, PathBuf, Option<String>);
static RESOLVED: LazyLock<Resolved> = LazyLock::new(Default::default);

/// [`resolve_version`] with injectable catalog URLs, URL derivation and
/// existence check, for tests.
fn resolve_for_mirror(
    version: &str,
    cache_dir: &Path,
    timeout: Duration,
    mirror: Option<&str>,
    sources: &[&str],
    url_for: &dyn Fn(&str) -> Option<String>,
    exists: &dyn Fn(&str, Duration) -> bool,
) -> Result<String> {
    let unsupported = |msg: String| Error::UnsupportedMongoVersion {
        version: version.to_string(),
        msg,
    };
    let spec = VersionSpec::parse(version).ok_or_else(|| {
        unsupported(
            "expected an exact version (\"x.y.z\"), a series (\"x.y\" or \"x\") or \"latest\""
                .into(),
        )
    })?;
    if spec == VersionSpec::Exact {
        return Ok(version.to_string());
    }
    let entry = RESOLVED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry((
            version.to_string(),
            cache_dir.to_path_buf(),
            mirror.map(str::to_string),
        ))
        .or_default()
        .clone();
    let mut memo = entry.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(v) = &*memo {
        return Ok(v.clone());
    }

    let resolved = match mirror {
        Some(_) => newest_on_mirror(spec, cache_dir, timeout, sources, url_for, exists)
            .or_else(|| newest_cached_binary(spec, cache_dir, url_for)),
        None => resolve_uncached(spec, cache_dir, timeout, sources, url_for, exists),
    };
    let resolved = resolved.ok_or_else(|| {
        unsupported(
            "no matching MongoDB release with a build for this system was found \
             (or MongoDB's catalog or the download mirror is unreachable and no matching \
             binary is cached); pass an exact version, download_url or mongod_bin"
                .into(),
        )
    })?;
    info!(target: TARGET, "Resolved MongoDB version \"{version}\" to {resolved}");
    *memo = Some(resolved.clone());
    Ok(resolved)
}

/// A release listed by the catalog may be missing from a mirror: picks the
/// newest one that is cached or that the mirror serves, checking at most
/// [`MIRROR_PROBES`] of them.
fn newest_on_mirror(
    spec: VersionSpec,
    cache_dir: &Path,
    timeout: Duration,
    sources: &[&str],
    url_for: &dyn Fn(&str) -> Option<String>,
    exists: &dyn Fn(&str, Duration) -> bool,
) -> Option<String> {
    let deadline = Instant::now() + timeout;
    let available = |v: Version| {
        url_for(&format_version(v)).is_some_and(|url| {
            is_cached(cache_dir, &url)
                || exists(&url, deadline.saturating_duration_since(Instant::now()))
        })
    };
    let mut catalogs = sources
        .iter()
        .filter_map(|source| load(source, cache_dir, timeout));

    // The common case, without loading the other (much larger) catalogs.
    let first = catalogs.next()?;
    let newest = first.versions(spec).next();
    if let Some(v) = newest
        && available(v)
    {
        return Some(format_version(v));
    }

    let catalogs: Vec<Catalog> = std::iter::once(first).chain(catalogs).collect();
    let newest_listed = catalogs.iter().filter_map(|c| c.pick(spec, url_for)).max();
    // As without a mirror, releases newer than the listed ones are also
    // checked, in case the catalogs omit their build.
    let candidates: BTreeSet<Version> = catalogs
        .iter()
        .flat_map(|c| {
            c.versions(spec)
                .filter(|&v| Some(v) > newest_listed || c.lists(v, url_for))
        })
        .filter(|&v| Some(v) != newest)
        .collect();
    candidates
        .into_iter()
        .rev()
        .take(MIRROR_PROBES)
        .find(|&v| available(v))
        .map(format_version)
}

/// Whether the binary downloaded from `url` is in the cache.
fn is_cached(cache_dir: &Path, url: &str) -> bool {
    directory_name_for_url(url).is_ok_and(|dir| cache_dir.join(dir).join(exe("mongod")).exists())
}

fn resolve_uncached(
    spec: VersionSpec,
    cache_dir: &Path,
    timeout: Duration,
    sources: &[&str],
    url_for: &dyn Fn(&str) -> Option<String>,
    exists: &dyn Fn(&str, Duration) -> bool,
) -> Option<String> {
    let mut best: Option<Version> = None;
    let mut candidates = Vec::new();
    let mut any_catalog = false;
    for source in sources {
        let Some(catalog) = load(source, cache_dir, timeout) else {
            continue;
        };
        any_catalog = true;
        best = best.max(catalog.pick(spec, url_for));
        // Newer matching releases without a build for this host: a more
        // complete catalog may list one (e.g. an older patch of a newer
        // series), so the match so far is only a lower bound.
        let newer: Vec<Version> = catalog.versions(spec).filter(|&v| Some(v) > best).collect();
        if newer.is_empty() && best.is_some() {
            break;
        }
        candidates.extend(newer);
    }

    // The catalogs do not list every build that exists: check the newest
    // candidates newer than the best match directly, keeping that match as
    // the fallback.
    candidates.retain(|&v| Some(v) > best);
    candidates.sort_unstable_by(|a, b| b.cmp(a));
    candidates.dedup();
    for v in candidates.into_iter().take(PROBES) {
        let version = format_version(v);
        if let Some(url) = url_for(&version)
            && exists(&url, timeout)
        {
            return Some(version);
        }
    }
    if let Some(v) = best {
        return Some(format_version(v));
    }

    // Last resort, e.g. offline with a stale catalog lacking that series.
    if !any_catalog {
        warn!(
            target: TARGET,
            "MongoDB's catalog is unreachable; looking for a cached mongod binary"
        );
    }
    newest_cached_binary(spec, cache_dir, url_for)
}

/// The newest version matching `spec` whose binary for this host is in the
/// download cache.
fn newest_cached_binary(
    spec: VersionSpec,
    cache_dir: &Path,
    url_for: &dyn Fn(&str) -> Option<String>,
) -> Option<String> {
    static CACHED: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"[-_](\d+)_(\d+)_(\d+)_(?:tgz|zip)_[0-9a-f]{10}$").expect("valid regex")
    });
    fs::read_dir(cache_dir)
        .ok()?
        .filter_map(|e| {
            let e = e.ok()?;
            let name = e.file_name().into_string().ok()?;
            let c = CACHED.captures(&name)?;
            let v = [c[1].parse().ok()?, c[2].parse().ok()?, c[3].parse().ok()?];
            // Only a binary that is exactly what would be downloaded here.
            let url = url_for(&format_version(v))?;
            let expected = directory_name_for_url(&url).ok()?;
            (spec.matches(v) && name == expected && e.path().join(exe("mongod")).exists())
                .then_some(v)
        })
        .max()
        .map(format_version)
}

fn index_path(cache_dir: &Path, source: &str) -> PathBuf {
    let name = source.rsplit('/').next().unwrap_or(source);
    let name = name.strip_suffix(".json").unwrap_or(name);
    cache_dir.join(format!("catalog-{name}.idx"))
}

/// The catalog at `source`: from a fresh index, else downloaded (or
/// revalidated) and indexed, else from a stale index.
fn load(source: &str, cache_dir: &Path, timeout: Duration) -> Option<Catalog> {
    let path = index_path(cache_dir, source);
    let cached = fs::File::open(&path).ok().and_then(|f| {
        let fresh = f
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| SystemTime::now().duration_since(t).ok())
            .is_some_and(|age| age < TTL);
        Catalog::read_index(f).map(|(catalog, etag)| (catalog, etag, fresh))
    });
    if let Some((catalog, _, true)) = cached {
        return Some(catalog);
    }
    let (stale, etag) = match cached {
        Some((catalog, etag, _)) => (Some(catalog), etag),
        None => (None, None),
    };
    match fetch(source, etag.as_deref(), timeout) {
        Ok(Fetched::NotModified) => {
            debug!(target: TARGET, "{source} is unchanged");
            touch(&path);
            stale
        }
        Ok(Fetched::Catalog(catalog, etag)) => {
            debug!(target: TARGET, "downloaded {source}");
            if let Err(e) = save_index(&path, &catalog, etag.as_deref()) {
                warn!(target: TARGET, "error caching {source}: {e}");
            }
            Some(catalog)
        }
        Err(e) => {
            warn!(target: TARGET, "error downloading {source}: {e}");
            stale
        }
    }
}

enum Fetched {
    NotModified,
    Catalog(Catalog, Option<String>),
}

fn fetch(source: &str, etag: Option<&str>, timeout: Duration) -> Result<Fetched> {
    let client = http_client()?;
    let mut req = client
        .get(source)
        .timeout(Duration::from_secs(60).min(timeout));
    if let Some(etag) = etag {
        req = req.header(IF_NONE_MATCH, etag);
    }
    let resp = req
        .send()
        .map_err(|e| Error::Download(format!("error getting {source}: {e}")))?;
    match resp.status() {
        StatusCode::NOT_MODIFIED => Ok(Fetched::NotModified),
        s if s.is_success() => {
            let etag = resp
                .headers()
                .get(ETAG)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let catalog = Catalog::from_json(DeadlineReader::new(resp, timeout))?;
            Ok(Fetched::Catalog(catalog, etag))
        }
        s => Err(Error::Download(format!(
            "HTTP request for {source} failed with status code {}",
            s.as_u16()
        ))),
    }
}

/// Writes atomically, so concurrent readers never see a partial index.
fn save_index(path: &Path, catalog: &Catalog, etag: Option<&str>) -> std::io::Result<()> {
    let dir = path.parent().unwrap_or(Path::new("."));
    fs::create_dir_all(dir)?;
    let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
    let mut w = std::io::BufWriter::new(tmp.as_file_mut());
    catalog.write_index(&mut w, etag)?;
    // Surface write errors (e.g. a full disk) before replacing the old index.
    w.flush()?;
    drop(w);
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(())
}

fn touch(path: &Path) {
    if let Ok(f) = fs::File::options().write(true).open(path) {
        let _ = f.set_modified(SystemTime::now());
    }
}

/// Whether `url` exists, with a `HEAD` request.
fn probe(url: &str, timeout: Duration) -> bool {
    http_client()
        .and_then(|c| {
            c.head(url)
                .timeout(Duration::from_secs(30).min(timeout))
                .send()
                .map_err(|e| Error::Download(e.to_string()))
        })
        .is_ok_and(|r| r.status().is_success())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const T: Duration = Duration::from_secs(10);

    /// A catalog in MongoDB's format; each `(version, production, hosts)`
    /// lists the hosts (`u2404`, `u2204`, ...) it has builds for.
    fn json(versions: &[(&str, bool, &[&str])]) -> String {
        let versions: Vec<String> = versions
            .iter()
            .map(|(v, prod, hosts)| {
                let downloads: Vec<String> = hosts
                    .iter()
                    .map(|h| format!(r#"{{"arch":"x","archive":{{"url":"{}"}}}}"#, url(h, v)))
                    .chain([format!(
                        r#"{{"archive":{{"url":"https://downloads.mongodb.com/linux/mongodb-linux-x86_64-enterprise-{v}.tgz"}}}}"#
                    )])
                    .collect();
                format!(
                    r#"{{"version":"{v}","production_release":{prod},"notes":"x","downloads":[{}]}}"#,
                    downloads.join(",")
                )
            })
            .collect();
        format!(r#"{{"versions":[{}]}}"#, versions.join(","))
    }

    fn url(host: &str, v: &str) -> String {
        format!("https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-{host}-{v}.tgz")
    }

    /// URL derivation for a fake host.
    fn on(host: &'static str) -> impl Fn(&str) -> Option<String> {
        move |v| Some(url(host, v))
    }

    fn catalog(versions: &[(&str, bool, &[&str])]) -> Catalog {
        Catalog::from_json(json(versions).as_bytes()).unwrap()
    }

    const FIXTURE: &[(&str, bool, &[&str])] = &[
        ("9.0.9", true, &["u2604", "u2404"]),
        ("9.0.4", true, &["u2604", "u2404"]),
        ("9.0.2", true, &["u2404"]),
        ("8.0.40", true, &["u2404", "u2204"]),
        ("8.0.5", true, &["u2404", "u2204", "u2004"]),
        ("8.1.0-rc1", false, &["u2404"]),
        ("8.2.0", false, &["u2404"]),
        ("7.0.14", true, &["u2204", "u2004"]),
    ];

    #[test]
    fn parses_specs() {
        assert_eq!(VersionSpec::parse("8.0.4"), Some(VersionSpec::Exact));
        assert_eq!(VersionSpec::parse("8.0"), Some(VersionSpec::Minor(8, 0)));
        assert_eq!(VersionSpec::parse("9"), Some(VersionSpec::Major(9)));
        assert_eq!(VersionSpec::parse("latest"), Some(VersionSpec::Latest));
        for bad in ["", "8.x", "8.0.4.1", "8.0.4-rc1", "Latest", "v8"] {
            assert_eq!(VersionSpec::parse(bad), None, "{bad}");
        }
        assert!(is_exact("7.0.14") && !is_exact("7.0") && !is_exact("latest"));
    }

    #[test]
    fn keeps_production_community_tarballs_only() {
        let c = catalog(FIXTURE);
        let versions: Vec<_> = c.0.keys().map(|&v| format_version(v)).collect();
        assert_eq!(
            versions,
            ["7.0.14", "8.0.5", "8.0.40", "9.0.2", "9.0.4", "9.0.9"]
        );
        assert_eq!(
            c.0[&[9, 0, 9]],
            [url("u2604", "9.0.9"), url("u2404", "9.0.9")]
        );
    }

    #[test]
    fn picks_the_newest_release_with_a_build_for_this_host() {
        let c = catalog(FIXTURE);
        let pick = |spec: &str, host| {
            c.pick(VersionSpec::parse(spec).unwrap(), &on(host))
                .map(format_version)
        };
        assert_eq!(pick("8.0", "u2404").as_deref(), Some("8.0.40"));
        assert_eq!(pick("8", "u2404").as_deref(), Some("8.0.40"));
        assert_eq!(pick("latest", "u2404").as_deref(), Some("9.0.9"));
        assert_eq!(pick("9", "u2604").as_deref(), Some("9.0.9"));
        // Newer patches dropped Ubuntu 20.04: fall back within the series.
        assert_eq!(pick("8.0", "u2004").as_deref(), Some("8.0.5"));
        assert_eq!(pick("latest", "u2004").as_deref(), Some("8.0.5"));
        // No build of that series for that host.
        assert_eq!(pick("9.0", "u2004"), None);
        assert_eq!(pick("6.0", "u2404"), None);
    }

    #[test]
    fn index_round_trips() {
        let c = catalog(FIXTURE);
        let mut buf = Vec::new();
        c.write_index(&mut buf, Some("\"abc\"")).unwrap();
        let (read, etag) = Catalog::read_index(&buf[..]).unwrap();
        assert_eq!(read, c);
        assert_eq!(etag.as_deref(), Some("\"abc\""));

        buf.clear();
        c.write_index(&mut buf, None).unwrap();
        assert_eq!(Catalog::read_index(&buf[..]).unwrap().1, None);
        assert!(Catalog::read_index(&b"garbage\n"[..]).is_none());
    }

    /// Serves `body` (with an ETag) to every request; answers 304 to
    /// matching `If-None-Match`. Counts full responses.
    fn serve(name: &str, body: String) -> (String, Arc<AtomicUsize>) {
        serve_seq(name, vec![body], Duration::ZERO)
    }

    /// Like `serve`, but the n-th full response is `bodies[n]` (the last one
    /// repeats), sent after `delay`.
    fn serve_seq(name: &str, bodies: Vec<String>, delay: Duration) -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let served = Arc::new(AtomicUsize::new(0));
        let count = served.clone();
        let bodies = Arc::new(bodies);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let (count, bodies) = (count.clone(), bodies.clone());
                std::thread::spawn(move || {
                    let mut stream = stream.unwrap();
                    let mut req = String::new();
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap() == 0 || line == "\r\n" {
                            break;
                        }
                        req.push_str(&line);
                    }
                    let resp = if req.to_lowercase().contains("if-none-match: \"v0\"") {
                        "HTTP/1.1 304 Not Modified\r\nETag: \"v0\"\r\nContent-Length: 0\r\n\r\n"
                            .into()
                    } else {
                        let n = count.fetch_add(1, Ordering::SeqCst);
                        let body = &bodies[n.min(bodies.len() - 1)];
                        format!(
                            "HTTP/1.1 200 OK\r\nETag: \"v{n}\"\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        )
                    };
                    std::thread::sleep(delay);
                    let _ = stream.write_all(resp.as_bytes());
                });
            }
        });
        (format!("http://{addr}/{name}.json"), served)
    }

    fn no_probe(_: &str, _: Duration) -> bool {
        panic!("unexpected probe")
    }

    #[test]
    fn downloads_caches_and_revalidates_the_catalog() {
        let (source, served) = serve("current", json(FIXTURE));
        let cache = tempfile::tempdir().unwrap();
        let resolve =
            |v: &str| resolve_with(v, cache.path(), T, &[&source], &on("u2404"), &no_probe);
        assert_eq!(resolve("8.0").unwrap(), "8.0.40");
        assert_eq!(served.load(Ordering::SeqCst), 1);

        // A fresh index is used without any request.
        assert_eq!(resolve("9").unwrap(), "9.0.9");
        assert_eq!(served.load(Ordering::SeqCst), 1);

        // Once stale, it is revalidated: 304, no new download.
        let idx = index_path(cache.path(), &source);
        let old = SystemTime::now() - TTL - Duration::from_secs(60);
        fs::File::options()
            .append(true)
            .open(&idx)
            .unwrap()
            .set_modified(old)
            .unwrap();
        assert_eq!(resolve("latest").unwrap(), "9.0.9");
        assert_eq!(served.load(Ordering::SeqCst), 1);
        let age = fs::metadata(&idx).unwrap().modified().unwrap();
        assert!(age > old, "index was not refreshed");
    }

    #[test]
    fn exact_versions_need_no_catalog() {
        let cache = tempfile::tempdir().unwrap();
        let unreachable = ["http://127.0.0.1:9/current.json"];
        let v = resolve_with(
            "7.0.14",
            cache.path(),
            T,
            &unreachable,
            &on("u2404"),
            &no_probe,
        );
        assert_eq!(v.unwrap(), "7.0.14");
        assert!(fs::read_dir(cache.path()).unwrap().next().is_none());
    }

    #[test]
    fn falls_back_to_the_next_catalog_then_to_probes() {
        let (current, _) = serve("current", json(&[("9.0.9", true, &["u2404"])]));
        let (full, _) = serve("full", json(FIXTURE));
        let cache = tempfile::tempdir().unwrap();
        // Not in the first catalog, found in the second.
        let v = resolve_with(
            "7.0",
            cache.path(),
            T,
            &[&current, &full],
            &on("u2004"),
            &no_probe,
        );
        assert_eq!(v.unwrap(), "7.0.14");

        // Listed nowhere for this host: probe the newest candidates.
        let probed = RefCell::new(Vec::new());
        let exists = |u: &str, _: Duration| {
            probed.borrow_mut().push(u.to_string());
            u.contains("9.0.4")
        };
        let v = resolve_with(
            "9.0",
            cache.path(),
            T,
            &[&current, &full],
            &on("amzn2"),
            &exists,
        );
        assert_eq!(v.unwrap(), "9.0.4");
        assert_eq!(
            *probed.borrow(),
            [url("amzn2", "9.0.9"), url("amzn2", "9.0.4")]
        );

        let err = resolve_with(
            "6.0",
            cache.path(),
            T,
            &[&current, &full],
            &on("amzn2"),
            &|_, _| false,
        );
        assert!(
            matches!(err, Err(Error::UnsupportedMongoVersion { .. })),
            "{err:?}"
        );
    }

    #[test]
    fn offline_uses_a_stale_index_then_cached_binaries() {
        let cache = tempfile::tempdir().unwrap();
        let unreachable = "http://127.0.0.1:9/current.json";

        // A stale index is better than nothing.
        let idx = index_path(cache.path(), unreachable);
        save_index(&idx, &catalog(FIXTURE), None).unwrap();
        fs::File::options()
            .append(true)
            .open(&idx)
            .unwrap()
            .set_modified(SystemTime::now() - TTL - Duration::from_secs(60))
            .unwrap();
        let v = resolve_with(
            "8.0",
            cache.path(),
            T,
            &[unreachable],
            &on("u2404"),
            &no_probe,
        );
        assert_eq!(v.unwrap(), "8.0.40");
        fs::remove_file(&idx).unwrap();

        // No catalog at all: the newest matching binary for this host.
        let host = on("u2204");
        for (v, h) in [
            ("8.0.5", &host as &dyn Fn(&str) -> Option<String>),
            ("8.0.40", &on("u2404")),
            ("7.0.14", &host),
        ] {
            let dir = cache
                .path()
                .join(directory_name_for_url(&h(v).unwrap()).unwrap());
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join(exe("mongod")), "").unwrap();
        }
        let v = resolve_with("8", cache.path(), T, &[unreachable], &host, &no_probe);
        // 8.0.40 is cached for another host only.
        assert_eq!(v.unwrap(), "8.0.5");
        let err = resolve_with("9", cache.path(), T, &[unreachable], &host, &no_probe);
        assert!(err.is_err());
    }

    #[test]
    fn concurrent_first_callers_get_the_same_version() {
        // The catalog changes between the two downloads it would serve.
        let (source, served) = serve_seq(
            "current",
            vec![
                json(&[("8.0.5", true, &["u2404"])]),
                json(&[("8.0.40", true, &["u2404"])]),
            ],
            Duration::from_millis(300),
        );
        let cache = tempfile::tempdir().unwrap();
        let barrier = std::sync::Barrier::new(2);
        let results: Vec<String> = std::thread::scope(|s| {
            let handles: Vec<_> = (0..2)
                .map(|_| {
                    s.spawn(|| {
                        barrier.wait();
                        resolve_with("8.0", cache.path(), T, &[&source], &on("u2404"), &no_probe)
                            .unwrap()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(results[0], results[1]);
        assert_eq!(served.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_newer_series_in_the_full_catalog_wins() {
        // current.json: the newest 8.0 patch has no build for this host...
        let (current, _) = serve_seq(
            "current",
            vec![json(&[
                ("8.0.40", true, &["other"]),
                ("7.0.14", true, &["u2004"]),
            ])],
            Duration::ZERO,
        );
        // ...but an older 8.0 patch in full.json does.
        let (full, full_served) = serve_seq(
            "full",
            vec![json(&[
                ("8.0.40", true, &["other"]),
                ("8.0.5", true, &["u2004"]),
                ("7.0.14", true, &["u2004"]),
            ])],
            Duration::ZERO,
        );
        let cache = tempfile::tempdir().unwrap();
        // 8.0.40 is probed for this host and does not exist.
        let resolve = |v: &str| {
            resolve_with(
                v,
                cache.path(),
                T,
                &[&current, &full],
                &on("u2004"),
                &|_, _| false,
            )
            .unwrap()
        };
        assert_eq!(resolve("latest"), "8.0.5");
        assert_eq!(resolve("8"), "8.0.5");
        assert_eq!(full_served.load(Ordering::SeqCst), 1);

        // When the first catalog's match is the newest candidate, the full
        // catalog is not needed.
        let (only_current, _) = serve_seq(
            "current",
            vec![json(&[("8.0.40", true, &["u2404"])])],
            Duration::ZERO,
        );
        let (unused_full, unused) = serve_seq("full", vec![json(FIXTURE)], Duration::ZERO);
        let cache = tempfile::tempdir().unwrap();
        let v = resolve_with(
            "latest",
            cache.path(),
            T,
            &[&only_current, &unused_full],
            &on("u2404"),
            &no_probe,
        );
        assert_eq!(v.unwrap(), "8.0.40");
        assert_eq!(unused.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn newer_builds_missing_from_the_catalogs_are_probed() {
        // Both catalogs list 8.0.5 for this host but omit its 8.0.40 build,
        // which exists.
        let listed = json(&[("8.0.40", true, &["other"]), ("8.0.5", true, &["u2004"])]);
        let (current, _) = serve_seq("current", vec![listed.clone()], Duration::ZERO);
        let (full, _) = serve_seq("full", vec![listed], Duration::ZERO);
        let cache = tempfile::tempdir().unwrap();
        let probed = RefCell::new(Vec::new());
        let exists = |u: &str, _: Duration| {
            probed.borrow_mut().push(u.to_string());
            u.contains("8.0.40")
        };
        let v = resolve_with(
            "8.0",
            cache.path(),
            T,
            &[&current, &full],
            &on("u2004"),
            &exists,
        );
        assert_eq!(v.unwrap(), "8.0.40");
        // Only candidates newer than the listed match are probed.
        assert_eq!(*probed.borrow(), [url("u2004", "8.0.40")]);
    }

    #[test]
    fn cached_binaries_are_the_last_resort_even_with_a_catalog() {
        // Offline with a cached current.json that lacks 4.2, and a cached
        // 4.2.25 binary.
        let cache = tempfile::tempdir().unwrap();
        let current = "http://127.0.0.1:9/current.json";
        let full = "http://127.0.0.1:9/full.json";
        save_index(&index_path(cache.path(), current), &catalog(FIXTURE), None).unwrap();
        let host = on("u1804");
        let dir = cache
            .path()
            .join(directory_name_for_url(&host("4.2.25").unwrap()).unwrap());
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(exe("mongod")), "").unwrap();

        let v = resolve_with("4.2", cache.path(), T, &[current, full], &host, &no_probe);
        assert_eq!(v.unwrap(), "4.2.25");
    }

    fn resolve_with(
        version: &str,
        cache_dir: &Path,
        timeout: Duration,
        sources: &[&str],
        url_for: &dyn Fn(&str) -> Option<String>,
        exists: &dyn Fn(&str, Duration) -> bool,
    ) -> Result<String> {
        resolve_for_mirror(version, cache_dir, timeout, None, sources, url_for, exists)
    }

    #[test]
    fn each_mirror_gets_its_own_resolution() {
        // Offline, with a different version cached from each mirror.
        let cache = tempfile::tempdir().unwrap();
        let resolve = |mirror: &str, cached: &str| {
            let url_for = |v: &str| Some(mirrored(url("u2004", v), Some(mirror)));
            let dir = cache
                .path()
                .join(directory_name_for_url(&url_for(cached).unwrap()).unwrap());
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join(exe("mongod")), "").unwrap();
            resolve_for_mirror(
                "8.0",
                cache.path(),
                T,
                Some(mirror),
                &["http://127.0.0.1:9/current.json"],
                &url_for,
                &|_, _| false,
            )
            .unwrap()
        };
        assert_eq!(resolve("https://a.example", "8.0.5"), "8.0.5");
        assert_eq!(resolve("https://b.example", "8.0.4"), "8.0.4");
    }

    #[test]
    fn a_release_missing_from_the_mirror_falls_back_to_an_older_one() {
        // current.json only has the latest patch; full.json the older ones.
        let (current, _) = serve("current", json(&[("8.0.40", true, &["u2004"])]));
        let (full, _) = serve(
            "full",
            json(&[
                ("8.0.40", true, &["u2004"]),
                ("8.0.5", true, &["u2004"]),
                ("8.0.4", true, &["u2004"]),
            ]),
        );
        let mirror = "https://repo.example/mongodb?token=abc";
        let url_for = |v: &str| Some(mirrored(url("u2004", v), Some(mirror)));
        let probed = RefCell::new(Vec::new());
        let exists = |u: &str, _: Duration| {
            probed.borrow_mut().push(u.to_string());
            u == url_for("8.0.4").unwrap()
        };
        let cache = tempfile::tempdir().unwrap();
        let v = resolve_for_mirror(
            "8.0",
            cache.path(),
            T,
            Some(mirror),
            &[&current, &full],
            &url_for,
            &exists,
        );
        assert_eq!(v.unwrap(), "8.0.4");
        assert_eq!(
            *probed.borrow(),
            ["8.0.40", "8.0.5", "8.0.4"].map(|v| url_for(v).unwrap())
        );
    }

    #[test]
    fn rejects_malformed_versions() {
        let cache = tempfile::tempdir().unwrap();
        let err = resolve_with("8.x", cache.path(), T, &[], &on("u2404"), &no_probe);
        assert!(
            matches!(err, Err(Error::UnsupportedMongoVersion { .. })),
            "{err:?}"
        );
    }
}
