use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use flate2::read::GzDecoder;
use regex::Regex;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::cache;
use crate::error::{Error, Result};
use crate::process::exe;
use crate::trace::TARGET;
use tracing::{debug, info, warn};

/// Default limit for the whole tarball download, used by
/// [`Options::download_timeout`](crate::Options::download_timeout).
pub const DEFAULT_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Fails the download if the server sends nothing for this long.
const INACTIVITY_TIMEOUT: Duration = Duration::from_secs(60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const CHECKSUM_TIMEOUT: Duration = Duration::from_secs(30);
/// A `sha256sum` line is ~100 bytes; anything bigger is not a checksum file.
const MAX_CHECKSUM_SIZE: u64 = 4096;

/// Returns the path to the mongod binary from the tarball at `url`. If the URL
/// has not been downloaded yet it is downloaded and saved to the cache;
/// otherwise the cached path is returned.
///
/// Concurrent callers (threads or processes) sharing a cache directory are
/// serialized with a lock file, so the tarball is downloaded only once. When
/// MongoDB publishes a `<url>.sha256` checksum, the tarball is verified
/// against it.
///
/// The download fails with [`Error::Download`] if it takes longer than
/// `timeout` (pass [`DEFAULT_DOWNLOAD_TIMEOUT`] if unsure) or if the server
/// stops sending data for a minute.
pub fn get_or_download_mongod(url: &str, cache_path: &Path, timeout: Duration) -> Result<PathBuf> {
    let mongod = exe("mongod");
    let (dir, _in_use) = get_or_download_binaries(url, cache_path, timeout, &[&mongod])?;
    Ok(dir.join(mongod))
}

/// Like [`get_or_download_mongod`], for several binaries of the same tarball
/// (e.g. `mongod` and `mongos`). Returns the directory holding them and, to
/// run them safely from [`cache::prune`], a file to keep open meanwhile.
pub(crate) fn get_or_download_binaries(
    url: &str,
    cache_path: &Path,
    timeout: Duration,
    names: &[&str],
) -> Result<(PathBuf, Option<File>)> {
    let dir_path = cache_path.join(directory_name_for_url(url)?);
    let missing = || -> Vec<&str> {
        let absent = |name: &&str| !dir_path.join(name).exists();
        names.iter().copied().filter(absent).collect()
    };

    // Locked before looking, so that what is found stays there. The directory
    // has to exist first: without it there is nothing to lock, and another
    // downloader could fill it meanwhile. Best effort, for read-only caches.
    let created = fs::create_dir_all(&dir_path);
    let in_use = cache::hold(&dir_path);
    if missing().is_empty() {
        debug!(
            target: TARGET,
            "{} from {url} exists in cache at {}",
            names.join(" and "),
            dir_path.display()
        );
        cache::mark_used(&dir_path);
        return Ok((dir_path, in_use));
    }

    created.map_err(|e| {
        Error::Download(format!(
            "error creating directory {}: {e}",
            dir_path.display()
        ))
    })?;
    let lock = File::create(dir_path.join(cache::DOWNLOAD_LOCK))
        .and_then(|f| f.lock().map(|_| f))
        .map_err(|e| Error::Download(format!("error locking cache directory: {e}")))?;

    // Another process may have finished the download while we waited.
    let wanted = missing();
    if wanted.is_empty() {
        debug!(
            target: TARGET,
            "{} from {url} was downloaded concurrently to {}",
            names.join(" and "),
            dir_path.display()
        );
        cache::mark_used(&dir_path);
        return Ok((dir_path, in_use));
    }

    info!(
        target: TARGET,
        "{} from {url} does not exist in cache, downloading to {}",
        wanted.join(" and "),
        dir_path.display()
    );
    let start = Instant::now();
    let deadline = start + timeout;

    let client = http_client()?;
    let expected_sha256 = fetch_sha256(&client, url, CHECKSUM_TIMEOUT.min(timeout));
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Err(Error::Download(format!(
            "download of {url} did not finish within {timeout:?}"
        )));
    }

    // reqwest's blocking timeout bounds each read (an inactivity limit); the
    // DeadlineReader below bounds the whole transfer.
    let resp = client
        .get(url)
        .timeout(INACTIVITY_TIMEOUT.min(remaining))
        .send()
        .map_err(|e| Error::Download(format!("error getting tarball from {url}: {e}")))?;
    if !resp.status().is_success() {
        return Err(Error::Download(format!(
            "HTTP request for {url} failed with status code {}",
            resp.status().as_u16()
        )));
    }

    // Hash the compressed bytes on the way.
    let mut hashing = HashingReader::new(DeadlineReader {
        inner: resp,
        deadline,
        timeout,
    });
    let binaries = if is_zip(url) {
        // A zip is read from its end, so it has to be saved first.
        let mut archive = tempfile::tempfile_in(&dir_path)
            .map_err(|e| Error::Download(format!("error creating temp file: {e}")))?;
        io::copy(&mut hashing, &mut archive)
            .map_err(|e| Error::Download(format!("error saving archive from {url}: {e}")))?;
        verify_sha256(hashing, expected_sha256, url)?;
        extract_zip_binaries(archive, &dir_path, url, &wanted)?
    } else {
        // Stream straight from the response through gunzip and untar.
        let binaries = extract_binaries(GzDecoder::new(&mut hashing), &dir_path, url, &wanted)?;
        verify_sha256(hashing, expected_sha256, url)?;
        binaries
    };

    for (name, tmp) in binaries {
        let path = dir_path.join(name);
        debug!(target: TARGET, "Saving {name} to {}", path.display());
        tmp.persist(&path)
            .map_err(|e| Error::Download(format!("error saving {name}: {}", e.error)))?;
    }
    drop(lock);

    info!(
        target: TARGET,
        "finished downloading {} to {} in {:?}",
        wanted.join(" and "),
        dir_path.display(),
        start.elapsed()
    );
    cache::mark_used(&dir_path);
    Ok((dir_path, in_use))
}

pub(crate) fn http_client() -> Result<reqwest::blocking::Client> {
    reqwest::blocking::Client::builder()
        .timeout(INACTIVITY_TIMEOUT)
        .connect_timeout(CONNECT_TIMEOUT)
        .build()
        .map_err(|e| Error::Download(format!("error building HTTP client: {e}")))
}

/// Fails reads with `TimedOut` once `deadline` has passed.
pub(crate) struct DeadlineReader<R> {
    inner: R,
    deadline: Instant,
    timeout: Duration,
}

impl<R> DeadlineReader<R> {
    /// Reads from `inner` for at most `timeout` from now.
    pub(crate) fn new(inner: R, timeout: Duration) -> Self {
        DeadlineReader {
            inner,
            deadline: Instant::now() + timeout,
            timeout,
        }
    }
}

impl<R: Read> Read for DeadlineReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if Instant::now() > self.deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("download did not finish within {:?}", self.timeout),
            ));
        }
        self.inner.read(buf)
    }
}

/// `<url>.sha256`, appending to the path so query strings and fragments
/// are not altered.
fn checksum_url(url: &str) -> Option<url::Url> {
    let mut u = url::Url::parse(url).ok()?;
    let path = format!("{}.sha256", u.path());
    u.set_path(&path);
    u.set_fragment(None);
    Some(u)
}

/// Fetches the checksum MongoDB publishes next to each tarball. Returns
/// `None`, with a warning, if it is not available (e.g. a custom download URL
/// or an incomplete mirror).
fn fetch_sha256(
    client: &reqwest::blocking::Client,
    url: &str,
    timeout: Duration,
) -> Option<String> {
    let sha_url = checksum_url(url)?;
    let mut body = String::new();
    let ok = client
        .get(sha_url.clone())
        .timeout(timeout)
        .send()
        .ok()
        .filter(|r| r.status().is_success())
        .and_then(|r| r.take(MAX_CHECKSUM_SIZE).read_to_string(&mut body).ok())
        .is_some();
    let hash = ok.then(|| parse_sha256_file(&body)).flatten();
    if hash.is_none() {
        warn!(
            target: TARGET,
            "no SHA-256 checksum available at {sha_url}; the download of {url} is not verified"
        );
    }
    hash
}

/// Parses `sha256sum` output: `<64 hex chars>  <file name>`.
fn parse_sha256_file(body: &str) -> Option<String> {
    let hash = body.split_whitespace().next()?;
    (hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit())).then(|| hash.to_string())
}

struct HashingReader<R> {
    inner: R,
    hasher: Sha256,
}

impl<R> HashingReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
        }
    }
}

impl<R: Read> Read for HashingReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }
}

/// Finds `bin/<name>` in a decompressed tar stream for each of `names` and
/// writes them to executable temp files in `dir_path`, to be persisted by the
/// caller.
fn extract_binaries<'a>(
    tar_stream: impl Read,
    dir_path: &Path,
    url: &str,
    names: &[&'a str],
) -> Result<Vec<(&'a str, NamedTempFile)>> {
    let mut archive = tar::Archive::new(tar_stream);
    let entries = archive
        .entries()
        .map_err(|e| Error::Download(format!("error reading from tar: {e}")))?;

    let mut found: Vec<(&str, NamedTempFile)> = Vec::new();
    for entry in entries {
        let mut entry =
            entry.map_err(|e| Error::Download(format!("error reading from tar: {e}")))?;
        if !entry.header().entry_type().is_file() {
            continue;
        }
        let name = entry
            .path()
            .ok()
            .and_then(|p| wanted_binary(&p, names, &found));
        if let Some(name) = name {
            found.push((name, write_executable(dir_path, &mut entry)?));
            if found.len() == names.len() {
                return Ok(found);
            }
        }
    }
    all_found(found, names, url)
}

/// Whether `url` names a zip archive (as Windows builds are) rather than a
/// gzipped tarball.
fn is_zip(url: &str) -> bool {
    url::Url::parse(url).is_ok_and(|u| u.path().ends_with(".zip"))
}

/// Checks what `hashing` reads against `expected`, if known.
fn verify_sha256(
    mut hashing: HashingReader<impl Read>,
    expected: Option<String>,
    url: &str,
) -> Result<()> {
    let Some(expected) = expected else {
        return Ok(());
    };
    // Hash the rest of the archive before trusting the binary.
    io::copy(&mut hashing, &mut io::sink())
        .map_err(|e| Error::Download(format!("error reading archive from {url}: {e}")))?;
    let actual = hex::encode(hashing.hasher.finalize());
    if !actual.eq_ignore_ascii_case(&expected) {
        return Err(Error::Download(format!(
            "sha256 mismatch for {url}: expected {expected}, got {actual}"
        )));
    }
    debug!(target: TARGET, "verified sha256 of {url}");
    Ok(())
}

/// Like [`extract_binaries`], for a zip archive.
#[cfg(windows)]
fn extract_zip_binaries<'a>(
    archive: File,
    dir_path: &Path,
    url: &str,
    names: &[&'a str],
) -> Result<Vec<(&'a str, NamedTempFile)>> {
    let fail = |e: zip::result::ZipError| Error::Download(format!("error reading from zip: {e}"));
    let mut archive = zip::ZipArchive::new(archive).map_err(fail)?;
    let mut found: Vec<(&str, NamedTempFile)> = Vec::new();
    for i in 0..archive.len() {
        let mut entry = archive.by_index(i).map_err(fail)?;
        let name = entry
            .enclosed_name()
            .filter(|_| entry.is_file())
            .and_then(|p| wanted_binary(&p, names, &found));
        if let Some(name) = name {
            found.push((name, write_executable(dir_path, &mut entry)?));
        }
    }
    all_found(found, names, url)
}

#[cfg(not(windows))]
fn extract_zip_binaries<'a>(
    _archive: File,
    _dir_path: &Path,
    url: &str,
    _names: &[&'a str],
) -> Result<Vec<(&'a str, NamedTempFile)>> {
    Err(Error::Download(format!(
        "{url} is a zip archive, which is only supported on Windows"
    )))
}

/// Which of the `names` still not `found` the archive entry `path` is, if
/// any: `bin/<name>`.
fn wanted_binary<'a>(
    path: &Path,
    names: &[&'a str],
    found: &[(&str, NamedTempFile)],
) -> Option<&'a str> {
    if path.parent().and_then(Path::file_name) != Some("bin".as_ref()) {
        return None;
    }
    names
        .iter()
        .copied()
        .filter(|&n| found.iter().all(|(f, _)| *f != n))
        .find(|&n| path.file_name() == Some(n.as_ref()))
}

fn all_found<'a>(
    found: Vec<(&'a str, NamedTempFile)>,
    names: &[&'a str],
    url: &str,
) -> Result<Vec<(&'a str, NamedTempFile)>> {
    let missing: Vec<&str> = names
        .iter()
        .copied()
        .filter(|n| found.iter().all(|(f, _)| f != n))
        .collect();
    if missing.is_empty() {
        return Ok(found);
    }
    Err(Error::Download(format!(
        "did not find a {} binary in the archive from {url}",
        missing.join(" or ")
    )))
}

fn write_executable(dir: &Path, reader: &mut impl Read) -> Result<NamedTempFile> {
    fs::create_dir_all(dir)
        .map_err(|e| Error::Download(format!("error creating directory {}: {e}", dir.display())))?;

    // A temp file in the destination directory is later renamed into place,
    // which is atomic and never crosses filesystems.
    let mut tmp = NamedTempFile::new_in(dir)
        .map_err(|e| Error::Download(format!("error creating temp file: {e}")))?;
    io::copy(reader, &mut tmp).map_err(|e| {
        Error::Download(format!(
            "error writing binary at {}: {e}",
            tmp.path().display()
        ))
    })?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o755)).map_err(|e| {
            Error::Download(format!(
                "error chmod-ing mongodb binary at {}: {e}",
                tmp.path().display()
            ))
        })?;
    }
    Ok(tmp)
}

/// Names the cache directory `<basename>_<hash>`: the sanitized last path
/// element of the URL plus the first 10 hex chars of the URL's sha256, so
/// that different URLs never share a directory.
pub fn directory_name_for_url(url_str: &str) -> Result<String> {
    let hash = hex::encode(Sha256::digest(url_str.as_bytes()));
    let parsed = url::Url::parse(url_str)
        .map_err(|e| Error::Download(format!("could not parse url: {e}")))?;
    let base = parsed
        .path()
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or(".");
    Ok(format!("{}_{}", sanitize_filename(base), &hash[..10]))
}

fn sanitize_filename(s: &str) -> String {
    static UNSAFE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new("[^a-zA-Z0-9_-]").expect("valid regex"));
    UNSAFE.replace_all(s, "_").into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::GzEncoder};

    #[test]
    fn directory_name_is_stable_and_sanitized() {
        let a = directory_name_for_url("https://example.com/dl/mongodb-linux-4.0.5.tgz").unwrap();
        assert!(a.starts_with("mongodb-linux-4_0_5_tgz_"));
        assert_eq!(a.len(), "mongodb-linux-4_0_5_tgz_".len() + 10);

        let b = directory_name_for_url("https://mirror.org/dl/mongodb-linux-4.0.5.tgz").unwrap();
        assert_ne!(a, b);
        assert!(directory_name_for_url("not a url").is_err());
    }

    fn tgz(files: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for (name, data) in files {
            let mut h = tar::Header::new_gnu();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            h.set_cksum();
            builder.append_data(&mut h, name, *data).unwrap();
        }
        let tar_bytes = builder.into_inner().unwrap();
        let mut enc = GzEncoder::new(Vec::new(), Compression::default());
        io::Write::write_all(&mut enc, &tar_bytes).unwrap();
        enc.finish().unwrap()
    }

    #[test]
    fn extracts_the_requested_binaries_from_tarball() {
        let data = tgz(&[
            ("mongodb-x/README", b"hi"),
            ("mongodb-x/bin/mongod", b"binary"),
            // Only the first of each counts.
            ("mongodb-y/bin/mongod", b"again"),
            ("mongodb-x/bin/mongos", b"router"),
        ]);
        let dir = tempfile::tempdir().unwrap();
        let binaries = extract_binaries(
            GzDecoder::new(&data[..]),
            dir.path(),
            "u",
            &["mongod", "mongos"],
        )
        .unwrap();
        for (name, tmp) in binaries {
            tmp.persist(dir.path().join(name)).unwrap();
        }

        let out = dir.path().join("mongod");
        assert_eq!(fs::read(&out).unwrap(), b"binary");
        assert_eq!(fs::read(dir.path().join("mongos")).unwrap(), b"router");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&out).unwrap().permissions().mode() & 0o777,
                0o755
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn extracts_the_requested_binaries_from_zip() {
        let mut writer = zip::ZipWriter::new(tempfile::tempfile().unwrap());
        for (name, data) in [
            ("mongodb-x/bin/mongod.pdb", "symbols"),
            ("mongodb-x/bin/mongod.exe", "binary"),
            ("mongodb-x/bin/mongos.exe", "router"),
        ] {
            writer
                .start_file(name, zip::write::SimpleFileOptions::default())
                .unwrap();
            io::Write::write_all(&mut writer, data.as_bytes()).unwrap();
        }
        let archive = writer.finish().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let names = ["mongod.exe", "mongos.exe"];
        let found = extract_zip_binaries(archive, dir.path(), "u", &names).unwrap();
        let contents: Vec<_> = found
            .iter()
            .map(|(name, tmp)| (*name, fs::read_to_string(tmp.path()).unwrap()))
            .collect();
        assert_eq!(
            contents,
            [
                ("mongod.exe", "binary".to_string()),
                ("mongos.exe", "router".to_string())
            ]
        );
    }

    #[test]
    fn errors_when_mongod_missing() {
        let data = tgz(&[
            ("mongodb-x/README", b"hi"),
            ("mongodb-x/xbin/mongod", b"nope"),
            ("mongodb-x/bin/mongod.sig", b"nope"),
        ]);
        let dir = tempfile::tempdir().unwrap();
        assert!(extract_binaries(GzDecoder::new(&data[..]), dir.path(), "u", &["mongod"]).is_err());
    }

    #[test]
    fn checksum_url_appends_to_path() {
        let u = |s| checksum_url(s).unwrap().to_string();
        assert_eq!(
            u("https://fastdl.mongodb.org/linux/m-8.0.4.tgz"),
            "https://fastdl.mongodb.org/linux/m-8.0.4.tgz.sha256"
        );
        assert_eq!(
            u("https://mirror.example/m.tgz?token=abc#frag"),
            "https://mirror.example/m.tgz.sha256?token=abc"
        );
        assert!(checksum_url("not a url").is_none());
    }

    #[test]
    fn stalled_server_hits_download_timeout() {
        // Accepts connections but never answers.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            let _conns: Vec<_> = listener.incoming().collect();
        });
        let cache = tempfile::tempdir().unwrap();
        let start = Instant::now();
        let err = get_or_download_mongod(
            &format!("http://127.0.0.1:{port}/m.tgz"),
            cache.path(),
            Duration::from_millis(500),
        )
        .unwrap_err();
        assert!(matches!(err, Error::Download(_)), "{err}");
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            start.elapsed()
        );
    }

    #[test]
    fn deadline_reader_times_out() {
        let mut r = DeadlineReader {
            inner: &b"data"[..],
            deadline: Instant::now() - Duration::from_secs(1),
            timeout: Duration::from_secs(1),
        };
        let err = r.read(&mut [0; 4]).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);

        let mut r = DeadlineReader {
            inner: &b"data"[..],
            deadline: Instant::now() + Duration::from_secs(60),
            timeout: Duration::from_secs(60),
        };
        assert_eq!(r.read(&mut [0; 4]).unwrap(), 4);
    }

    #[test]
    fn a_mirror_keeps_the_tarball_path_and_serves_the_checksum() {
        let url = "https://fastdl.mongodb.org/linux/m-8.0.4.tgz".to_string();
        for mirror in ["https://repo.example/mongo", "https://repo.example/mongo/"] {
            let tarball = crate::mongobin::mirrored(url.clone(), Some(mirror));
            assert_eq!(tarball, "https://repo.example/mongo/linux/m-8.0.4.tgz");
            assert_eq!(
                checksum_url(&tarball).unwrap().as_str(),
                "https://repo.example/mongo/linux/m-8.0.4.tgz.sha256"
            );
        }
        let tarball =
            crate::mongobin::mirrored(url, Some("https://repo.example/mongo?token=abc#x"));
        assert_eq!(
            tarball,
            "https://repo.example/mongo/linux/m-8.0.4.tgz?token=abc"
        );
        assert_eq!(
            checksum_url(&tarball).unwrap().as_str(),
            "https://repo.example/mongo/linux/m-8.0.4.tgz.sha256?token=abc"
        );
    }

    #[test]
    fn parses_sha256_files() {
        let h = "b4cf8caae108785135ecc8b86ad8ed6df5d6efb84b9b95a50ecba2fc246ce084";
        assert_eq!(
            parse_sha256_file(&format!("{h}  mongodb-linux.tgz\n")).as_deref(),
            Some(h)
        );
        assert_eq!(parse_sha256_file("<html>not found</html>"), None);
        assert_eq!(parse_sha256_file(""), None);
    }

    #[test]
    fn hashing_reader_hashes_everything_read() {
        let mut r = HashingReader::new(&b"hello"[..]);
        io::copy(&mut r, &mut io::sink()).unwrap();
        assert_eq!(
            hex::encode(r.hasher.finalize()),
            "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
        );
    }

    #[test]
    fn uses_cache_when_present() {
        let cache = tempfile::tempdir().unwrap();
        let url = "https://example.invalid/mongodb-linux-1.0.0.tgz";
        let dir = cache.path().join(directory_name_for_url(url).unwrap());
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(exe("mongod")), b"x").unwrap();

        let p = get_or_download_mongod(url, cache.path(), DEFAULT_DOWNLOAD_TIMEOUT).unwrap();
        assert_eq!(p, dir.join(exe("mongod")));
    }
}
