use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use flate2::read::GzDecoder;
use regex::Regex;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use crate::error::{Error, Result};
use crate::logger::Logger;

/// Returns the path to the mongod binary from the tarball at `url`. If the URL
/// has not been downloaded yet it is downloaded and saved to the cache;
/// otherwise the cached path is returned.
///
/// Concurrent callers (threads or processes) sharing a cache directory are
/// serialized with a lock file, so the tarball is downloaded only once. When
/// MongoDB publishes a `<url>.sha256` checksum, the tarball is verified
/// against it.
pub fn get_or_download_mongod(url: &str, cache_path: &Path, logger: &Logger) -> Result<PathBuf> {
    let dir_path = cache_path.join(directory_name_for_url(url)?);
    let mongod_path = dir_path.join("mongod");

    if mongod_path.exists() {
        logger.debug(format!(
            "mongod from {url} exists in cache at {}",
            mongod_path.display()
        ));
        return Ok(mongod_path);
    }

    fs::create_dir_all(&dir_path).map_err(|e| {
        Error::Download(format!(
            "error creating directory {}: {e}",
            dir_path.display()
        ))
    })?;
    let lock = File::create(dir_path.join(".lock"))
        .and_then(|f| f.lock().map(|_| f))
        .map_err(|e| Error::Download(format!("error locking cache directory: {e}")))?;

    // Another process may have finished the download while we waited.
    if mongod_path.exists() {
        logger.debug(format!(
            "mongod from {url} was downloaded concurrently to {}",
            mongod_path.display()
        ));
        return Ok(mongod_path);
    }

    logger.info(format!(
        "mongod from {url} does not exist in cache, downloading to {}",
        mongod_path.display()
    ));
    let start = Instant::now();

    let client = http_client()?;
    let expected_sha256 = fetch_sha256(&client, url, logger);

    let resp = client
        .get(url)
        .send()
        .map_err(|e| Error::Download(format!("error getting tarball from {url}: {e}")))?;
    if !resp.status().is_success() {
        return Err(Error::Download(format!(
            "HTTP request for {url} failed with status code {}",
            resp.status().as_u16()
        )));
    }

    // Stream straight from the response through gunzip and untar, hashing
    // the compressed bytes on the way.
    let mut hashing = HashingReader::new(resp);
    let tmp = extract_mongod(GzDecoder::new(&mut hashing), &dir_path, url)?;

    if let Some(expected) = expected_sha256 {
        // Hash the rest of the tarball before trusting the binary.
        io::copy(&mut hashing, &mut io::sink())
            .map_err(|e| Error::Download(format!("error reading tarball from {url}: {e}")))?;
        let actual = hex::encode(hashing.hasher.finalize());
        if !actual.eq_ignore_ascii_case(&expected) {
            return Err(Error::Download(format!(
                "sha256 mismatch for {url}: expected {expected}, got {actual}"
            )));
        }
        logger.debug(format!("verified sha256 of {url}"));
    }

    logger.debug(format!("Saving mongod to {}", mongod_path.display()));
    tmp.persist(&mongod_path)
        .map_err(|e| Error::Download(format!("error saving mongod: {}", e.error)))?;
    drop(lock);

    logger.info(format!(
        "finished downloading mongod to {} in {:?}",
        mongod_path.display(),
        start.elapsed()
    ));
    Ok(mongod_path)
}

fn http_client() -> Result<reqwest::blocking::Client> {
    // The blocking client times out whole requests after 30s by default,
    // which is too short for a ~100 MB tarball on a slow connection.
    reqwest::blocking::Client::builder()
        .timeout(None)
        .connect_timeout(Duration::from_secs(30))
        .build()
        .map_err(|e| Error::Download(format!("error building HTTP client: {e}")))
}

/// Fetches the checksum MongoDB publishes next to each tarball. Returns
/// `None` if it is not available (e.g. a custom download URL).
fn fetch_sha256(client: &reqwest::blocking::Client, url: &str, logger: &Logger) -> Option<String> {
    let sha_url = format!("{url}.sha256");
    let body = client
        .get(&sha_url)
        .send()
        .ok()
        .filter(|r| r.status().is_success())
        .and_then(|r| r.text().ok());
    let hash = body.as_deref().and_then(parse_sha256_file);
    if hash.is_none() {
        logger.debug(format!(
            "no checksum available at {sha_url}; skipping verification"
        ));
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

/// Finds `bin/mongod` in a decompressed tar stream and writes it to an
/// executable temp file in `dir_path`, to be persisted by the caller.
pub(crate) fn extract_mongod(
    tar_stream: impl Read,
    dir_path: &Path,
    url: &str,
) -> Result<NamedTempFile> {
    let mut archive = tar::Archive::new(tar_stream);
    let entries = archive
        .entries()
        .map_err(|e| Error::Download(format!("error reading from tar: {e}")))?;

    for entry in entries {
        let mut entry =
            entry.map_err(|e| Error::Download(format!("error reading from tar: {e}")))?;
        let is_mongod = entry.header().entry_type().is_file()
            && entry.path().is_ok_and(|p| {
                p.file_name() == Some("mongod".as_ref())
                    && p.parent().and_then(Path::file_name) == Some("bin".as_ref())
            });
        if is_mongod {
            return write_executable(dir_path, &mut entry);
        }
    }
    Err(Error::Download(format!(
        "did not find a mongod binary in the tar from {url}"
    )))
}

fn write_executable(dir: &Path, reader: &mut impl Read) -> Result<NamedTempFile> {
    fs::create_dir_all(dir)
        .map_err(|e| Error::Download(format!("error creating directory {}: {e}", dir.display())))?;

    // A temp file in the destination directory is later renamed into place,
    // which is atomic and never crosses filesystems.
    let mut tmp = NamedTempFile::new_in(dir)
        .map_err(|e| Error::Download(format!("error creating temp file for mongod: {e}")))?;
    io::copy(reader, &mut tmp).map_err(|e| {
        Error::Download(format!(
            "error writing mongod binary at {}: {e}",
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
    use crate::logger::LogLevel;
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
    fn extracts_mongod_from_tarball() {
        let data = tgz(&[
            ("mongodb-x/README", b"hi"),
            ("mongodb-x/bin/mongod", b"binary"),
        ]);
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("mongod");
        extract_mongod(GzDecoder::new(&data[..]), dir.path(), "u")
            .unwrap()
            .persist(&out)
            .unwrap();

        assert_eq!(fs::read(&out).unwrap(), b"binary");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&out).unwrap().permissions().mode() & 0o777,
                0o755
            );
        }
    }

    #[test]
    fn errors_when_mongod_missing() {
        let data = tgz(&[
            ("mongodb-x/README", b"hi"),
            ("mongodb-x/xbin/mongod", b"nope"),
            ("mongodb-x/bin/mongod.sig", b"nope"),
        ]);
        let dir = tempfile::tempdir().unwrap();
        assert!(extract_mongod(GzDecoder::new(&data[..]), dir.path(), "u").is_err());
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
        fs::write(dir.join("mongod"), b"x").unwrap();

        let logger = Logger::new(LogLevel::Silent);
        let p = get_or_download_mongod(url, cache.path(), &logger).unwrap();
        assert_eq!(p, dir.join("mongod"));
    }
}
