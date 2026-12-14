use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use flate2::read::GzDecoder;
use regex::Regex;
use sha2::{Digest, Sha256};
use std::time::Instant;

use crate::error::{Error, Result};
use crate::logger::Logger;

/// Returns the path to the mongod binary from the tarball at `url`. If the URL
/// has not been downloaded yet it is downloaded and saved to the cache;
/// otherwise the cached path is returned.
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

    logger.info(format!(
        "mongod from {url} does not exist in cache, downloading to {}",
        mongod_path.display()
    ));
    let start = Instant::now();

    let resp = reqwest::blocking::get(url)
        .map_err(|e| Error::Download(format!("error getting tarball from {url}: {e}")))?;
    if !resp.status().is_success() {
        return Err(Error::Download(format!(
            "HTTP request failed with status code {}",
            resp.status().as_u16()
        )));
    }

    // Stream straight from the response through gunzip and untar
    extract_mongod(GzDecoder::new(resp), &dir_path, url, logger)?;

    logger.info(format!(
        "finished downloading mongod to {} in {:?}",
        mongod_path.display(),
        start.elapsed()
    ));
    Ok(mongod_path)
}

/// Finds `bin/mongod` in a decompressed tar stream and saves it as
/// `<dir_path>/mongod`.
pub(crate) fn extract_mongod(
    tar_stream: impl Read,
    dir_path: &Path,
    url: &str,
    logger: &Logger,
) -> Result<()> {
    let mut archive = tar::Archive::new(tar_stream);
    let entries = archive
        .entries()
        .map_err(|e| Error::Download(format!("error reading from tar: {e}")))?;

    for entry in entries {
        let mut entry =
            entry.map_err(|e| Error::Download(format!("error reading from tar: {e}")))?;
        let is_mongod = entry
            .path()
            .map(|p| p.to_string_lossy().ends_with("bin/mongod"))
            .unwrap_or(false);
        if is_mongod {
            return save_file(&dir_path.join("mongod"), &mut entry, logger);
        }
    }
    Err(Error::Download(format!(
        "did not find a mongod binary in the tar from {url}"
    )))
}

fn save_file(mongod_path: &Path, reader: &mut impl Read, logger: &Logger) -> Result<()> {
    let dir = mongod_path.parent().unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(dir).map_err(|e| {
        Error::Download(format!("error creating directory {}: {e}", dir.display()))
    })?;

    // Write to a temp file in the destination directory, then rename, so
    // parallel downloaders get atomic behavior (and rename never crosses
    // filesystems).
    let mut tmp = tempfile::NamedTempFile::new_in(dir)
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
                mongod_path.display()
            ))
        })?;
    }

    logger.debug(format!("Saving mongod to {}", mongod_path.display()));
    tmp.persist(mongod_path)
        .map_err(|e| Error::Download(format!("error saving mongod: {}", e.error)))?;
    Ok(())
}

/// Names the cache directory `<basename>_<hash>`: the sanitized last path
/// element of the URL plus the first 10 hex chars of the URL's sha256, so
/// that different URLs never share a directory.
pub fn directory_name_for_url(url_str: &str) -> Result<String> {
    let hash = hex::encode(Sha256::digest(url_str.as_bytes()));
    let parsed =
        url::Url::parse(url_str).map_err(|e| Error::Download(format!("could not parse url: {e}")))?;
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
    Regex::new("[^a-zA-Z0-9_-]")
        .expect("valid regex")
        .replace_all(s, "_")
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logger::LogLevel;
    use flate2::{write::GzEncoder, Compression};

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
        let logger = Logger::new(LogLevel::Silent);
        extract_mongod(GzDecoder::new(&data[..]), dir.path(), "u", &logger).unwrap();

        let out = dir.path().join("mongod");
        assert_eq!(fs::read(&out).unwrap(), b"binary");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(fs::metadata(&out).unwrap().permissions().mode() & 0o777, 0o755);
        }
    }

    #[test]
    fn errors_when_mongod_missing() {
        let data = tgz(&[("mongodb-x/README", b"hi")]);
        let dir = tempfile::tempdir().unwrap();
        let logger = Logger::new(LogLevel::Silent);
        assert!(extract_mongod(GzDecoder::new(&data[..]), dir.path(), "u", &logger).is_err());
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
