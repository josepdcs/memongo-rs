//! Listing and pruning the cached `mongod` (and `mongos`) binaries, which take
//! 100–200 MB per version.
//!
//! ```no_run
//! use std::time::Duration;
//! use memongo::mongobin::cache::{self, Keep};
//!
//! # fn main() -> memongo::Result<()> {
//! let dir = cache::default_path();
//! for entry in cache::list(&dir)? {
//!     println!("{} {} bytes", entry.path.display(), entry.size);
//! }
//! // Remove what has not been used in the last 30 days.
//! cache::prune(&dir, Keep::UsedWithin(Duration::from_secs(30 * 24 * 60 * 60)))?;
//! # Ok(())
//! # }
//! ```

use std::collections::BTreeSet;
use std::fs::{self, File, TryLockError};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::{Duration, SystemTime};

use regex::Regex;

use crate::error::{Error, Result};
use crate::process::exe;

/// Held exclusively while downloading.
pub(crate) const DOWNLOAD_LOCK: &str = ".lock";
/// Held shared by everyone running the binaries.
const USE_LOCK: &str = ".in-use";
/// Its modification time is when the binaries were last asked for.
const LAST_USED: &str = ".last-used";
const BINARIES: [&str; 2] = ["mongod", "mongos"];

/// The binaries of one download in the cache.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Entry {
    /// The directory holding them.
    pub path: PathBuf,
    /// The MongoDB version, if the download URL told it.
    pub version: Option<String>,
    /// Size on disk, in bytes.
    pub size: u64,
    /// When a server last used them (or when they were downloaded, if they
    /// have not been used since this was recorded).
    pub last_used: SystemTime,
}

/// What [`prune`] keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Keep {
    /// Entries used within this long.
    UsedWithin(Duration),
    /// Entries of the newest this many versions present in the cache. Those of
    /// unknown version are always kept.
    NewestVersions(usize),
}

/// The default cache directory: `MEMONGO_CACHE_PATH`,
/// `$XDG_CACHE_HOME/memongo` or the system's cache directory.
pub fn default_path() -> PathBuf {
    crate::options::default_cache_path(&crate::options::env)
}

/// The entries of the cache at `cache_path`, the most recently used first. A
/// cache that does not exist yet is empty.
///
/// # Errors
///
/// [`Error::Cache`] if the directory cannot be read.
pub fn list(cache_path: &Path) -> Result<Vec<Entry>> {
    let fail = |e: io::Error| Error::Cache(format!("reading {}: {e}", cache_path.display()));
    let dirs = match fs::read_dir(cache_path) {
        Ok(dirs) => dirs,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(fail(e)),
    };
    let mut entries = Vec::new();
    for dir in dirs {
        entries.extend(entry(dir.map_err(fail)?.path()));
    }
    entries.sort_by(|a, b| b.last_used.cmp(&a.last_used).then(a.path.cmp(&b.path)));
    Ok(entries)
}

/// Removes the binaries `keep` does not cover, returning their entries.
/// Those being downloaded, or used by a running server of any process, are
/// skipped.
///
/// # Errors
///
/// [`Error::Cache`] if the cache cannot be read or a file cannot be removed.
pub fn prune(cache_path: &Path, keep: Keep) -> Result<Vec<Entry>> {
    let entries = list(cache_path)?;
    let newest: BTreeSet<[u64; 3]> = match keep {
        Keep::NewestVersions(n) => {
            let all: BTreeSet<_> = entries.iter().filter_map(parsed_version).collect();
            all.into_iter().rev().take(n).collect()
        }
        Keep::UsedWithin(_) => BTreeSet::new(),
    };
    let stale = |e: &Entry| match keep {
        Keep::UsedWithin(age) => e.last_used.elapsed().is_ok_and(|unused| unused > age),
        Keep::NewestVersions(_) => parsed_version(e).is_some_and(|v| !newest.contains(&v)),
    };
    let mut removed = Vec::new();
    for candidate in entries.into_iter().filter(|e| stale(e)) {
        let Some(_locks) = lock_exclusively(&candidate.path)? else {
            continue;
        };
        // It may have been used, or pruned, before it was locked.
        if let Some(current) = entry(candidate.path).filter(|e| stale(e))
            && remove_files(&current.path)?
        {
            removed.push(current);
        }
    }
    Ok(removed)
}

/// Opens a lock or marker file. Windows cannot lock, or set the times of,
/// files opened only to append.
fn open_marker(path: &Path) -> io::Result<File> {
    File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
}

/// Keeps [`prune`] away from the binaries in `dir` until the file is dropped,
/// waiting for one in progress. `None` if it cannot be locked, e.g. in a
/// read-only cache without the lock file.
pub(crate) fn hold(dir: &Path) -> Option<File> {
    let path = dir.join(USE_LOCK);
    let file = open_marker(&path).or_else(|_| File::open(&path)).ok()?;
    file.lock_shared().ok()?;
    Some(file)
}

/// Records that the binaries in `dir` are being used. Best effort: the cache
/// may be read-only.
pub(crate) fn mark_used(dir: &Path) {
    if let Ok(marker) = open_marker(&dir.join(LAST_USED)) {
        let _ = marker.set_modified(SystemTime::now());
    }
}

/// The entry at `path`, if it is one: only directories (not links to them)
/// named as memongo names them and holding a binary, so that nothing else is
/// ever removed.
fn entry(path: PathBuf) -> Option<Entry> {
    static NAME: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^[A-Za-z0-9_-]*?(?:[-_]([0-9]+)_([0-9]+)_([0-9]+)_(?:tgz|zip))?_[0-9a-f]{10}$")
            .expect("valid regex")
    });
    let name = NAME.captures(path.file_name()?.to_str()?)?;
    if !fs::symlink_metadata(&path).ok()?.is_dir() {
        return None;
    }
    let version = name
        .get(1)
        .map(|_| format!("{}.{}.{}", &name[1], &name[2], &name[3]));
    let binary = BINARIES
        .iter()
        .find_map(|b| fs::metadata(path.join(exe(b))).ok().filter(|m| m.is_file()))?;
    let last_used = fs::metadata(path.join(LAST_USED))
        .unwrap_or(binary)
        .modified()
        .ok()?;
    let size = fs::read_dir(&path)
        .ok()?
        .filter_map(|f| f.ok()?.metadata().ok())
        .map(|m| m.len())
        .sum();
    Some(Entry {
        path,
        version,
        size,
        last_used,
    })
}

fn parsed_version(entry: &Entry) -> Option<[u64; 3]> {
    let mut parts = entry.version.as_deref()?.split('.').map(str::parse);
    Some([
        parts.next()?.ok()?,
        parts.next()?.ok()?,
        parts.next()?.ok()?,
    ])
}

/// Both locks of `dir`, or `None` if someone holds either.
fn lock_exclusively(dir: &Path) -> Result<Option<[File; 2]>> {
    let lock = |name: &str| -> Result<Option<File>> {
        let path = dir.join(name);
        let fail = |e: io::Error| Error::Cache(format!("locking {}: {e}", path.display()));
        let file = open_marker(&path).map_err(fail)?;
        match file.try_lock() {
            Ok(()) => Ok(Some(file)),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(e)) => Err(fail(e)),
        }
    };
    let Some(in_use) = lock(USE_LOCK)? else {
        return Ok(None);
    };
    Ok(lock(DOWNLOAD_LOCK)?.map(|download| [in_use, download]))
}

/// Opens the binary at `path` for writing, which Windows refuses while it is
/// running, sharing only its deletion: it cannot be started until the file is
/// dropped. `None` if it is in use.
#[cfg(windows)]
fn claim(path: &Path) -> io::Result<Option<File>> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION;
    const FILE_SHARE_DELETE: u32 = 4;

    let file = File::options()
        .write(true)
        .share_mode(FILE_SHARE_DELETE)
        .open(path);
    match file {
        Ok(file) => Ok(Some(file)),
        Err(e)
            if e.kind() == io::ErrorKind::PermissionDenied
                || e.raw_os_error() == Some(ERROR_SHARING_VIOLATION as i32) =>
        {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

/// Unix removes running binaries just fine.
#[cfg(not(windows))]
fn claim(_: &Path) -> io::Result<Option<()>> {
    Ok(Some(()))
}

/// Removes every file in `dir` (including leftovers of interrupted downloads)
/// but the lock files: someone may be waiting on them. Returns `false`,
/// removing nothing, if Windows is running one of the binaries.
fn remove_files(dir: &Path) -> Result<bool> {
    let fail = |e: io::Error| Error::Cache(format!("pruning {}: {e}", dir.display()));
    // All the binaries must be removable before any goes, so claim them first.
    let mut claimed = Vec::new();
    for name in BINARIES {
        let path = dir.join(exe(name));
        match fs::symlink_metadata(&path) {
            Ok(m) if m.is_dir() => continue,
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(fail(e)),
        }
        let Some(claim) = claim(&path).map_err(fail)? else {
            return Ok(false);
        };
        claimed.push((path, claim));
    }
    // Consumes the claims: Windows may keep a file listed until it is closed.
    for (path, _claim) in claimed {
        fs::remove_file(path).map_err(fail)?;
    }
    for file in fs::read_dir(dir).map_err(fail)? {
        let file = file.map_err(fail)?;
        let name = file.file_name();
        // memongo creates no directories here: leave them alone.
        let is_dir = file.file_type().map_err(fail)?.is_dir();
        if !is_dir && name != USE_LOCK && name != DOWNLOAD_LOCK {
            fs::remove_file(file.path()).map_err(fail)?;
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: Duration = Duration::from_secs(24 * 60 * 60);

    /// A cached `mongod` of `version`, last used `days` ago.
    fn add(cache: &Path, version: &str, days: u32) -> PathBuf {
        let name = format!(
            "mongodb-linux-x86_64-ubuntu2404-{}_tgz_0123456789",
            version.replace('.', "_")
        );
        let dir = cache.join(name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join(exe("mongod")), "binary").unwrap();
        mark_used(&dir);
        File::options()
            .append(true)
            .open(dir.join(LAST_USED))
            .unwrap()
            .set_modified(SystemTime::now() - DAY * days)
            .unwrap();
        dir
    }

    fn versions(entries: &[Entry]) -> Vec<&str> {
        entries
            .iter()
            .filter_map(|e| e.version.as_deref())
            .collect()
    }

    #[test]
    fn lists_binaries_only_most_recently_used_first() {
        let cache = tempfile::tempdir().unwrap();
        assert_eq!(list(&cache.path().join("none")).unwrap(), []);
        add(cache.path(), "7.0.14", 3);
        let newest = add(cache.path(), "8.0.4", 1);
        // Not downloads of memongo's.
        fs::create_dir(cache.path().join("other")).unwrap();
        fs::write(cache.path().join("other/mongod"), "x").unwrap();
        fs::create_dir(cache.path().join("empty_0123456789")).unwrap();
        fs::write(cache.path().join("catalog-full.idx"), "x").unwrap();
        // A custom URL says no version; used before that was recorded.
        let custom = cache.path().join("m_tgz_abcdefabcd");
        fs::create_dir(&custom).unwrap();
        fs::write(custom.join(exe("mongod")), "x").unwrap();

        let entries = list(cache.path()).unwrap();
        assert_eq!(versions(&entries), ["8.0.4", "7.0.14"]);
        assert_eq!(entries[0].path, custom);
        assert_eq!(entries[0].version, None);
        assert_eq!(entries[1].path, newest);
        assert_eq!(entries[1].size, 6);
    }

    #[test]
    fn prunes_by_age_or_version() {
        let cache = tempfile::tempdir().unwrap();
        let old = add(cache.path(), "8.0.4", 40);
        fs::write(old.join(exe("mongos")), "router").unwrap();
        fs::write(old.join(".tmpLeftover"), "partial").unwrap();
        add(cache.path(), "7.0.14", 1);
        add(cache.path(), "10.0.0", 40);

        let removed = prune(cache.path(), Keep::NewestVersions(2)).unwrap();
        assert_eq!(versions(&removed), ["7.0.14"]);
        let removed = prune(cache.path(), Keep::UsedWithin(DAY * 30)).unwrap();
        assert_eq!(removed.len(), 2);
        assert_eq!(list(cache.path()).unwrap(), []);
        // Only the lock files are left.
        let mut left: Vec<_> = fs::read_dir(&old)
            .unwrap()
            .map(|f| f.unwrap().file_name())
            .collect();
        left.sort();
        assert_eq!(left, [USE_LOCK, DOWNLOAD_LOCK]);
    }

    #[test]
    fn never_prunes_what_memongo_did_not_create() {
        let cache = tempfile::tempdir().unwrap();
        let elsewhere = tempfile::tempdir().unwrap();
        let target = add(elsewhere.path(), "8.0.4", 40);
        let link = cache.path().join(target.file_name().unwrap());
        // Links need privileges on Windows.
        #[cfg(unix)]
        std::os::unix::fs::symlink(&target, link).unwrap();
        #[cfg(not(unix))]
        let _ = link;
        let spaced = cache.path().join("backup copy_0123456789");
        fs::create_dir(&spaced).unwrap();
        fs::write(spaced.join(exe("mongod")), "x").unwrap();
        // Digits memongo would never write, and a `mongod` that is no file.
        let digits = cache.path().join("backup-٨_٠_٤_tgz_0123456789");
        fs::create_dir(&digits).unwrap();
        fs::write(digits.join(exe("mongod")), "x").unwrap();
        let nested = cache.path().join("notes_0123456789");
        fs::create_dir_all(nested.join(exe("mongod"))).unwrap();
        fs::write(nested.join("keep"), "x").unwrap();

        let all = Keep::UsedWithin(Duration::ZERO);
        assert_eq!(prune(cache.path(), all).unwrap(), []);
        for kept in [
            target.join(exe("mongod")),
            spaced.join(exe("mongod")),
            digits.join(exe("mongod")),
            nested.join("keep"),
        ] {
            assert!(kept.exists(), "{}", kept.display());
        }

        // Stray directories in a real entry, even one named like a binary,
        // neither go nor stop pruning.
        let real = add(cache.path(), "7.0.14", 40);
        fs::create_dir(real.join("stray")).unwrap();
        fs::create_dir(real.join(exe("mongos"))).unwrap();
        assert_eq!(prune(cache.path(), all).unwrap().len(), 1);
        assert!(!real.join(exe("mongod")).exists() && real.join("stray").exists());
        assert!(real.join(exe("mongos")).is_dir());
    }

    #[cfg(windows)]
    #[test]
    fn a_running_binary_keeps_the_whole_entry() {
        let cache = tempfile::tempdir().unwrap();
        let dir = add(cache.path(), "8.0.4", 40);
        // Any program that waits for input will do as a `mongos`.
        fs::copy(
            std::env::var_os("ComSpec").unwrap(),
            dir.join(exe("mongos")),
        )
        .unwrap();
        let mut router = std::process::Command::new(dir.join(exe("mongos")))
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap();

        let all = Keep::UsedWithin(Duration::ZERO);
        let removed = prune(cache.path(), all);
        router.kill().unwrap();
        router.wait().unwrap();
        assert_eq!(removed.unwrap(), []);
        assert!(dir.join(exe("mongod")).exists() && dir.join(exe("mongos")).exists());
    }

    #[test]
    fn skips_binaries_in_use_or_being_downloaded() {
        let cache = tempfile::tempdir().unwrap();
        let used = add(cache.path(), "8.0.4", 40);
        let downloading = add(cache.path(), "7.0.14", 40);
        let users = [hold(&used).unwrap(), hold(&used).unwrap()];
        let download = File::create(downloading.join(DOWNLOAD_LOCK)).unwrap();
        download.lock().unwrap();

        let all = Keep::UsedWithin(Duration::ZERO);
        assert_eq!(prune(cache.path(), all).unwrap(), []);
        assert!(used.join(exe("mongod")).exists() && downloading.join(exe("mongod")).exists());
        drop((users, download));
        assert_eq!(prune(cache.path(), all).unwrap().len(), 2);
    }
}
