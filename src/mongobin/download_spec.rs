use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use crate::error::{Error, Result};

type Version = [u32; 3];

/// Where MongoDB publishes its community tarballs.
pub(crate) const DOWNLOAD_BASE_URL: &str = "https://fastdl.mongodb.org";

/// `url` with [`DOWNLOAD_BASE_URL`] replaced by `mirror`, if any. The path is
/// appended to the mirror's, keeping its query (e.g. an access token).
pub(crate) fn mirrored(url: String, mirror: Option<&str>) -> String {
    let (Some(mirror), Some(path)) = (mirror, url.strip_prefix(DOWNLOAD_BASE_URL)) else {
        return url;
    };
    match url::Url::parse(mirror) {
        Ok(mut base) if !base.cannot_be_a_base() => {
            base.set_path(&format!("{}{path}", base.path().trim_end_matches('/')));
            base.set_fragment(None);
            base.into()
        }
        // Not a usable URL: the download reports it.
        _ => format!("{}{path}", mirror.trim_end_matches('/')),
    }
}

/// Describes the host system; overridable for tests.
#[derive(Debug, Clone)]
pub struct SystemInfo {
    /// Rust `std::env::consts::OS` value ("linux", "macos", ...).
    pub os: String,
    /// Rust `std::env::consts::ARCH` value ("x86_64", "aarch64", ...).
    pub arch: String,
    /// Path to `os-release`, used to detect the Linux distribution.
    pub etc_os_release: PathBuf,
    /// Path to `redhat-release`, used to detect RHEL 6.
    pub etc_redhat_release: PathBuf,
}

impl Default for SystemInfo {
    fn default() -> Self {
        SystemInfo {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
            etc_os_release: "/etc/os-release".into(),
            etc_redhat_release: "/etc/redhat-release".into(),
        }
    }
}

/// Specifies what copy of MongoDB to download.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadSpec {
    /// MongoDB version, e.g. "7.0.14".
    pub version: String,
    /// "osx", "linux" or "windows".
    pub platform: String,
    /// True if the "ssl" macOS build is needed (versions < 4.2).
    pub ssl_build_needed: bool,
    /// "x86_64", "arm64" or "aarch64".
    pub arch: String,
    /// e.g. "ubuntu2204", "debian12", "rhel80", "amazon2"; empty for other
    /// linux or macOS.
    pub os_name: String,
}

impl DownloadSpec {
    /// Returns the download URL on the MongoDB website.
    pub fn download_url(&self) -> String {
        let mut name = String::from("mongodb-");
        if self.platform == "windows" {
            name += &format!("windows-{}-{}.zip", self.arch, self.version);
        } else if self.platform == "linux" {
            name += &format!("linux-{}-", self.arch);
            if !self.os_name.is_empty() {
                name += &format!("{}-", self.os_name);
            }
            name += &format!("{}.tgz", self.version);
        } else {
            name += if self.ssl_build_needed {
                "osx-ssl-"
            } else {
                "macos-"
            };
            name += &format!("{}-{}.tgz", self.arch, self.version);
        }
        format!("{DOWNLOAD_BASE_URL}/{}/{}", self.platform, name)
    }
}

/// Returns a [`DownloadSpec`] for the current operating system.
pub fn make_download_spec(version: &str) -> Result<DownloadSpec> {
    make_download_spec_for(version, &SystemInfo::default())
}

/// Returns a [`DownloadSpec`] for the given system.
pub fn make_download_spec_for(version: &str, sys: &SystemInfo) -> Result<DownloadSpec> {
    let parsed = parse_version(version)?;
    let platform = detect_platform(sys)?;
    if platform == "windows" {
        return windows_spec(version, parsed, sys);
    }

    let ssl_build_needed = platform == "osx" && !version_gte(parsed, [4, 2, 0]);

    let mut os_name = detect_os_name(sys, parsed);
    if platform == "linux" && os_name.is_empty() && version_gte(parsed, [4, 2, 0]) {
        return Err(Error::UnsupportedSystem(format!(
            "no MongoDB {version} build is available for this Linux distribution or release \
             (generic Linux tarballs were removed in 4.2). Set download_url or mongod_bin, \
             or use a supported distro."
        )));
    }

    let arch = detect_arch(sys, platform, &mut os_name, parsed)?;

    Ok(DownloadSpec {
        version: version.to_string(),
        platform: platform.to_string(),
        ssl_build_needed,
        arch,
        os_name,
    })
}

fn parse_version(version: &str) -> Result<Version> {
    let err = |msg: &str| Error::UnsupportedMongoVersion {
        version: version.to_string(),
        msg: msg.to_string(),
    };
    let parts: Vec<&str> = version.split('.').collect();
    if parts.len() < 3 {
        return Err(err("MongoDB version number must be in the form x.y.z"));
    }
    let major: u32 = parts[0]
        .parse()
        .map_err(|_| err("Could not parse major version"))?;
    let minor: u32 = parts[1]
        .parse()
        .map_err(|_| err("Could not parse minor version"))?;
    let patch: u32 = parts[2]
        .parse()
        .map_err(|_| err("Could not parse patch version"))?;

    if major < 3 || (major == 3 && minor < 2) {
        return Err(err("Only Mongo version 3.2 and above are supported"));
    }
    Ok([major, minor, patch])
}

/// MongoDB ships a single Windows build, for x86_64; older releases are named
/// after the Windows version they need.
fn windows_spec(version: &str, parsed: Version, sys: &SystemInfo) -> Result<DownloadSpec> {
    if !matches!(sys.arch.as_str(), "x86_64" | "amd64") {
        return Err(Error::UnsupportedSystem(format!(
            "there are no MongoDB builds for Windows on {}",
            sys.arch
        )));
    }
    if !version_gte(parsed, [4, 4, 0]) {
        return Err(Error::UnsupportedMongoVersion {
            version: version.to_string(),
            msg: "only MongoDB 4.4 and above are supported on Windows".into(),
        });
    }
    Ok(DownloadSpec {
        version: version.to_string(),
        platform: "windows".into(),
        ssl_build_needed: false,
        arch: "x86_64".into(),
        os_name: String::new(),
    })
}

fn detect_platform(sys: &SystemInfo) -> Result<&'static str> {
    match sys.os.as_str() {
        "macos" | "darwin" => Ok("osx"),
        "linux" => Ok("linux"),
        "windows" => Ok("windows"),
        other => Err(Error::UnsupportedSystem(format!(
            "your platform, {other}, is not supported"
        ))),
    }
}

fn detect_arch(
    sys: &SystemInfo,
    platform: &str,
    os_name: &mut String,
    v: Version,
) -> Result<String> {
    match sys.arch.as_str() {
        "x86_64" | "amd64" => Ok("x86_64".into()),
        "aarch64" | "arm64" => arm64_arch(sys, platform, os_name, v),
        other => Err(Error::UnsupportedSystem(format!(
            "your architecture, {other}, is not supported"
        ))),
    }
}

fn arm64_arch(
    sys: &SystemInfo,
    platform: &str,
    os_name: &mut String,
    v: Version,
) -> Result<String> {
    if !version_gte(v, [3, 4, 0]) {
        return Err(Error::UnsupportedSystem(
            "arm64 support was introduced in Mongo 3.4.0".into(),
        ));
    }

    // ubuntu1604 arm support was introduced in 3.4.0 and removed in 4.0.27
    if os_name == "ubuntu1604" && !version_gte(v, [4, 0, 27]) {
        return Ok("arm64".into());
    }

    // MongoDB's RHEL 8 ARM builds are named after RHEL 8.2.
    if os_name == "rhel80" && version_gte(v, [4, 4, 4]) {
        *os_name = "rhel82".into();
    }

    // The x86_64 and ARM builds of these targets share the os name; the
    // version ranges were checked against https://downloads.mongodb.org/full.json.
    let aarch64 = match os_name.as_str() {
        "ubuntu2604" | "ubuntu2404" | "ubuntu2204" | "ubuntu2004" => true,
        "ubuntu1804" => version_gte(v, [4, 2, 0]),
        "amazon2023" | "rhel10" | "rhel93" | "rhel8" | "rhel82" => true,
        "amazon2" => version_gte(v, [4, 2, 13]),
        "rhel90" => version_gte(v, [6, 0, 7]),
        _ => false,
    };
    if aarch64 {
        return Ok("aarch64".into());
    }

    if platform == "osx" && version_gte(v, [6, 0, 0]) {
        return Ok("arm64".into());
    }

    let os = if os_name.is_empty() {
        platform
    } else {
        os_name.as_str()
    };
    Err(Error::UnsupportedSystem(format!(
        "Mongo doesn't support your environment, {}/{}, on version {}.{}.{}",
        os, sys.arch, v[0], v[1], v[2]
    )))
}

fn detect_os_name(sys: &SystemInfo, v: Version) -> String {
    if sys.os != "linux" {
        return String::new();
    }
    if let Ok(content) = fs::read_to_string(&sys.etc_os_release) {
        return os_name_from_os_release(&parse_os_release(&content), v);
    }
    if let Ok(content) = fs::read_to_string(&sys.etc_redhat_release) {
        return os_name_from_redhat_release(&content);
    }
    String::new()
}

fn parse_os_release(content: &str) -> HashMap<String, String> {
    content
        .lines()
        .filter_map(|line| {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                return None;
            }
            let (k, val) = line.split_once('=')?;
            let val = val.trim().trim_matches(|c| c == '"' || c == '\'');
            Some((k.trim().to_string(), val.to_string()))
        })
        .collect()
}

fn version_gte(a: Version, b: Version) -> bool {
    a >= b
}

/// `min <= v < end`: MongoDB published builds for a distro release only in
/// that range.
fn in_range(v: Version, min: Version, end: Version) -> bool {
    v >= min && v < end
}

fn os_name_from_os_release(rel: &HashMap<String, String>, v: Version) -> String {
    let get = |k: &str| rel.get(k).map(String::as_str).unwrap_or("");
    let id = get("ID");
    let id_like: Vec<&str> = get("ID_LIKE").split_whitespace().collect();
    let mut version_id = get("VERSION_ID").split('.').map(|s| s.parse::<u32>().ok());
    let major: Option<u32> = version_id.next().flatten();
    let minor: u32 = version_id.next().flatten().unwrap_or(0);

    match id {
        "ubuntu" => major.map(|m| ubuntu(m, v)).unwrap_or_default(),
        "debian" => major.map(|m| debian(m, v)).unwrap_or_default(),
        "amzn" => major.map(|m| amzn(m, v)).unwrap_or_default(),
        "sles" | "sled" | "opensuse-leap" => major.map(|m| suse(m, v)).unwrap_or_default(),
        _ if is_rhel_like(id, &id_like) => major.map(|m| rhel(m, minor, v)).unwrap_or_default(),
        // Derivatives (Linux Mint, Pop!_OS, KDE neon, elementary, ...) carry
        // their own VERSION_ID, so map the upstream codename instead.
        _ if id_like.contains(&"ubuntu") => ubuntu_codename_major(get("UBUNTU_CODENAME"))
            .map(|m| ubuntu(m, v))
            .unwrap_or_default(),
        _ if id_like.contains(&"debian") => {
            let codename = match get("DEBIAN_CODENAME") {
                "" => get("VERSION_CODENAME"),
                c => c,
            };
            debian_codename_major(codename)
                .map(|m| debian(m, v))
                .unwrap_or_default()
        }
        _ => String::new(),
    }
}

fn is_rhel_like(id: &str, id_like: &[&str]) -> bool {
    matches!(id, "rhel" | "centos" | "rocky" | "almalinux" | "ol")
        || id_like.iter().any(|l| matches!(*l, "rhel" | "centos"))
}

fn rhel(major: u32, minor: u32, v: Version) -> String {
    const V8: Version = [8, 0, 0];
    let name = if major >= 10 && rhel10_available(v) {
        "rhel10"
    } else if (major > 9 || (major == 9 && minor >= 3)) && version_gte(v, V8) {
        "rhel93"
    } else if major >= 8 && version_gte(v, V8) {
        // From 8.0 the RHEL 8 build is named "rhel8" and also serves RHEL < 9.3.
        "rhel8"
    } else if major >= 9 && in_range(v, [6, 0, 3], V8) {
        "rhel90"
    } else if major >= 8 && in_range(v, [4, 0, 14], V8) {
        "rhel80"
    } else if major >= 7 && !version_gte(v, V8) {
        "rhel70"
    } else {
        ""
    };
    name.into()
}

/// RHEL 10 builds exist from 9.0 and were backported to some patch series.
fn rhel10_available(v: Version) -> bool {
    match [v[0], v[1]] {
        [7, 0] => v[2] >= 41,
        [8, 0] => v[2] >= 28,
        [8, 3] => v[2] >= 7,
        _ => version_gte(v, [9, 0, 0]),
    }
}

fn suse(major: u32, v: Version) -> String {
    let name = if major >= 16 && version_gte(v, [9, 0, 2]) {
        "suse16"
    } else if major >= 15 && version_gte(v, [4, 2, 1]) {
        "suse15"
    } else if major >= 12 && !version_gte(v, [8, 0, 0]) {
        "suse12"
    } else {
        ""
    };
    name.into()
}

fn ubuntu_codename_major(codename: &str) -> Option<u32> {
    Some(match codename {
        "resolute" => 26,
        "noble" => 24,
        "jammy" => 22,
        "focal" => 20,
        "bionic" => 18,
        "xenial" => 16,
        "trusty" => 14,
        _ => return None,
    })
}

fn debian_codename_major(codename: &str) -> Option<u32> {
    Some(match codename {
        "trixie" => 13,
        "bookworm" => 12,
        "bullseye" => 11,
        "buster" => 10,
        "stretch" => 9,
        "jessie" => 8,
        _ => return None,
    })
}

fn ubuntu(major: u32, v: Version) -> String {
    let name = if major >= 26 && version_gte(v, [9, 0, 4]) {
        "ubuntu2604"
    } else if major >= 24 && version_gte(v, [8, 0, 0]) {
        "ubuntu2404"
    } else if major >= 22 && version_gte(v, [6, 0, 4]) {
        "ubuntu2204"
    } else if major >= 20 && in_range(v, [4, 4, 0], [9, 0, 0]) {
        "ubuntu2004"
    } else if major >= 18 && in_range(v, [4, 0, 1], [7, 0, 0]) {
        "ubuntu1804"
    } else if major >= 16 && in_range(v, [3, 2, 7], [5, 0, 0]) {
        "ubuntu1604"
    } else if major >= 14 && !version_gte(v, [4, 2, 0]) {
        "ubuntu1404"
    } else {
        ""
    };
    name.into()
}

fn debian(major: u32, v: Version) -> String {
    let name = if major >= 13 && version_gte(v, [9, 0, 2]) {
        "debian13"
    } else if major >= 12 && version_gte(v, [7, 0, 3]) {
        "debian12"
    } else if major >= 11 && in_range(v, [5, 0, 8], [8, 0, 0]) {
        "debian11"
    } else if major >= 10 && in_range(v, [4, 2, 1], [7, 0, 0]) {
        "debian10"
    } else if major >= 9 && in_range(v, [3, 6, 5], [6, 0, 0]) {
        "debian92"
    } else if major >= 8 && in_range(v, [3, 2, 8], [4, 2, 0]) {
        "debian81"
    } else {
        ""
    };
    name.into()
}

fn amzn(major: u32, v: Version) -> String {
    if major >= 2023 && version_gte(v, [7, 0, 0]) {
        "amazon2023".into()
    } else if major == 2 && in_range(v, [4, 0, 0], [9, 0, 0]) {
        "amazon2".into()
    } else if version_gte(v, [9, 0, 0]) {
        String::new()
    } else {
        // Versions before 2 carry the release date, not a real version number
        "amazon".into()
    }
}

fn os_name_from_redhat_release(content: &str) -> String {
    // RHEL 7 uses /etc/os-release, so only RHEL 6 is detected here
    if content.contains("release 6") {
        "rhel62".into()
    } else {
        String::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn sys(os: &str, arch: &str, os_release: Option<&str>) -> (SystemInfo, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let osr = dir.path().join("os-release");
        if let Some(c) = os_release {
            fs::File::create(&osr)
                .unwrap()
                .write_all(c.as_bytes())
                .unwrap();
        }
        (
            SystemInfo {
                os: os.into(),
                arch: arch.into(),
                etc_os_release: osr,
                etc_redhat_release: dir.path().join("redhat-release"),
            },
            dir,
        )
    }

    fn url(os: &str, arch: &str, rel: Option<&str>, version: &str) -> Result<String> {
        let (s, _d) = sys(os, arch, rel);
        make_download_spec_for(version, &s).map(|s| s.download_url())
    }

    const UBUNTU2204: &str = "ID=ubuntu\nVERSION_ID=\"22.04\"\n";
    const DEBIAN12: &str = "ID=debian\nVERSION_ID=\"12\"\n";

    #[test]
    fn ubuntu_x86() {
        assert_eq!(
            url("linux", "x86_64", Some(UBUNTU2204), "6.0.4").unwrap(),
            "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2204-6.0.4.tgz"
        );
        // Older mongo falls back to an older ubuntu build
        assert_eq!(
            url("linux", "x86_64", Some(UBUNTU2204), "4.4.0").unwrap(),
            "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-ubuntu2004-4.4.0.tgz"
        );
    }

    #[test]
    fn debian_and_arm() {
        assert_eq!(
            url("linux", "x86_64", Some(DEBIAN12), "7.0.3").unwrap(),
            "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-debian12-7.0.3.tgz"
        );
        // debian12 builds only exist from 7.0.3
        assert!(
            url("linux", "x86_64", Some(DEBIAN12), "7.0.0")
                .unwrap()
                .contains("debian11")
        );
        assert_eq!(
            url("linux", "aarch64", Some(UBUNTU2204), "6.0.4").unwrap(),
            "https://fastdl.mongodb.org/linux/mongodb-linux-aarch64-ubuntu2204-6.0.4.tgz"
        );
    }

    #[test]
    fn macos() {
        assert_eq!(
            url("macos", "x86_64", None, "4.2.0").unwrap(),
            "https://fastdl.mongodb.org/osx/mongodb-macos-x86_64-4.2.0.tgz"
        );
        assert_eq!(
            url("macos", "x86_64", None, "3.6.0").unwrap(),
            "https://fastdl.mongodb.org/osx/mongodb-osx-ssl-x86_64-3.6.0.tgz"
        );
        assert_eq!(
            url("macos", "aarch64", None, "6.0.0").unwrap(),
            "https://fastdl.mongodb.org/osx/mongodb-macos-arm64-6.0.0.tgz"
        );
        assert!(url("macos", "aarch64", None, "5.0.0").is_err());
    }

    #[test]
    fn generic_linux_only_before_4_2() {
        assert!(matches!(
            url("linux", "x86_64", None, "4.2.0"),
            Err(Error::UnsupportedSystem(_))
        ));
        assert_eq!(
            url("linux", "x86_64", None, "4.0.0").unwrap(),
            "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-4.0.0.tgz"
        );
    }

    #[test]
    fn rejects_bad_versions_and_systems() {
        assert!(matches!(
            url("linux", "x86_64", Some(UBUNTU2204), "6.0"),
            Err(Error::UnsupportedMongoVersion { .. })
        ));
        assert!(matches!(
            url("linux", "x86_64", Some(UBUNTU2204), "3.1.9"),
            Err(Error::UnsupportedMongoVersion { .. })
        ));
        assert_eq!(
            url("windows", "x86_64", None, "7.0.14").unwrap(),
            "https://fastdl.mongodb.org/windows/mongodb-windows-x86_64-7.0.14.zip"
        );
        assert!(url("windows", "x86_64", None, "4.2.25").is_err());
        assert!(url("windows", "aarch64", None, "7.0.14").is_err());
        assert!(url("freebsd", "x86_64", None, "7.0.14").is_err());
        assert!(url("linux", "riscv64", Some(UBUNTU2204), "6.0.4").is_err());
        assert!(url("linux", "aarch64", Some(UBUNTU2204), "3.2.0").is_err());
    }

    #[test]
    fn rhel_amazon_suse() {
        let r = |id: &str, ver: &str, mongo: &str| {
            url(
                "linux",
                "x86_64",
                Some(&format!("ID={id}\nVERSION_ID=\"{ver}\"\n")),
                mongo,
            )
            .unwrap()
        };
        assert!(r("rhel", "8.5", "5.0.0").contains("rhel80"));
        assert!(r("centos", "7", "5.0.0").contains("rhel70"));
        assert!(r("amzn", "2", "5.0.0").contains("amazon2"));
        assert!(r("sles", "12.5", "4.2.0").contains("suse12"));
        assert!(r("sles", "15.5", "6.0.4").contains("suse15"));
        assert!(r("opensuse-leap", "15.5", "7.0.14").contains("suse15"));
        assert!(r("rhel", "8.5", "3.6.0").contains("rhel70"));
        assert!(r("ol", "8.9", "6.0.4").contains("rhel80"));
    }

    #[test]
    fn derivatives_use_upstream_release() {
        let neon =
            "ID=neon\nID_LIKE=\"ubuntu debian\"\nVERSION_ID=\"24.04\"\nUBUNTU_CODENAME=noble\n";
        assert!(
            url("linux", "x86_64", Some(neon), "8.0.4")
                .unwrap()
                .contains("ubuntu2404")
        );
        let mint =
            "ID=linuxmint\nID_LIKE=\"ubuntu debian\"\nVERSION_ID=\"21.3\"\nUBUNTU_CODENAME=jammy\n";
        assert!(
            url("linux", "x86_64", Some(mint), "7.0.14")
                .unwrap()
                .contains("ubuntu2204")
        );
        let lmde = "ID=linuxmint\nID_LIKE=debian\nVERSION_ID=\"6\"\nDEBIAN_CODENAME=bookworm\n";
        assert!(
            url("linux", "x86_64", Some(lmde), "7.0.14")
                .unwrap()
                .contains("debian12")
        );
        let alma_like = "ID=myrhel\nID_LIKE=\"rhel centos fedora\"\nVERSION_ID=\"9.4\"\n";
        assert!(
            url("linux", "x86_64", Some(alma_like), "7.0.14")
                .unwrap()
                .contains("rhel90")
        );
        let fedora = "ID=fedora\nVERSION_ID=40\n";
        assert!(url("linux", "x86_64", Some(fedora), "7.0.14").is_err());
    }

    #[test]
    fn recent_distros_and_versions() {
        let r = |id: &str, ver: &str, arch: &str, mongo: &str| {
            url(
                "linux",
                arch,
                Some(&format!("ID={id}\nVERSION_ID=\"{ver}\"\n")),
                mongo,
            )
            .unwrap()
        };
        assert!(r("ubuntu", "24.04", "x86_64", "8.0.4").contains("ubuntu2404"));
        assert!(r("ubuntu", "24.04", "aarch64", "8.2.0").contains("aarch64-ubuntu2404"));
        // Ubuntu 24.04 builds only exist from 8.0, older mongo uses 22.04
        assert!(r("ubuntu", "24.04", "x86_64", "7.0.14").contains("ubuntu2204"));
        assert!(r("rhel", "9.3", "x86_64", "8.0.0").contains("rhel93"));
        assert!(r("rocky", "9.3", "x86_64", "7.0.0").contains("rhel90"));
        assert!(r("rhel", "9.3", "x86_64", "6.0.4").contains("rhel90"));
        assert!(r("rhel", "9.3", "x86_64", "6.0.2").contains("rhel80"));
        assert!(r("amzn", "2023", "x86_64", "8.0.0").contains("amazon2023"));
        assert!(r("amzn", "2023", "aarch64", "7.0.0").contains("aarch64-amazon2023"));
        assert!(r("debian", "12", "x86_64", "8.0.0").contains("debian12"));
        assert_eq!(
            url("macos", "aarch64", None, "8.2.0").unwrap(),
            "https://fastdl.mongodb.org/osx/mongodb-macos-arm64-8.2.0.tgz"
        );
    }

    /// (ID, VERSION_ID, arch, mongo version, expected download file name).
    /// Every URL was checked to exist on fastdl.mongodb.org.
    const MATRIX: &[(&str, &str, &str, &str, &str)] = &[
        // MongoDB 9.0
        (
            "ubuntu",
            "26.04",
            "x86_64",
            "9.0.9",
            "x86_64-ubuntu2604-9.0.9",
        ),
        (
            "ubuntu",
            "26.04",
            "aarch64",
            "9.0.9",
            "aarch64-ubuntu2604-9.0.9",
        ),
        (
            "ubuntu",
            "26.04",
            "x86_64",
            "9.0.2",
            "x86_64-ubuntu2404-9.0.2",
        ),
        (
            "ubuntu",
            "24.04",
            "x86_64",
            "9.0.9",
            "x86_64-ubuntu2404-9.0.9",
        ),
        (
            "ubuntu",
            "22.04",
            "aarch64",
            "9.0.9",
            "aarch64-ubuntu2204-9.0.9",
        ),
        ("debian", "13", "x86_64", "9.0.9", "x86_64-debian13-9.0.9"),
        ("debian", "12", "x86_64", "9.0.9", "x86_64-debian12-9.0.9"),
        ("rhel", "10.0", "x86_64", "9.0.9", "x86_64-rhel10-9.0.9"),
        ("rocky", "9.4", "aarch64", "9.0.9", "aarch64-rhel93-9.0.9"),
        ("almalinux", "8.10", "x86_64", "9.0.9", "x86_64-rhel8-9.0.9"),
        (
            "amzn",
            "2023",
            "aarch64",
            "9.0.9",
            "aarch64-amazon2023-9.0.9",
        ),
        ("sles", "16.0", "x86_64", "9.0.9", "x86_64-suse16-9.0.9"),
        ("sles", "15.6", "x86_64", "9.0.9", "x86_64-suse15-9.0.9"),
        // MongoDB 8.3 / 8.2
        (
            "ubuntu",
            "24.04",
            "x86_64",
            "8.3.18",
            "x86_64-ubuntu2404-8.3.18",
        ),
        (
            "ubuntu",
            "20.04",
            "x86_64",
            "8.3.18",
            "x86_64-ubuntu2004-8.3.18",
        ),
        ("rhel", "10.0", "x86_64", "8.3.7", "x86_64-rhel10-8.3.7"),
        ("rhel", "10.0", "x86_64", "8.2.12", "x86_64-rhel93-8.2.12"),
        ("debian", "12", "x86_64", "8.2.12", "x86_64-debian12-8.2.12"),
        ("rhel", "9.3", "x86_64", "8.2.0", "x86_64-rhel93-8.2.0"),
        // MongoDB 8.0
        ("rhel", "10.0", "x86_64", "8.0.40", "x86_64-rhel10-8.0.40"),
        ("rhel", "9.2", "x86_64", "8.0.4", "x86_64-rhel8-8.0.4"),
        ("centos", "8", "aarch64", "8.0.4", "aarch64-rhel8-8.0.4"),
        ("amzn", "2", "x86_64", "8.0.4", "x86_64-amazon2-8.0.4"),
        (
            "ubuntu",
            "20.04",
            "aarch64",
            "8.0.4",
            "aarch64-ubuntu2004-8.0.4",
        ),
        ("sles", "15.5", "x86_64", "8.0.4", "x86_64-suse15-8.0.4"),
        // Older series keep working
        ("rhel", "10.0", "x86_64", "7.0.41", "x86_64-rhel10-7.0.41"),
        ("rhel", "9.3", "x86_64", "7.0.14", "x86_64-rhel90-7.0.14"),
        ("rhel", "8.5", "aarch64", "6.0.4", "aarch64-rhel82-6.0.4"),
        ("rhel", "7.9", "x86_64", "7.0.14", "x86_64-rhel70-7.0.14"),
        ("debian", "11", "x86_64", "7.0.14", "x86_64-debian11-7.0.14"),
        (
            "ubuntu",
            "18.04",
            "x86_64",
            "6.0.4",
            "x86_64-ubuntu1804-6.0.4",
        ),
        (
            "ubuntu",
            "22.04",
            "x86_64",
            "3.6.0",
            "x86_64-ubuntu1604-3.6.0",
        ),
        ("sles", "12.5", "x86_64", "7.0.14", "x86_64-suse12-7.0.14"),
    ];

    #[test]
    fn download_matrix() {
        for &(id, ver, arch, mongo, want) in MATRIX {
            let rel = format!("ID={id}\nVERSION_ID=\"{ver}\"\n");
            let got = url("linux", arch, Some(&rel), mongo)
                .unwrap_or_else(|e| panic!("{id} {ver} {arch} {mongo}: {e}"));
            assert_eq!(
                got,
                format!("https://fastdl.mongodb.org/linux/mongodb-linux-{want}.tgz"),
                "{id} {ver} {arch} {mongo}"
            );
        }
    }

    #[test]
    fn retired_distro_builds_are_errors() {
        for (id, ver, arch, mongo) in [
            ("ubuntu", "20.04", "x86_64", "9.0.9"),
            ("ubuntu", "18.04", "x86_64", "8.0.4"),
            ("debian", "11", "x86_64", "8.0.4"),
            ("rhel", "7.9", "x86_64", "8.0.4"),
            ("amzn", "2", "x86_64", "9.0.9"),
            ("sles", "12.5", "x86_64", "8.0.4"),
            ("debian", "13", "aarch64", "9.0.9"),
        ] {
            let rel = format!("ID={id}\nVERSION_ID=\"{ver}\"\n");
            assert!(
                matches!(
                    url("linux", arch, Some(&rel), mongo),
                    Err(Error::UnsupportedSystem(_))
                ),
                "{id} {ver} {arch} {mongo}"
            );
        }
    }

    #[test]
    fn macos_9() {
        assert_eq!(
            url("macos", "aarch64", None, "9.0.9").unwrap(),
            "https://fastdl.mongodb.org/osx/mongodb-macos-arm64-9.0.9.tgz"
        );
        assert_eq!(
            url("macos", "x86_64", None, "9.0.9").unwrap(),
            "https://fastdl.mongodb.org/osx/mongodb-macos-x86_64-9.0.9.tgz"
        );
    }

    #[test]
    fn newest_codenames() {
        let rel =
            "ID=neon\nID_LIKE=\"ubuntu debian\"\nVERSION_ID=\"26.04\"\nUBUNTU_CODENAME=resolute\n";
        assert!(
            url("linux", "x86_64", Some(rel), "9.0.9")
                .unwrap()
                .contains("ubuntu2604")
        );
        let rel = "ID=lmde\nID_LIKE=debian\nVERSION_ID=\"7\"\nDEBIAN_CODENAME=trixie\n";
        assert!(
            url("linux", "x86_64", Some(rel), "9.0.9")
                .unwrap()
                .contains("debian13")
        );
    }

    #[test]
    fn redhat6_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let rh = dir.path().join("redhat-release");
        fs::write(&rh, "CentOS release 6.10 (Final)").unwrap();
        let s = SystemInfo {
            os: "linux".into(),
            arch: "x86_64".into(),
            etc_os_release: dir.path().join("missing"),
            etc_redhat_release: rh,
        };
        let spec = make_download_spec_for("3.6.0", &s).unwrap();
        assert_eq!(spec.os_name, "rhel62");
    }
}
