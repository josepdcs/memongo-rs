use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use crate::error::{Error, Result};

type Version = [u32; 3];

/// Describes the host system; overridable for tests.
#[derive(Debug, Clone)]
pub struct SystemInfo {
    /// Rust `std::env::consts::OS` value ("linux", "macos", ...).
    pub os: String,
    /// Rust `std::env::consts::ARCH` value ("x86_64", "aarch64", ...).
    pub arch: String,
    pub etc_os_release: PathBuf,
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
    pub version: String,
    /// "osx" or "linux".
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
        if self.platform == "linux" {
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
        format!("https://fastdl.mongodb.org/{}/{}", self.platform, name)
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

    let ssl_build_needed = platform == "osx" && !version_gte(parsed, [4, 2, 0]);

    let os_name = detect_os_name(sys, parsed);
    if platform == "linux" && os_name.is_empty() && version_gte(parsed, [4, 2, 0]) {
        return Err(Error::UnsupportedSystem(
            "MongoDB 4.2 removed support for generic linux tarballs. Specify the download URL manually or use a supported distro. See: https://www.mongodb.com/blog/post/a-proposal-to-endoflife-our-generic-linux-tar-packages".into(),
        ));
    }

    let arch = detect_arch(sys, platform, &os_name, parsed)?;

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

fn detect_platform(sys: &SystemInfo) -> Result<&'static str> {
    match sys.os.as_str() {
        "macos" | "darwin" => Ok("osx"),
        "linux" => Ok("linux"),
        other => Err(Error::UnsupportedSystem(format!(
            "your platform, {other}, is not supported"
        ))),
    }
}

fn detect_arch(sys: &SystemInfo, platform: &str, os_name: &str, v: Version) -> Result<String> {
    match sys.arch.as_str() {
        "x86_64" | "amd64" => Ok("x86_64".into()),
        "aarch64" | "arm64" => arm64_arch(sys, platform, os_name, v),
        other => Err(Error::UnsupportedSystem(format!(
            "your architecture, {other}, is not supported"
        ))),
    }
}

fn arm64_arch(sys: &SystemInfo, platform: &str, os_name: &str, v: Version) -> Result<String> {
    if !version_gte(v, [3, 4, 0]) {
        return Err(Error::UnsupportedSystem(
            "arm64 support was introduced in Mongo 3.4.0".into(),
        ));
    }

    // ubuntu1604 arm support was introduced in 3.4.0 and removed in 4.0.27
    if os_name == "ubuntu1604" && !version_gte(v, [4, 0, 27]) {
        return Ok("arm64".into());
    }

    let aarch64 = (os_name == "ubuntu2404" && version_gte(v, [8, 0, 0]))
        || (os_name == "amazon2023" && version_gte(v, [7, 0, 0]))
        || (os_name == "rhel90" && version_gte(v, [7, 0, 0]))
        || (os_name == "ubuntu1804" && version_gte(v, [4, 2, 0]))
        || (os_name == "ubuntu2004" && version_gte(v, [4, 4, 0]))
        || (os_name == "ubuntu2204" && version_gte(v, [6, 0, 4]))
        || (os_name == "amazon2" && version_gte(v, [4, 2, 13]))
        || (os_name == "rhel82" && version_gte(v, [4, 4, 4]));
    if aarch64 {
        return Ok("aarch64".into());
    }

    if platform == "osx" && version_gte(v, [6, 0, 0]) {
        return Ok("arm64".into());
    }

    let os = if os_name.is_empty() { platform } else { os_name };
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

fn os_name_from_os_release(rel: &HashMap<String, String>, v: Version) -> String {
    let id = rel.get("ID").map(String::as_str).unwrap_or("");
    let major: u32 = match rel
        .get("VERSION_ID")
        .map(String::as_str)
        .unwrap_or("")
        .split('.')
        .next()
        .and_then(|s| s.parse().ok())
    {
        Some(m) => m,
        None => return String::new(),
    };

    match id {
        "ubuntu" => ubuntu(major, v),
        "sles" if major >= 12 => "suse12".into(),
        "centos" | "rhel" | "rocky" | "almalinux" if major >= 9 && version_gte(v, [7, 0, 0]) => {
            "rhel90".into()
        }
        "centos" | "rhel" | "rocky" | "almalinux" if major >= 8 => "rhel80".into(),
        "centos" | "rhel" | "rocky" | "almalinux" if major == 7 => "rhel70".into(),
        "debian" => debian(major, v),
        "amzn" => amzn(major, v),
        _ => String::new(),
    }
}

fn ubuntu(major: u32, v: Version) -> String {
    let name = if major >= 24 && version_gte(v, [8, 0, 0]) {
        "ubuntu2404"
    } else if major >= 22 && version_gte(v, [6, 0, 4]) {
        "ubuntu2204"
    } else if major >= 20 && version_gte(v, [4, 4, 0]) {
        "ubuntu2004"
    } else if major >= 18 && version_gte(v, [4, 0, 1]) {
        "ubuntu1804"
    } else if major >= 16 && version_gte(v, [3, 2, 7]) {
        "ubuntu1604"
    } else if major >= 14 {
        "ubuntu1404"
    } else {
        ""
    };
    name.into()
}

fn debian(major: u32, v: Version) -> String {
    let name = if major >= 12 && version_gte(v, [7, 0, 0]) {
        "debian12"
    } else if major >= 11 && version_gte(v, [5, 0, 8]) {
        "debian11"
    } else if major >= 10 && version_gte(v, [4, 2, 1]) {
        "debian10"
    } else if major >= 9 && version_gte(v, [3, 6, 5]) {
        "debian92"
    } else if major >= 8 && version_gte(v, [3, 2, 8]) {
        "debian81"
    } else {
        ""
    };
    name.into()
}

fn amzn(major: u32, v: Version) -> String {
    if major >= 2023 && version_gte(v, [7, 0, 0]) {
        "amazon2023".into()
    } else if major == 2 && version_gte(v, [4, 0, 0]) {
        "amazon2".into()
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
            fs::File::create(&osr).unwrap().write_all(c.as_bytes()).unwrap();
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
            url("linux", "x86_64", Some(DEBIAN12), "7.0.0").unwrap(),
            "https://fastdl.mongodb.org/linux/mongodb-linux-x86_64-debian12-7.0.0.tgz"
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
        assert!(url("windows", "x86_64", None, "6.0.4").is_err());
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
        assert!(r("rhel", "9.3", "x86_64", "8.0.0").contains("rhel90"));
        assert!(r("rocky", "9.3", "x86_64", "7.0.0").contains("rhel90"));
        assert!(r("rhel", "9.3", "x86_64", "6.0.4").contains("rhel80"));
        assert!(r("amzn", "2023", "x86_64", "8.0.0").contains("amazon2023"));
        assert!(r("amzn", "2023", "aarch64", "7.0.0").contains("aarch64-amazon2023"));
        assert!(r("debian", "12", "x86_64", "8.0.0").contains("debian12"));
        assert_eq!(
            url("macos", "aarch64", None, "8.2.0").unwrap(),
            "https://fastdl.mongodb.org/osx/mongodb-macos-arm64-8.2.0.tgz"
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
