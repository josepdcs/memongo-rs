//! Locating and downloading `mongod` binaries.
//!
//! Most users only need [`crate::start`]; these lower-level helpers are
//! exposed to pre-download binaries (e.g. in a CI cache step) or to inspect
//! which URL would be used on a given system.
pub mod cache;
pub(crate) mod catalog;
mod download_spec;
mod get_or_download;

pub(crate) use download_spec::{DOWNLOAD_BASE_URL, mirrored};
pub use download_spec::{DownloadSpec, SystemInfo, make_download_spec, make_download_spec_for};
pub(crate) use get_or_download::get_or_download_binaries;
pub use get_or_download::{
    DEFAULT_DOWNLOAD_TIMEOUT, directory_name_for_url, get_or_download_mongod,
};
