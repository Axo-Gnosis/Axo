//! Error types for `axo-agy`.

use std::path::PathBuf;

/// Failures produced by `axo-agy` binary resolution, plugin staging, search, usage, or ACP wiring.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Axo(#[from] axo::Error),
    #[error("agy binary not found: {0}")]
    BinaryNotFound(String),
    #[error("agy version {found} is older than the minimum supported version {minimum}")]
    UnsupportedVersion { found: String, minimum: String },
    #[error("managed agy binary cannot run on this platform: {0}")]
    PlatformUnsupported(String),
    #[error("SHA-256 mismatch for {path}: expected {expected}, got {actual}")]
    ChecksumMismatch {
        path: PathBuf,
        expected: String,
        actual: String,
    },
    #[error("invalid ACP Registry manifest: {0}")]
    InvalidManifest(String),
    #[error("axo-agy-hook binary not found: {0}")]
    HookBinaryNotFound(String),
    #[error("agy command failed: {0}")]
    CommandFailed(String),
}

impl From<Error> for axo::Error {
    fn from(error: Error) -> Self {
        match error {
            Error::Axo(err) => err,
            other => axo::Error::Host(Box::new(other)),
        }
    }
}
