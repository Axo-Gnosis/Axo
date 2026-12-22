//! Binary discovery, verified ACP Registry downloads, and managed installs for `agy`.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fmt::Write as _;
use std::io::{ErrorKind, Write as _};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axo::{EnvMap, ProcessSupervisor};

use flate2::read::GzDecoder;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tar::{Archive, EntryType};
use tokio::io::AsyncWriteExt;
use tokio::sync::watch;

use crate::command::{self, Capture};
use crate::error::Error;

/// Minimum `agy` version supporting `_meta.antigravity.systemPrompt.append`.
pub const MIN_AGY_VERSION: &str = "1.5.29";

/// Official ACP Registry manifest endpoint.
pub const ACP_REGISTRY_URL: &str =
    "https://cdn.agentclientprotocol.com/registry/v1/latest/registry.json";

/// Agent identifier for Google Antigravity in the ACP Registry.
pub const AGY_REGISTRY_AGENT_ID: &str = "antigravity-acp";

const CURRENT_MANIFEST_FILE: &str = "current.json";
const VERSION_ARGS: &[&str] = &["--version"];
const VERSION_TIMEOUT: Duration = Duration::from_secs(10);

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Policy controlling how the `agy` binary is located or installed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinaryPolicy {
    /// Use a supported `agy` on `PATH`, else a managed install in `managed_dir`, downloading
    /// one when neither exists.
    Auto { managed_dir: PathBuf },
    /// Use only a supported `agy` on `PATH`; never download.
    PathOnly,
    /// Use exactly this binary, with no version check; never download.
    System(PathBuf),
    /// Always resolve and manage the binary inside this directory.
    Managed(PathBuf),
}

/// Origin of a resolved `agy` binary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinarySource {
    System,
    Managed,
}

/// A resolved `agy` executable on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedBinary {
    pub path: PathBuf,
    pub source: BinarySource,
    pub version: Option<String>,
}

/// Lifecycle and progress state for binary resolution and managed downloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BinaryState {
    Missing,
    Checking,
    Downloading { received: u64, total: Option<u64> },
    Extracting,
    Ready(ResolvedBinary),
    Failed(String),
}

/// Parsed ACP Registry binary release entry for a target platform.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistryRelease {
    pub version: String,
    pub archive: String,
    pub cmd: String,
    pub sha256: String,
    pub args: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ManagedCurrent {
    version: String,
    binary: String,
}

#[derive(Debug, Deserialize)]
struct RegistryManifest {
    #[serde(default)]
    agents: Vec<RegistryAgent>,
}

#[derive(Debug, Deserialize)]
struct RegistryAgent {
    id: String,
    #[serde(default)]
    version: String,
    #[serde(default)]
    distribution: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct RegistryDistribution {
    #[serde(default)]
    binary: HashMap<String, RegistryBinaryEntry>,
}

#[derive(Debug, Deserialize)]
struct RegistryBinaryEntry {
    #[serde(default)]
    archive: String,
    #[serde(default)]
    cmd: String,
    #[serde(default)]
    sha256: String,
    #[serde(default)]
    args: Option<Vec<String>>,
}

/// Maps the current compilation target to its ACP Registry binary platform key.
pub(crate) fn current_platform() -> Option<&'static str> {
    platform_key(std::env::consts::OS, std::env::consts::ARCH)
}

fn platform_key(os: &str, arch: &str) -> Option<&'static str> {
    match (os, arch) {
        ("macos", "aarch64") => Some("darwin-aarch64"),
        ("macos", "x86_64") => Some("darwin-x86_64"),
        ("linux", "x86_64") => Some("linux-x86_64"),
        ("linux", "aarch64") => Some("linux-aarch64"),
        ("windows", "x86_64") => Some("windows-x86_64"),
        ("windows", "aarch64") => Some("windows-aarch64"),
        _ => None,
    }
}

/// Parses an ACP Registry JSON document and extracts the binary release for `platform`.
pub(crate) fn parse_registry_release(body: &str, platform: &str) -> Result<RegistryRelease, Error> {
    let manifest: RegistryManifest = serde_json::from_str(body)?;
    let agent = manifest
        .agents
        .into_iter()
        .find(|entry| entry.id == AGY_REGISTRY_AGENT_ID)
        .ok_or_else(|| {
            Error::InvalidManifest(format!(
                "agent `{AGY_REGISTRY_AGENT_ID}` not found in registry"
            ))
        })?;

    validate_version_segment(&agent.version)?;

    let distribution_value = agent.distribution.ok_or_else(|| {
        Error::InvalidManifest(format!(
            "agent `{AGY_REGISTRY_AGENT_ID}` is missing `distribution`"
        ))
    })?;
    let distribution: RegistryDistribution = serde_json::from_value(distribution_value)?;
    if distribution.binary.is_empty() {
        return Err(Error::InvalidManifest(format!(
            "agent `{AGY_REGISTRY_AGENT_ID}` has no binary distributions"
        )));
    }

    let entry = distribution.binary.get(platform).ok_or_else(|| {
        Error::PlatformUnsupported(format!(
            "no `{AGY_REGISTRY_AGENT_ID}` binary release for platform `{platform}`"
        ))
    })?;

    if entry.archive.trim().is_empty() {
        return Err(Error::InvalidManifest(format!(
            "missing or empty `archive` for platform `{platform}`"
        )));
    }
    let parsed_url = url::Url::parse(&entry.archive).map_err(|err| {
        Error::InvalidManifest(format!(
            "invalid `archive` URL for platform `{platform}`: {err}"
        ))
    })?;
    if !matches!(parsed_url.scheme(), "http" | "https") {
        return Err(Error::InvalidManifest(format!(
            "unsupported `archive` URL scheme `{}` for platform `{platform}`",
            parsed_url.scheme()
        )));
    }

    if entry.cmd.trim().is_empty() {
        return Err(Error::InvalidManifest(format!(
            "missing or empty `cmd` for platform `{platform}`"
        )));
    }
    normalize_relative_path(&entry.cmd).map_err(|reason| {
        Error::InvalidManifest(format!("invalid `cmd` for platform `{platform}`: {reason}"))
    })?;

    if !is_valid_sha256(&entry.sha256) {
        return Err(Error::InvalidManifest(format!(
            "invalid `sha256` for platform `{platform}`: expected 64 hex characters"
        )));
    }

    Ok(RegistryRelease {
        version: agent.version,
        archive: entry.archive.clone(),
        cmd: entry.cmd.clone(),
        sha256: entry.sha256.clone(),
        args: entry.args.clone().unwrap_or_default(),
    })
}

/// Returns `true` when `found` is greater than or equal to `minimum` by numeric semver components.
///
/// Strips an optional leading `v`/`V` prefix and any `-prerelease` or `+build` suffix.
pub fn version_meets_minimum(found: &str, minimum: &str) -> bool {
    let (Some(found_parts), Some(min_parts)) =
        (parse_version_parts(found), parse_version_parts(minimum))
    else {
        return false;
    };

    let len = found_parts.len().max(min_parts.len());
    for i in 0..len {
        let a = found_parts.get(i).copied().unwrap_or(0);
        let b = min_parts.get(i).copied().unwrap_or(0);
        match a.cmp(&b) {
            std::cmp::Ordering::Greater => return true,
            std::cmp::Ordering::Less => return false,
            std::cmp::Ordering::Equal => {}
        }
    }
    true
}

/// Verifies that a dynamic glibc loader exists on Linux before downloading a managed binary.
///
/// Always returns `Ok(())` on non-Linux platforms.
pub(crate) fn check_linux_glibc_loader() -> Result<(), Error> {
    #[cfg(target_os = "linux")]
    {
        let expected_loader = if cfg!(target_arch = "x86_64") {
            Some("/lib64/ld-linux-x86-64.so.2")
        } else if cfg!(target_arch = "aarch64") {
            Some("/lib/ld-linux-aarch64.so.1")
        } else {
            None
        };

        if let Some(loader) = expected_loader
            && Path::new(loader).exists()
        {
            return Ok(());
        }

        if let Some(nix_ld) = std::env::var_os("NIX_LD")
            && !nix_ld.is_empty()
            && Path::new(&nix_ld).exists()
        {
            return Ok(());
        }

        if Path::new("/run/current-system/sw/share/nix-ld/lib/ld.so").exists() {
            return Ok(());
        }

        let loader_desc = expected_loader.unwrap_or("architecture glibc dynamic loader");
        Err(Error::PlatformUnsupported(format!(
            "dynamic glibc loader ({loader_desc}) was not found; on NixOS, either install `agy` via Nix (`BinaryPolicy::System` or on `PATH`) or enable `programs.nix-ld`"
        )))
    }

    #[cfg(not(target_os = "linux"))]
    {
        Ok(())
    }
}

/// Resolves an already-installed `agy` binary without touching the network.
///
/// A binary found on `PATH` (the `PATH` in `env`) must report at least [`MIN_AGY_VERSION`]
/// from `agy --version`; under [`BinaryPolicy::Auto`] an older one falls through to the
/// managed install.
pub(crate) async fn resolve_existing(
    policy: &BinaryPolicy,
    supervisor: &ProcessSupervisor,
    env: &EnvMap,
) -> Result<ResolvedBinary, Error> {
    match policy {
        BinaryPolicy::System(path) => {
            if path.is_file() {
                Ok(ResolvedBinary {
                    path: path.clone(),
                    source: BinarySource::System,
                    version: None,
                })
            } else {
                Err(Error::BinaryNotFound(format!(
                    "configured binary does not exist: {}",
                    path.display()
                )))
            }
        }
        BinaryPolicy::PathOnly => resolve_path(supervisor, env).await,
        BinaryPolicy::Managed(dir) => resolve_managed(dir).ok_or_else(|| no_managed(dir)),
        BinaryPolicy::Auto { managed_dir } => match resolve_path(supervisor, env).await {
            Ok(found) => Ok(found),
            Err(path_err) => resolve_managed(managed_dir).ok_or(path_err),
        },
    }
}

fn no_managed(dir: &Path) -> Error {
    Error::BinaryNotFound(format!(
        "no managed install in {}; call Agy::ensure_binary",
        dir.display()
    ))
}

async fn resolve_path(
    supervisor: &ProcessSupervisor,
    env: &EnvMap,
) -> Result<ResolvedBinary, Error> {
    let path = probe_path_binary(env).ok_or_else(|| {
        Error::BinaryNotFound("no `agy` on PATH; install Google Antigravity's `agy` CLI".into())
    })?;
    let output = command::run(
        &path,
        VERSION_ARGS,
        supervisor,
        env,
        VERSION_TIMEOUT,
        Capture::All,
    )
    .await?;
    if !output.status.success() {
        return Err(command::failure(
            &path,
            VERSION_ARGS,
            output.status,
            &output.stdout,
            &output.stderr,
        ));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let found = stdout
        .split_whitespace()
        .find(|token| parse_version_parts(token).is_some());
    match found {
        Some(version) if version_meets_minimum(version, MIN_AGY_VERSION) => Ok(ResolvedBinary {
            path,
            source: BinarySource::System,
            version: Some(version.to_owned()),
        }),
        other => Err(Error::UnsupportedVersion {
            found: other.unwrap_or_else(|| stdout.trim()).to_owned(),
            minimum: MIN_AGY_VERSION.to_owned(),
        }),
    }
}

/// Checks the ACP Registry and installs or updates the managed `agy` binary in `managed_dir`.
pub(crate) async fn update_managed(
    managed_dir: &Path,
    http: &reqwest::Client,
    registry_url: &str,
    progress: Option<&watch::Sender<BinaryState>>,
) -> Result<ResolvedBinary, Error> {
    update_managed_inner(managed_dir, http, registry_url, progress, false).await
}

async fn update_managed_inner(
    managed_dir: &Path,
    http: &reqwest::Client,
    registry_url: &str,
    progress: Option<&watch::Sender<BinaryState>>,
    skip_loader_check: bool,
) -> Result<ResolvedBinary, Error> {
    let result =
        update_managed_flow(managed_dir, http, registry_url, progress, skip_loader_check).await;

    match &result {
        Ok(resolved) => emit(progress, BinaryState::Ready(resolved.clone())),
        Err(err) => emit(progress, BinaryState::Failed(err.to_string())),
    }

    result
}

async fn update_managed_flow(
    managed_dir: &Path,
    http: &reqwest::Client,
    registry_url: &str,
    progress: Option<&watch::Sender<BinaryState>>,
    skip_loader_check: bool,
) -> Result<ResolvedBinary, Error> {
    emit(progress, BinaryState::Checking);

    if !skip_loader_check {
        check_linux_glibc_loader()?;
    }

    let platform = current_platform().ok_or_else(|| {
        Error::PlatformUnsupported(format!(
            "unsupported OS/arch `{}-{}`",
            std::env::consts::OS,
            std::env::consts::ARCH
        ))
    })?;

    let manifest_body = http
        .get(registry_url)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let release = parse_registry_release(&manifest_body, platform)?;
    let cmd_rel = normalize_relative_path(&release.cmd)
        .map_err(|reason| Error::InvalidManifest(format!("invalid `cmd`: {reason}")))?;

    if let Some(existing) = resolve_managed(managed_dir)
        && existing.version.as_deref() == Some(release.version.as_str())
    {
        return Ok(existing);
    }

    tokio::fs::create_dir_all(managed_dir).await?;

    let suffix = temp_suffix();
    let archive_part = managed_dir.join(format!(".download-{}-{suffix}.part", release.version));
    let staging_dir = managed_dir.join(format!(".staging-{}", release.version));

    let install_result = async {
        download_and_verify(&release, http, &archive_part, progress).await?;

        emit(progress, BinaryState::Extracting);

        if tokio::fs::try_exists(&staging_dir).await? {
            tokio::fs::remove_dir_all(&staging_dir).await?;
        }
        tokio::fs::create_dir_all(&staging_dir).await?;

        if is_tar_gz_url(&release.archive) {
            let archive_path = archive_part.clone();
            let dest_dir = staging_dir.clone();
            tokio::task::spawn_blocking(move || extract_tar_gz_safely(&archive_path, &dest_dir))
                .await
                .map_err(|err| std::io::Error::other(format!("extract task failed: {err}")))??;
        } else {
            let target = staging_dir.join(&cmd_rel);
            if let Some(parent) = target.parent() {
                tokio::fs::create_dir_all(parent).await?;
            }
            tokio::fs::copy(&archive_part, &target).await?;
        }

        let _ = tokio::fs::remove_file(&archive_part).await;

        let staged_binary = staging_dir.join(&cmd_rel);
        if !staged_binary.is_file() {
            return Err(Error::BinaryNotFound(format!(
                "expected binary `{}` not found in extracted release `{}`",
                cmd_rel.display(),
                release.version
            )));
        }

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(&staged_binary, std::fs::Permissions::from_mode(0o755))
                .await?;
        }

        let version_dir = managed_dir.join(&release.version);
        if tokio::fs::try_exists(&version_dir).await? {
            tokio::fs::remove_dir_all(&version_dir).await?;
        }
        tokio::fs::rename(&staging_dir, &version_dir).await?;

        let binary_rel = format!("{}/{}", release.version, path_to_slash_string(&cmd_rel));
        write_current_atomic(
            managed_dir,
            &ManagedCurrent {
                version: release.version.clone(),
                binary: binary_rel,
            },
        )
        .await?;

        remove_old_versions(managed_dir, &release.version).await;

        Ok(ResolvedBinary {
            path: version_dir.join(&cmd_rel),
            source: BinarySource::Managed,
            version: Some(release.version),
        })
    }
    .await;

    if install_result.is_err() {
        let _ = tokio::fs::remove_file(&archive_part).await;
        let _ = tokio::fs::remove_dir_all(&staging_dir).await;
    }

    install_result
}

async fn download_and_verify(
    release: &RegistryRelease,
    http: &reqwest::Client,
    part_path: &Path,
    progress: Option<&watch::Sender<BinaryState>>,
) -> Result<(), Error> {
    let mut response = http
        .get(&release.archive)
        .send()
        .await?
        .error_for_status()?;
    let total = response.content_length();
    let mut received = 0u64;
    emit(progress, BinaryState::Downloading { received, total });

    let mut file = tokio::fs::File::create(part_path).await?;
    let mut hasher = Sha256::new();

    while let Some(chunk) = response.chunk().await? {
        file.write_all(&chunk).await?;
        hasher.update(&chunk);
        received += chunk.len() as u64;
        emit(progress, BinaryState::Downloading { received, total });
    }

    file.flush().await?;
    file.sync_all().await?;
    drop(file);

    let actual = hex_lower(&hasher.finalize());
    if !actual.eq_ignore_ascii_case(&release.sha256) {
        let _ = tokio::fs::remove_file(part_path).await;
        return Err(Error::ChecksumMismatch {
            path: part_path.to_path_buf(),
            expected: release.sha256.to_ascii_lowercase(),
            actual,
        });
    }

    Ok(())
}

fn extract_tar_gz_safely(archive_path: &Path, staging_dir: &Path) -> std::io::Result<()> {
    let file = std::fs::File::open(archive_path)?;
    let decoder = GzDecoder::new(file);
    let mut archive = Archive::new(decoder);

    for entry in archive.entries()? {
        let mut entry = entry?;
        let entry_type = entry.header().entry_type();
        if matches!(
            entry_type,
            EntryType::XGlobalHeader
                | EntryType::XHeader
                | EntryType::GNULongName
                | EntryType::GNULongLink
        ) {
            continue;
        }

        let raw_path = entry.path()?.into_owned();
        let Some(rel_path) = sanitize_archive_path(&raw_path)? else {
            continue;
        };

        ensure_no_symlink_ancestors(staging_dir, &rel_path)?;
        let dest = staging_dir.join(&rel_path);

        match entry_type {
            EntryType::Directory => extract_directory(&dest, &rel_path)?,
            EntryType::Regular | EntryType::Continuous => {
                extract_regular_file(&mut entry, &dest, &rel_path)?
            }
            EntryType::Symlink => extract_symlink(&entry, &dest, &rel_path)?,
            EntryType::Link => extract_hardlink(&entry, staging_dir, &dest, &rel_path)?,
            other => {
                return Err(invalid_archive_data(format!(
                    "unsupported tar entry type `{other:?}` at `{}`",
                    rel_path.display()
                )));
            }
        }
    }

    Ok(())
}

fn prepare_file_dest(dest: &Path, rel_path: &Path) -> std::io::Result<()> {
    if let Some(parent) = dest.parent() {
        std::fs::create_dir_all(parent)?;
    }
    remove_existing_non_dir(dest, rel_path)
}

fn extract_directory(dest: &Path, rel_path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(dest) {
        Ok(meta) if meta.file_type().is_symlink() => Err(invalid_archive_data(format!(
            "archive directory `{}` collides with symlink",
            rel_path.display()
        ))),
        Ok(meta) if meta.is_dir() => Ok(()),
        Ok(_) => Err(invalid_archive_data(format!(
            "archive directory `{}` collides with file",
            rel_path.display()
        ))),
        Err(err) if err.kind() == ErrorKind::NotFound => std::fs::create_dir_all(dest),
        Err(err) => Err(err),
    }
}

fn extract_regular_file<R: std::io::Read>(
    entry: &mut tar::Entry<'_, R>,
    dest: &Path,
    rel_path: &Path,
) -> std::io::Result<()> {
    prepare_file_dest(dest, rel_path)?;
    let mut out = std::fs::File::create(dest)?;
    std::io::copy(entry, &mut out)?;
    out.flush()?;
    #[cfg(unix)]
    if let Ok(mode) = entry.header().mode() {
        use std::os::unix::fs::PermissionsExt;
        let sanitized = mode & 0o777;
        let final_mode = if sanitized == 0 {
            0o644
        } else {
            sanitized | 0o600
        };
        std::fs::set_permissions(dest, std::fs::Permissions::from_mode(final_mode))?;
    }
    Ok(())
}

fn extract_symlink<R: std::io::Read>(
    entry: &tar::Entry<'_, R>,
    dest: &Path,
    rel_path: &Path,
) -> std::io::Result<()> {
    let target = entry
        .link_name()?
        .ok_or_else(|| {
            invalid_archive_data(format!(
                "symlink `{}` is missing link target",
                rel_path.display()
            ))
        })?
        .into_owned();
    validate_symlink_target(rel_path, &target)?;
    prepare_file_dest(dest, rel_path)?;
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&target, dest)?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        Err(invalid_archive_data(format!(
            "symlink `{}` is unsupported on this platform",
            rel_path.display()
        )))
    }
}

fn extract_hardlink<R: std::io::Read>(
    entry: &tar::Entry<'_, R>,
    staging_dir: &Path,
    dest: &Path,
    rel_path: &Path,
) -> std::io::Result<()> {
    let target = entry
        .link_name()?
        .ok_or_else(|| {
            invalid_archive_data(format!(
                "hardlink `{}` is missing link target",
                rel_path.display()
            ))
        })?
        .into_owned();
    let target_rel = sanitize_archive_path(&target)?.ok_or_else(|| {
        invalid_archive_data(format!(
            "hardlink `{}` has empty target",
            rel_path.display()
        ))
    })?;
    ensure_no_symlink_ancestors(staging_dir, &target_rel)?;
    let target_full = staging_dir.join(&target_rel);
    let target_meta = std::fs::symlink_metadata(&target_full)?;
    if !target_meta.file_type().is_file() {
        return Err(invalid_archive_data(format!(
            "hardlink `{}` target `{}` is not a regular file",
            rel_path.display(),
            target_rel.display()
        )));
    }
    prepare_file_dest(dest, rel_path)?;
    std::fs::hard_link(&target_full, dest)
}

fn sanitize_archive_path(raw: &Path) -> std::io::Result<Option<PathBuf>> {
    if raw.is_absolute() {
        return Err(invalid_archive_data(format!(
            "archive entry has absolute path `{}`",
            raw.display()
        )));
    }

    let mut clean = PathBuf::new();
    for component in raw.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => clean.push(part),
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(invalid_archive_data(format!(
                    "archive entry escapes staging directory: `{}`",
                    raw.display()
                )));
            }
        }
    }

    if clean.as_os_str().is_empty() {
        Ok(None)
    } else {
        Ok(Some(clean))
    }
}

fn validate_symlink_target(link_rel_path: &Path, target: &Path) -> std::io::Result<()> {
    if target.as_os_str().is_empty() {
        return Err(invalid_archive_data(format!(
            "symlink `{}` has empty target",
            link_rel_path.display()
        )));
    }

    let mut depth = link_rel_path
        .parent()
        .map(|parent| parent.components().count())
        .unwrap_or(0);

    for component in target.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(_) => depth += 1,
            Component::ParentDir => {
                if depth == 0 {
                    return Err(invalid_archive_data(format!(
                        "symlink `{}` escapes staging directory via `{}`",
                        link_rel_path.display(),
                        target.display()
                    )));
                }
                depth -= 1;
            }
            Component::RootDir | Component::Prefix(_) => {
                return Err(invalid_archive_data(format!(
                    "symlink `{}` uses absolute target `{}`",
                    link_rel_path.display(),
                    target.display()
                )));
            }
        }
    }

    Ok(())
}

fn ensure_no_symlink_ancestors(root: &Path, rel_path: &Path) -> std::io::Result<()> {
    let mut current = root.to_path_buf();
    if let Some(parent) = rel_path.parent() {
        for component in parent.components() {
            current.push(component);
            match std::fs::symlink_metadata(&current) {
                Ok(meta) if meta.file_type().is_symlink() => {
                    return Err(invalid_archive_data(format!(
                        "archive entry `{}` traverses symlink `{}`",
                        rel_path.display(),
                        current.display()
                    )));
                }
                Ok(meta) if !meta.is_dir() => {
                    return Err(invalid_archive_data(format!(
                        "archive entry `{}` has non-directory ancestor `{}`",
                        rel_path.display(),
                        current.display()
                    )));
                }
                Ok(_) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => break,
                Err(err) => return Err(err),
            }
        }
    }
    Ok(())
}

fn remove_existing_non_dir(dest: &Path, rel_path: &Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(dest) {
        Ok(meta) if meta.is_dir() => Err(invalid_archive_data(format!(
            "archive entry `{}` collides with existing directory",
            rel_path.display()
        ))),
        Ok(_) => std::fs::remove_file(dest),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

async fn write_current_atomic(managed_dir: &Path, current: &ManagedCurrent) -> Result<(), Error> {
    let payload = serde_json::to_vec_pretty(current)?;
    let tmp_path = managed_dir.join(format!(".{CURRENT_MANIFEST_FILE}.{}.tmp", temp_suffix()));
    let final_path = managed_dir.join(CURRENT_MANIFEST_FILE);

    let write_result = async {
        let mut file = tokio::fs::File::create(&tmp_path).await?;
        file.write_all(&payload).await?;
        file.write_all(b"\n").await?;
        file.flush().await?;
        file.sync_all().await?;
        drop(file);
        tokio::fs::rename(&tmp_path, &final_path).await?;
        Ok::<(), Error>(())
    }
    .await;

    if write_result.is_err() {
        let _ = tokio::fs::remove_file(&tmp_path).await;
    }

    write_result
}

async fn remove_old_versions(managed_dir: &Path, keep_version: &str) {
    let Ok(mut entries) = tokio::fs::read_dir(managed_dir).await else {
        return;
    };

    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str == keep_version || name_str.starts_with('.') {
            continue;
        }
        let Ok(file_type) = entry.file_type().await else {
            continue;
        };
        if !file_type.is_dir() {
            continue;
        }
        let path = entry.path();
        if let Err(err) = tokio::fs::remove_dir_all(&path).await {
            tracing::warn!(
                path = %path.display(),
                error = %err,
                "failed to remove superseded managed agy version directory"
            );
        }
    }
}

fn resolve_managed(managed_dir: &Path) -> Option<ResolvedBinary> {
    let manifest_path = managed_dir.join(CURRENT_MANIFEST_FILE);
    let body = std::fs::read_to_string(manifest_path).ok()?;
    let current: ManagedCurrent = serde_json::from_str(&body).ok()?;
    if current.version.trim().is_empty() {
        return None;
    }
    let rel_binary = normalize_relative_path(&current.binary).ok()?;
    let path = managed_dir.join(rel_binary);
    path.is_file().then_some(ResolvedBinary {
        path,
        source: BinarySource::Managed,
        version: Some(current.version),
    })
}

fn probe_path_binary(env: &EnvMap) -> Option<PathBuf> {
    let path_env = env.get(OsStr::new("PATH"))?;
    let dirs: Vec<PathBuf> = std::env::split_paths(&path_env)
        .filter(|dir| !dir.as_os_str().is_empty())
        .collect();

    #[cfg(windows)]
    const CANDIDATES: &[&str] = &["agy.exe", "antigravity.exe"];
    #[cfg(not(windows))]
    const CANDIDATES: &[&str] = &["agy", "antigravity"];

    for name in CANDIDATES {
        for dir in &dirs {
            let candidate = dir.join(name);
            if is_executable_file(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        meta.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn validate_version_segment(version: &str) -> Result<(), Error> {
    if version.is_empty()
        || version == "."
        || version == ".."
        || version.starts_with('.')
        || version.chars().any(|ch| {
            ch == '/' || ch == '\\' || ch == '\0' || ch.is_whitespace() || ch.is_control()
        })
    {
        return Err(Error::InvalidManifest(format!(
            "invalid `version` value `{version}`"
        )));
    }
    Ok(())
}

fn normalize_relative_path(raw: &str) -> Result<PathBuf, &'static str> {
    if raw.is_empty() || raw.contains('\0') {
        return Err("path must not be empty or contain NUL");
    }
    let slash_normalized = raw.replace('\\', "/");
    let path = Path::new(&slash_normalized);
    if path.is_absolute() {
        return Err("path must be relative");
    }

    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::Normal(part) => clean.push(part),
            Component::ParentDir => return Err("path must not contain `..`"),
            Component::RootDir | Component::Prefix(_) => return Err("path must be relative"),
        }
    }

    if clean.as_os_str().is_empty() {
        return Err("path must contain a filename");
    }
    Ok(clean)
}

fn path_to_slash_string(path: &Path) -> String {
    path.components()
        .filter_map(|component| match component {
            Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("/")
}

fn parse_version_parts(raw: &str) -> Option<Vec<u64>> {
    let trimmed = raw.trim();
    let without_v = trimmed
        .strip_prefix('v')
        .or_else(|| trimmed.strip_prefix('V'))
        .unwrap_or(trimmed);
    let core = without_v.split(['-', '+']).next().unwrap_or("").trim();
    if core.is_empty() {
        return None;
    }
    core.split('.')
        .map(|segment| segment.parse::<u64>().ok())
        .collect()
}

fn is_valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn is_tar_gz_url(archive_url: &str) -> bool {
    let path = url::Url::parse(archive_url)
        .ok()
        .map(|parsed| parsed.path().to_ascii_lowercase())
        .unwrap_or_else(|| archive_url.to_ascii_lowercase());
    path.ends_with(".tar.gz") || path.ends_with(".tgz")
}

pub(crate) fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

pub(crate) fn temp_suffix() -> String {
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{}-{seq}", std::process::id())
}

fn emit(progress: Option<&watch::Sender<BinaryState>>, state: BinaryState) {
    if let Some(tx) = progress {
        tx.send_replace(state);
    }
}

fn invalid_archive_data(message: impl Into<String>) -> std::io::Error {
    std::io::Error::new(ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::http::header::CONTENT_TYPE;
    use axum::routing::get;
    use flate2::Compression;
    use flate2::write::GzEncoder;

    use super::*;

    const SAMPLE_LINUX_SHA: &str =
        "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const SAMPLE_WINDOWS_SHA: &str =
        "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210";

    const SAMPLE_REGISTRY_JSON: &str = r#"{
        "version": "1.0.0",
        "agents": [
            {
                "id": "some-other-agent",
                "name": "Other Agent",
                "version": "0.1.0",
                "distribution": {
                    "npx": {
                        "package": "@example/other@0.1.0"
                    }
                }
            },
            {
                "id": "antigravity-acp",
                "name": "Google Antigravity",
                "version": "1.5.32",
                "distribution": {
                    "binary": {
                        "linux-x86_64": {
                            "archive": "https://edgedl.me.gvt1.com/edgedl/release2/j0qc3/antigravity/stable/1.5.32/linux-x64/antigravity.tar.gz",
                            "cmd": "./antigravity",
                            "args": ["acp"],
                            "sha256": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
                        },
                        "windows-x86_64": {
                            "archive": "https://edgedl.me.gvt1.com/edgedl/release2/j0qc3/antigravity/stable/1.5.32/win32-x64/antigravity.exe",
                            "cmd": "./antigravity.exe",
                            "args": ["acp"],
                            "sha256": "fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210"
                        }
                    }
                }
            }
        ]
    }"#;

    fn sha256_hex(bytes: &[u8]) -> String {
        hex_lower(&Sha256::digest(bytes))
    }

    fn build_tar_gz(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(encoder);
        for (name, data) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder.append_data(&mut header, *name, *data).unwrap();
        }
        builder.into_inner().unwrap().finish().unwrap()
    }

    fn build_traversal_tar_gz(raw_path: &str, data: &[u8]) -> Vec<u8> {
        let mut tar_bytes = Vec::new();
        let mut header = tar::Header::new_ustar();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_entry_type(EntryType::Regular);
        let name_bytes = raw_path.as_bytes();
        header.as_mut_bytes()[..name_bytes.len()].copy_from_slice(name_bytes);
        header.as_mut_bytes()[name_bytes.len()] = 0;
        header.set_cksum();
        tar_bytes.extend_from_slice(header.as_bytes());
        tar_bytes.extend_from_slice(data);
        let pad = (512 - (data.len() % 512)) % 512;
        tar_bytes.resize(tar_bytes.len() + pad, 0);
        tar_bytes.resize(tar_bytes.len() + 1024, 0);

        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(&tar_bytes).unwrap();
        encoder.finish().unwrap()
    }

    fn build_symlink_tar_gz(link_path: &str, target: &str) -> Vec<u8> {
        let encoder = GzEncoder::new(Vec::new(), Compression::default());
        let mut builder = tar::Builder::new(encoder);
        let mut header = tar::Header::new_gnu();
        header.set_size(0);
        header.set_mode(0o777);
        header.set_entry_type(EntryType::Symlink);
        header.set_cksum();
        builder.append_link(&mut header, link_path, target).unwrap();
        builder.into_inner().unwrap().finish().unwrap()
    }

    fn test_http_client() -> reqwest::Client {
        reqwest::Client::builder().no_proxy().build().unwrap()
    }

    fn registry_json_for(
        platform: &str,
        version: &str,
        archive_url: &str,
        cmd: &str,
        sha256: &str,
    ) -> String {
        serde_json::json!({
            "agents": [
                {
                    "id": AGY_REGISTRY_AGENT_ID,
                    "version": version,
                    "distribution": {
                        "binary": {
                            platform: {
                                "archive": archive_url,
                                "cmd": cmd,
                                "args": ["acp"],
                                "sha256": sha256,
                            }
                        }
                    }
                }
            ]
        })
        .to_string()
    }

    #[test]
    fn parse_registry_release_handles_linux_and_windows_entries() {
        let linux = parse_registry_release(SAMPLE_REGISTRY_JSON, "linux-x86_64").unwrap();
        assert_eq!(linux.version, "1.5.32");
        assert!(linux.archive.ends_with("/antigravity.tar.gz"));
        assert_eq!(linux.cmd, "./antigravity");
        assert_eq!(linux.sha256, SAMPLE_LINUX_SHA);
        assert_eq!(linux.args, vec!["acp"]);

        let windows = parse_registry_release(SAMPLE_REGISTRY_JSON, "windows-x86_64").unwrap();
        assert_eq!(windows.version, "1.5.32");
        assert!(windows.archive.ends_with("/antigravity.exe"));
        assert_eq!(windows.cmd, "./antigravity.exe");
        assert_eq!(windows.sha256, SAMPLE_WINDOWS_SHA);
        assert_eq!(windows.args, vec!["acp"]);
    }

    #[test]
    fn parse_registry_release_rejects_missing_platform_and_bad_sha256() {
        let missing_platform = parse_registry_release(SAMPLE_REGISTRY_JSON, "freebsd-x86_64");
        assert!(matches!(
            missing_platform,
            Err(Error::PlatformUnsupported(_))
        ));

        let bad_sha = SAMPLE_REGISTRY_JSON.replace(SAMPLE_LINUX_SHA, "not-a-valid-sha256");
        assert!(matches!(
            parse_registry_release(&bad_sha, "linux-x86_64"),
            Err(Error::InvalidManifest(_))
        ));

        let short_sha = SAMPLE_REGISTRY_JSON.replace(SAMPLE_LINUX_SHA, "abcd");
        assert!(matches!(
            parse_registry_release(&short_sha, "linux-x86_64"),
            Err(Error::InvalidManifest(_))
        ));

        let traversal_cmd = SAMPLE_REGISTRY_JSON.replace("./antigravity\"", "../escape\"");
        assert!(matches!(
            parse_registry_release(&traversal_cmd, "linux-x86_64"),
            Err(Error::InvalidManifest(_))
        ));

        let missing_agent = r#"{ "agents": [] }"#;
        assert!(matches!(
            parse_registry_release(missing_agent, "linux-x86_64"),
            Err(Error::InvalidManifest(_))
        ));
    }

    #[test]
    fn version_meets_minimum_handles_semver_edge_cases() {
        assert!(version_meets_minimum("1.6.1", MIN_AGY_VERSION));
        assert!(version_meets_minimum("1.5.32", MIN_AGY_VERSION));
        assert!(version_meets_minimum("1.5.29", MIN_AGY_VERSION));
        assert!(!version_meets_minimum("1.5.28", MIN_AGY_VERSION));
        assert!(version_meets_minimum("v1.6.0-rc1", MIN_AGY_VERSION));
        assert!(version_meets_minimum("v1.5.29-rc1", MIN_AGY_VERSION));
        assert!(version_meets_minimum("1.10.0", MIN_AGY_VERSION));
        assert!(version_meets_minimum("2.0", MIN_AGY_VERSION));
        assert!(!version_meets_minimum("1.5", MIN_AGY_VERSION));
        assert!(!version_meets_minimum("", MIN_AGY_VERSION));
        assert!(!version_meets_minimum("unknown", MIN_AGY_VERSION));
    }

    #[test]
    fn platform_key_maps_known_targets() {
        assert_eq!(platform_key("macos", "aarch64"), Some("darwin-aarch64"));
        assert_eq!(platform_key("macos", "x86_64"), Some("darwin-x86_64"));
        assert_eq!(platform_key("linux", "x86_64"), Some("linux-x86_64"));
        assert_eq!(platform_key("linux", "aarch64"), Some("linux-aarch64"));
        assert_eq!(platform_key("windows", "x86_64"), Some("windows-x86_64"));
        assert_eq!(platform_key("windows", "aarch64"), Some("windows-aarch64"));
        assert_eq!(platform_key("freebsd", "x86_64"), None);
    }

    async fn spawn_registry_server(
        platform: &str,
        version: &str,
        archive_route: &str,
        cmd: &str,
        sha256: &str,
        archive_bytes: Vec<u8>,
    ) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let archive_url = format!("http://{addr}{archive_route}");
        let registry_body = Arc::new(registry_json_for(
            platform,
            version,
            &archive_url,
            cmd,
            sha256,
        ));
        let archive_bytes = Arc::new(archive_bytes);
        let archive_hits = Arc::new(AtomicUsize::new(0));

        let app = Router::new()
            .route(
                "/registry.json",
                get({
                    let body = Arc::clone(&registry_body);
                    move || {
                        let body = Arc::clone(&body);
                        async move { ([(CONTENT_TYPE, "application/json")], (*body).clone()) }
                    }
                }),
            )
            .route(
                archive_route,
                get({
                    let bytes = Arc::clone(&archive_bytes);
                    let hits = Arc::clone(&archive_hits);
                    move || {
                        let bytes = Arc::clone(&bytes);
                        let hits = Arc::clone(&hits);
                        async move {
                            hits.fetch_add(1, Ordering::SeqCst);
                            (*bytes).clone()
                        }
                    }
                }),
            );

        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        (format!("http://{addr}/registry.json"), archive_hits, server)
    }

    #[tokio::test]
    async fn update_managed_downloads_verifies_updates_current_and_cleans_old_version() {
        let platform = current_platform().expect("test platform must be supported");
        let temp = tempfile::tempdir().unwrap();
        let managed_dir = temp.path().join("managed");

        // Seed an older managed version to verify cleanup after atomic switchover.
        let old_dir = managed_dir.join("1.5.29");
        std::fs::create_dir_all(&old_dir).unwrap();
        std::fs::write(old_dir.join("antigravity"), b"old-binary").unwrap();
        std::fs::write(
            managed_dir.join(CURRENT_MANIFEST_FILE),
            serde_json::to_vec(&ManagedCurrent {
                version: "1.5.29".into(),
                binary: "1.5.29/antigravity".into(),
            })
            .unwrap(),
        )
        .unwrap();

        let binary_payload = b"#!/bin/sh\necho agy-1.5.32\n";
        let archive_bytes = build_tar_gz(&[
            ("./antigravity", binary_payload),
            ("./lib/helper.txt", b"helper"),
        ]);
        let archive_sha_upper = sha256_hex(&archive_bytes).to_ascii_uppercase();

        let (registry_url, archive_hits, server) = spawn_registry_server(
            platform,
            "1.5.32",
            "/antigravity-1.5.32.tar.gz",
            "./antigravity",
            &archive_sha_upper,
            archive_bytes,
        )
        .await;

        let client = test_http_client();
        let (tx, rx) = watch::channel(BinaryState::Missing);

        let resolved = update_managed_inner(&managed_dir, &client, &registry_url, Some(&tx), true)
            .await
            .unwrap();

        assert_eq!(resolved.source, BinarySource::Managed);
        assert_eq!(resolved.version.as_deref(), Some("1.5.32"));
        assert_eq!(resolved.path, managed_dir.join("1.5.32/antigravity"));
        assert_eq!(std::fs::read(&resolved.path).unwrap(), binary_payload);
        assert_eq!(*rx.borrow(), BinaryState::Ready(resolved.clone()));
        assert_eq!(archive_hits.load(Ordering::SeqCst), 1);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&resolved.path)
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(mode, 0o755);
        }

        // `current.json` points to the new release and `resolve_managed` agrees.
        let current: ManagedCurrent = serde_json::from_str(
            &std::fs::read_to_string(managed_dir.join(CURRENT_MANIFEST_FILE)).unwrap(),
        )
        .unwrap();
        assert_eq!(current.version, "1.5.32");
        assert_eq!(current.binary, "1.5.32/antigravity");
        assert_eq!(resolve_managed(&managed_dir), Some(resolved.clone()));

        // Old version directory was cleaned up and no staging/download remnants remain.
        assert!(!old_dir.exists());
        let leftover: Vec<String> = std::fs::read_dir(&managed_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(leftover.len(), 2); // `1.5.32` and `current.json`

        // Second call sees the installed version matches and skips downloading.
        let again = update_managed_inner(&managed_dir, &client, &registry_url, Some(&tx), true)
            .await
            .unwrap();
        assert_eq!(again, resolved);
        assert_eq!(archive_hits.load(Ordering::SeqCst), 1);

        server.abort();
    }

    #[tokio::test]
    async fn update_managed_rejects_sha256_mismatch_and_preserves_existing_install() {
        let platform = current_platform().expect("test platform must be supported");
        let temp = tempfile::tempdir().unwrap();
        let managed_dir = temp.path().join("managed");

        let old_dir = managed_dir.join("1.5.29");
        std::fs::create_dir_all(&old_dir).unwrap();
        std::fs::write(old_dir.join("antigravity"), b"existing-good").unwrap();
        std::fs::write(
            managed_dir.join(CURRENT_MANIFEST_FILE),
            serde_json::to_vec(&ManagedCurrent {
                version: "1.5.29".into(),
                binary: "1.5.29/antigravity".into(),
            })
            .unwrap(),
        )
        .unwrap();

        let archive_bytes = build_tar_gz(&[("./antigravity", b"tampered-binary")]);
        let wrong_sha = "0".repeat(64);

        let (registry_url, _hits, server) = spawn_registry_server(
            platform,
            "1.5.32",
            "/antigravity-1.5.32.tar.gz",
            "./antigravity",
            &wrong_sha,
            archive_bytes,
        )
        .await;

        let client = test_http_client();
        let (tx, rx) = watch::channel(BinaryState::Missing);

        let err = update_managed_inner(&managed_dir, &client, &registry_url, Some(&tx), true)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::ChecksumMismatch { .. }));
        assert!(matches!(*rx.borrow(), BinaryState::Failed(_)));

        // Previous installation stays intact and temp files are removed.
        let existing = resolve_managed(&managed_dir).unwrap();
        assert_eq!(existing.version.as_deref(), Some("1.5.29"));
        assert!(!managed_dir.join("1.5.32").exists());
        let has_temp = std::fs::read_dir(&managed_dir)
            .unwrap()
            .any(|e| e.unwrap().file_name().to_string_lossy().starts_with('.'));
        assert!(
            !has_temp,
            "temp files should be deleted on checksum mismatch"
        );

        server.abort();
    }

    #[tokio::test]
    async fn update_managed_stages_raw_binary_and_rejects_tar_traversal() {
        let platform = current_platform().expect("test platform must be supported");
        let temp = tempfile::tempdir().unwrap();
        let client = test_http_client();

        let raw_payload = b"MZ-fake-windows-binary".to_vec();
        let raw_sha = sha256_hex(&raw_payload);
        let (raw_url, _hits, raw_server) = spawn_registry_server(
            platform,
            "1.5.32",
            "/antigravity.exe",
            "./antigravity.exe",
            &raw_sha,
            raw_payload.clone(),
        )
        .await;

        let raw_managed_dir = temp.path().join("raw-managed");
        let resolved = update_managed_inner(&raw_managed_dir, &client, &raw_url, None, true)
            .await
            .unwrap();
        assert_eq!(
            resolved.path,
            raw_managed_dir.join("1.5.32/antigravity.exe")
        );
        assert_eq!(std::fs::read(&resolved.path).unwrap(), raw_payload);
        raw_server.abort();

        let traversal_tar = build_traversal_tar_gz("../escape.txt", b"boom");
        let traversal_sha = sha256_hex(&traversal_tar);
        let (evil_url, _hits, evil_server) = spawn_registry_server(
            platform,
            "1.5.33",
            "/evil.tar.gz",
            "./antigravity",
            &traversal_sha,
            traversal_tar,
        )
        .await;

        let traversal_dir = temp.path().join("traversal-managed");
        let err = update_managed_inner(&traversal_dir, &client, &evil_url, None, true)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Io(_)));
        assert!(!temp.path().join("escape.txt").exists());
        assert!(!traversal_dir.join("1.5.33").exists());
        evil_server.abort();
    }

    #[test]
    fn extract_tar_gz_rejects_escaping_symlink() {
        let temp = tempfile::tempdir().unwrap();
        let archive_path = temp.path().join("symlink.tar.gz");
        let staging_dir = temp.path().join("staging");
        std::fs::create_dir_all(&staging_dir).unwrap();
        std::fs::write(
            &archive_path,
            build_symlink_tar_gz("bin/escape", "../../etc/passwd"),
        )
        .unwrap();

        let err = extract_tar_gz_safely(&archive_path, &staging_dir).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidData);
    }
}
