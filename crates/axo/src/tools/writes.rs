//! Write scope: where `write`, `edit` and host file-mutating tools may write.

use std::fmt::{self, Write as _};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::PoisonError;

use axo_agent::ToolError;
use axo_macros::expose;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::sync::CancellationToken;

use super::files::{error_code, fs_error, open_regular, read_limited};
use super::truncate;
use super::{
    FileAccess, FileLedger, FileRecord, FileStat, Located, MAX_SNAPSHOT_BYTES, SessionTools,
    changes, file_key, lock_file,
};
use crate::schemes::SchemeUrl;

type EditFile<'a> = dyn FnOnce(&[u8], &str) -> Result<Vec<u8>, ToolError> + Send + 'a;

type FileConverter<T> = fn(Vec<u8>, &str) -> Result<T, ToolError>;

pub enum FileWrite<'a> {
    /// Create or replace a file with these bytes.
    Replace(Vec<u8>),
    /// Rewrite the current bytes of an existing file, given its shown path.
    Edit(Box<EditFile<'a>>),
}

#[allow(clippy::large_enum_variant)] // One owned result per write; boxing would add an allocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, specta::Type)]
#[serde(tag = "type", content = "value", rename_all = "camelCase")]
pub enum Written {
    File(FileRecord),
    Virtual(String),
}

pub(super) enum Before {
    Created,
    Identical(String),
    Changed { bytes: Vec<u8>, sha256: String },
}

pub(super) struct PreparedFile {
    absolute: PathBuf,
    label: Option<String>,
    before: Before,
    after: Vec<u8>,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

pub(super) enum Prepared {
    File(PreparedFile),
    Virtual { url: SchemeUrl, text: String },
}

#[allow(clippy::large_enum_variant)] // One owned result per read; boxing would add an allocation.
pub enum FileRead<T = Vec<u8>> {
    File {
        path: PathBuf,
        label: Option<String>,
        bytes: T,
        record: FileRecord,
    },
    Virtual {
        url: SchemeUrl,
        content: crate::schemes::SchemeRead,
    },
}

pub(super) fn check_cancel(cancel: &CancellationToken) -> Result<(), ToolError> {
    if cancel.is_cancelled() {
        Err(ToolError("Operation aborted".into()))
    } else {
        Ok(())
    }
}

/// One place a scope layer permits writes under.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(tag = "type", content = "value", rename_all = "camelCase")]
pub enum WriteRoot {
    /// An absolute directory.
    Path(PathBuf),
    /// A registered scheme URL prefix `scheme://path` without a trailing `/`.
    /// `local://` stays symbolic: it resolves to the session tree's shared local dir (isolated on fork).
    Url(String),
}

impl fmt::Display for WriteRoot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Path(path) => fmt::Display::fmt(&path.display(), f),
            Self::Url(url) => f.write_str(url),
        }
    }
}

/// A write scope: a target must be permitted by every layer (persona or child spec,
/// mode, and each inherited ceiling layer). An empty layer permits nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(transparent)]
pub struct WriteScope {
    pub layers: Vec<Vec<WriteRoot>>,
}

/// `raw` entries as absolute paths (relative ones against the cwd) or URL prefixes. An
/// unknown scheme or an empty entry is dropped, so it permits nothing.
pub(crate) fn normalize(tools: &SessionTools, raw: &[String]) -> Vec<WriteRoot> {
    raw.iter()
        .map(|entry| entry.trim())
        .filter(|entry| !entry.is_empty())
        .filter_map(|entry| match tools.parse_url(entry) {
            Ok(Some(url)) => Some(WriteRoot::Url(format!(
                "{}://{}",
                url.scheme,
                url.path.trim_end_matches('/')
            ))),
            Ok(None) => Some(WriteRoot::Path(tools.resolve_path(entry))),
            Err(_) => None,
        })
        .collect()
}

/// Whether `inner` lies at or under the same scheme's `outer` URL prefix.
fn url_within(inner: &str, outer: &str) -> bool {
    let (Some((inner_scheme, inner_path)), Some((outer_scheme, outer_path))) =
        (inner.split_once("://"), outer.split_once("://"))
    else {
        return false;
    };
    inner_scheme == outer_scheme
        && (outer_path.is_empty()
            || inner_path == outer_path
            || inner_path
                .strip_prefix(outer_path)
                .is_some_and(|suffix| suffix.starts_with('/')))
}

fn outside_scope(shown: impl fmt::Display, roots: &[WriteRoot]) -> ToolError {
    let [first, rest @ ..] = roots else {
        return ToolError(format!(
            "{shown} is outside the write scope (no writes allowed)"
        ));
    };
    let mut message = format!("{shown} is outside the write scope ({first}");
    for root in rest {
        write!(message, ", {root}").expect("writing to a String cannot fail");
    }
    message.push(')');
    ToolError(message)
}

#[expose(block = SESSION_TOOLS_WRITES, object = "tools")]
impl SessionTools {
    /// The session's current effective write scope (agent, mode and child ceiling);
    /// `None`: unrestricted.
    #[ext]
    pub fn write_scope(&self) -> Option<WriteScope> {
        self.writes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Refuses a target outside any layer of the write scope. `write` and `edit` call
    /// it; host tools that mutate files must too. File-backed targets compare by real
    /// path (`file_key`), so a symlink inside an allowed directory, dangling or not,
    /// cannot escape it. The check is point-in-time, not containment against a
    /// concurrent process swapping symlinks. Virtual targets match only URL entries.
    #[ext]
    pub async fn check_write(&self, target: &Located) -> Result<(), ToolError> {
        let Some(scope) = self.write_scope().filter(|scope| !scope.layers.is_empty()) else {
            return Ok(());
        };
        match target {
            Located::Virtual { url } => {
                let key = format!("{}://{}", url.scheme, url.path.trim_end_matches('/'));
                let has_parent = url.path.split('/').any(|segment| segment == "..");
                for layer in &scope.layers {
                    if has_parent
                        || !layer.iter().any(
                            |root| matches!(root, WriteRoot::Url(entry) if url_within(&key, entry)),
                        )
                    {
                        return Err(outside_scope(url, layer));
                    }
                }
            }
            Located::File { url, path, .. } => {
                let real = file_key(path);
                'layers: for layer in &scope.layers {
                    for root in layer {
                        let root = match root {
                            WriteRoot::Path(path) => file_key(path),
                            WriteRoot::Url(url) => match self.locate(url).await {
                                Ok(Located::File { path, .. }) => file_key(&path),
                                _ => continue,
                            },
                        };
                        if real.starts_with(root) {
                            continue 'layers;
                        }
                    }
                    return Err(match url {
                        Some(url) => outside_scope(url, layer),
                        None => outside_scope(path.display(), layer),
                    });
                }
            }
        }
        Ok(())
    }

    /// Reads a file or virtual resource, recording file reads in the session ledger.
    #[ext(skip = "needs the call's cancellation; see the wire method")]
    pub async fn read_file(
        &self,
        cancel: &CancellationToken,
        path: &str,
        limit: Option<u64>,
    ) -> Result<FileRead, ToolError> {
        self.read_file_as(cancel, path, limit, |bytes, _| Ok(bytes), true)
            .await
    }

    /// Reads a file or virtual target, optionally recording disk reads in `FileLedger`.
    pub(super) async fn read_file_as<T: AsRef<[u8]>>(
        &self,
        cancel: &CancellationToken,
        request: &str,
        limit: Option<u64>,
        convert: FileConverter<T>,
        record_ledger: bool,
    ) -> Result<FileRead<T>, ToolError> {
        let read = async {
            let (located, handler) = self.locate_handler(request).await?;
            let target = located.existing();
            match (target, handler) {
                (Located::Virtual { url }, Some(handler)) => {
                    let content = handler.read(&url, self.schemes.context()).await?;
                    if let Some(limit) = limit
                        && content.byte_len() as u64 > limit
                    {
                        return Err(ToolError(format!(
                            "{url} is {} bytes; this read is limited to {limit} bytes",
                            content.byte_len()
                        )));
                    }
                    Ok(FileRead::Virtual { url, content })
                }
                (Located::File { url, path, .. }, None) => {
                    let label = url.map(|url| url.to_string());
                    let _guard = lock_file(&path).await;
                    let shown = super::shown(&path, label.as_deref());
                    let io_error = |error: std::io::Error| {
                        let syscall = if error.kind() == ErrorKind::IsADirectory {
                            "read"
                        } else {
                            "access"
                        };
                        ToolError(fs_error(&error, syscall, shown))
                    };
                    let mut file = open_regular(&path).await.map_err(|error| {
                        if error.kind() == ErrorKind::InvalidInput && error.raw_os_error().is_none()
                        {
                            ToolError(format!("{} is not a regular file", shown.display()))
                        } else {
                            io_error(error)
                        }
                    })?;
                    let stat = file
                        .metadata()
                        .await
                        .ok()
                        .map(|meta| FileStat::from_metadata(&meta));
                    let bytes = if let Some(limit) = limit {
                        read_limited(file, limit)
                            .await
                            .map_err(io_error)?
                            .ok_or_else(|| {
                                ToolError(format!(
                                    "{} exceeds the read limit of {limit} bytes",
                                    shown.display()
                                ))
                            })?
                    } else {
                        let mut bytes = Vec::new();
                        file.read_to_end(&mut bytes).await.map_err(io_error)?;
                        bytes
                    };
                    let bytes = convert(bytes, request)?;
                    check_cancel(cancel)?;
                    let record = if record_ledger {
                        self.record_read_bytes(&path, bytes.as_ref(), stat).await
                    } else {
                        FileRecord {
                            ledger: None,
                            change: None,
                        }
                    };
                    Ok(FileRead::File {
                        path,
                        label,
                        bytes,
                        record,
                    })
                }
                _ => unreachable!("only virtual targets retain their resolving handler"),
            }
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(ToolError("Operation aborted".into())),
            result = read => result,
        }
    }

    /// Records bytes read under `lock_file` into `FileLedger` and snapshots small text files.
    pub(super) async fn record_read_bytes(
        &self,
        path: &Path,
        bytes: &[u8],
        stat: Option<FileStat>,
    ) -> FileRecord {
        let ledger = self
            .ledger
            .record_with_stat(path, bytes, FileAccess::Read, stat);
        if bytes.len() as u64 <= MAX_SNAPSHOT_BYTES && !changes::is_binary(bytes) {
            let _ = self.snapshots.put(&ledger.sha256, bytes).await;
        }
        FileRecord {
            ledger: Some(ledger),
            change: None,
        }
    }

    /// Writes under the session's scope and freshness guards, returning the result and shown path.
    #[ext(skip = "needs the call's cancellation; see the wire method")]
    pub async fn write_file(
        &self,
        cancel: &CancellationToken,
        path: &str,
        write: FileWrite<'_>,
    ) -> Result<(Written, String), ToolError> {
        match self.prepare_file(cancel, path, write).await? {
            Prepared::Virtual { url, text } => Ok((Written::Virtual(text), url.to_string())),
            Prepared::File(file) => {
                let (record, _, label) = self.commit_file(cancel, file).await?;
                Ok((
                    Written::File(record),
                    label.unwrap_or_else(|| path.to_owned()),
                ))
            }
        }
    }

    pub(super) async fn prepare_file(
        &self,
        cancel: &CancellationToken,
        path: &str,
        write: FileWrite<'_>,
    ) -> Result<Prepared, ToolError> {
        let located = self.locate(path).await?;
        self.check_write(&located).await?;
        let (absolute, label) = match located {
            Located::File {
                url,
                path,
                writable: false,
                ..
            } => {
                return Err(ToolError(format!(
                    "{} is read-only",
                    super::shown(&path, url.as_ref().map(|url| url.to_string()).as_deref())
                        .display()
                )));
            }
            Located::File { url, path, .. } => (path, url.map(|url| url.to_string())),
            Located::Virtual { url } => {
                let FileWrite::Replace(content) = write else {
                    return Err(ToolError(format!("{url} is not a file; use read or write")));
                };
                check_cancel(cancel)?;
                let content = std::str::from_utf8(&content)
                    .map_err(|_| ToolError(format!("{url} takes text")))?;
                let text = self.schemes.write(&url, content).await?;
                return Ok(Prepared::Virtual { url, text });
            }
        };
        let shown = super::shown(&absolute, label.as_deref());
        let shown_path = label.as_deref().unwrap_or(path);
        let _guard = lock_file(&absolute).await;
        check_cancel(cancel)?;
        let (before, after) = match write {
            FileWrite::Replace(content) => {
                let before = match tokio::fs::read(&absolute).await {
                    Ok(current) if current == content => {
                        Before::Identical(FileLedger::hash(&content))
                    }
                    Ok(bytes) => Before::Changed {
                        sha256: self.ledger.check_fresh(&absolute, shown_path, &bytes)?,
                        bytes,
                    },
                    Err(error) if error.kind() == ErrorKind::NotFound => Before::Created,
                    Err(error) => return Err(ToolError(fs_error(&error, "open", shown))),
                };
                if let Some(dir) = absolute.parent() {
                    tokio::fs::create_dir_all(dir).await.map_err(|error| {
                        ToolError(fs_error(
                            &error,
                            "mkdir",
                            label.as_deref().map(Path::new).unwrap_or(dir),
                        ))
                    })?;
                }
                (before, content)
            }
            FileWrite::Edit(edit) => {
                // pi's `access(R_OK | W_OK)`.
                if let Err(error) = tokio::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&absolute)
                    .await
                {
                    check_cancel(cancel)?;
                    let detail = match error_code(&error) {
                        Some((code, _)) => format!("Error code: {code}"),
                        None => error.to_string(),
                    };
                    return Err(ToolError(format!(
                        "Could not edit file: {shown_path}. {detail}."
                    )));
                }
                let bytes = tokio::fs::read(&absolute)
                    .await
                    .map_err(|error| ToolError(fs_error(&error, "read", shown)))?;
                check_cancel(cancel)?;
                // The edit closure proves freshness: every oldText must match these bytes.
                let sha256 = FileLedger::hash(&bytes);
                let after = edit(&bytes, shown_path)?;
                let before = if after == bytes {
                    Before::Identical(sha256)
                } else {
                    Before::Changed { bytes, sha256 }
                };
                (before, after)
            }
        };
        Ok(Prepared::File(PreparedFile {
            absolute,
            label,
            before,
            after,
            _guard,
        }))
    }

    pub(super) async fn commit_file(
        &self,
        cancel: &CancellationToken,
        file: PreparedFile,
    ) -> Result<(FileRecord, PathBuf, Option<String>), ToolError> {
        let PreparedFile {
            absolute,
            label,
            before,
            after,
            _guard,
        } = file;
        let shown = super::shown(&absolute, label.as_deref());
        check_cancel(cancel)?;
        tokio::fs::write(&absolute, &after)
            .await
            .map_err(|error| ToolError(fs_error(&error, "open", shown)))?;
        let stat = tokio::fs::metadata(&absolute)
            .await
            .ok()
            .map(|meta| FileStat::from_metadata(&meta));
        let record = self
            .record_change(&absolute, label.as_deref(), before, after, stat)
            .await;
        Ok((record, absolute, label))
    }

    /// Spills oversized text output to `out://` using the default head+tail budget,
    /// returning `text` unchanged when it fits.
    #[ext(skip = "host tool helper for spilling oversized text output to out://")]
    pub async fn spill_output(&self, text: String, tail: &str) -> String {
        let Some(cut) = truncate::truncate_head_tail(&text, truncate::Limits::default()) else {
            return text;
        };
        let saved_url = match self.schemes.outputs().create(tail).await {
            Ok((id, _path, mut live)) => {
                let mut file = live.take_file();
                let written = async {
                    file.write_all(text.as_bytes()).await?;
                    file.flush().await
                }
                .await;
                drop(file);
                drop(live);
                match written {
                    Ok(()) => Some(format!("out://{id}")),
                    Err(error) => {
                        tracing::warn!(%error, tail, "failed to write spilled output");
                        None
                    }
                }
            }
            Err(error) => {
                tracing::warn!(%error, tail, "failed to create spilled output");
                None
            }
        };
        let omitted = if cut.omitted_lines > 0 {
            format!("{} lines omitted", cut.omitted_lines)
        } else {
            format!("{} omitted", truncate::format_size(cut.omitted_bytes))
        };
        let footer = match saved_url {
            Some(url) => format!(
                "[Truncated: {omitted} ({} / {} lines total). Full output: {url}]",
                truncate::format_size(cut.total_bytes),
                cut.total_lines
            ),
            None => format!(
                "[Truncated: {omitted} ({} / {} lines total); full output could not be saved]",
                truncate::format_size(cut.total_bytes),
                cut.total_lines
            ),
        };
        if cut.tail.is_empty() {
            format!("{}\n\n{footer}", cut.head)
        } else if cut.head.is_empty() {
            format!("{}\n\n{footer}", cut.tail)
        } else {
            format!("{}\n[… {omitted} …]\n{}\n\n{footer}", cut.head, cut.tail)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::url_within;

    #[test]
    fn url_prefix_respects_segment_boundaries() {
        for (inner, outer, expected) in [
            ("local://notes", "local://", true),
            ("local://notes/a", "local://notes", true),
            ("local://notes", "local://no", false),
            ("local://x", "out://", false),
        ] {
            assert_eq!(url_within(inner, outer), expected, "{inner} under {outer}");
        }
    }
}
