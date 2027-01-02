//! Per-session URL schemes for files and host-provided virtual resources.

pub(crate) mod agent;
pub(crate) mod board;
pub(crate) mod dir;
pub mod out;
pub(crate) mod proc;
pub(crate) mod skill;
pub(crate) mod tool;

use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use async_trait::async_trait;
use axo_agent::{Replay, ToolError};
use axo_macros::expose;
use regex::Regex;
use serde::{Deserialize, Serialize};

static URL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?s)^([A-Za-z][A-Za-z0-9+.-]*)://(.*)$").expect("valid regex"));
static SINGLE_SLASH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?s)^([A-Za-z][A-Za-z0-9+.-]+):/([^/].*)?$").expect("valid regex")
});
static EMBEDDED: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[/\\]([A-Za-z][A-Za-z0-9+.-]+)://").expect("valid regex"));
static HOST_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9+.-]+$").expect("valid regex"));

pub(crate) fn check_harness_name(name: &str) -> Result<(), crate::Error> {
    if !HOST_NAME.is_match(name) {
        return Err(crate::Error::Scheme(format!(
            "Invalid harness name: {name}"
        )));
    }
    if matches!(
        name,
        "out" | "file" | "skill" | "local" | "proc" | "agent" | "tool" | "board"
    ) {
        return Err(crate::Error::Scheme(format!(
            "Harness name {name} is reserved"
        )));
    }
    Ok(())
}

/// Split an explicit `scheme://rest` URL anchored at the start: the lowercase scheme and the verbatim rest.
pub(crate) fn split(text: &str) -> Option<(String, &str)> {
    let captures = URL.captures(text)?;
    Some((captures[1].to_ascii_lowercase(), captures.get(2)?.as_str()))
}

/// A recognized URL: `scheme` is lowercase and `path` is everything after `://`,
/// verbatim, without decoding or splitting query strings and fragments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SchemeUrl {
    pub scheme: String,
    pub path: String,
}

impl fmt::Display for SchemeUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}://{}", self.scheme, self.path)
    }
}

/// Per-session facts every scheme call receives, so one handler can serve many sessions.
#[derive(Debug, Clone, Serialize, Deserialize, specta::Type)]
#[serde(rename_all = "camelCase")]
pub struct SchemeContext {
    pub session_id: String,
    /// The root session owning this session (equals `session_id` for root sessions and forks).
    pub root_session_id: String,
    pub session_dir: PathBuf,
    pub cwd: PathBuf,
}

/// The resource behind a scheme URL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, specta::Type)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Target {
    /// The normal file pipeline runs on `path`; `edit` and `write` refuse when not writable.
    File { path: PathBuf, writable: bool },
    /// The scheme renders reads and handles writes itself.
    Virtual,
}

/// The result of reading a virtual [`Scheme`] resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemeRead {
    /// UTF-8 text content.
    Text(String),
    /// Raw binary bytes (e.g. an image or blob from an MCP resource).
    Binary {
        bytes: Vec<u8>,
        mime_type: Option<String>,
    },
}

impl SchemeRead {
    pub(crate) fn byte_len(&self) -> usize {
        match self {
            Self::Text(text) => text.len(),
            Self::Binary { bytes, .. } => bytes.len(),
        }
    }

    pub(crate) fn into_bytes(self) -> Vec<u8> {
        match self {
            Self::Text(text) => text.into_bytes(),
            Self::Binary { bytes, .. } => bytes,
        }
    }
}

/// A named resource namespace resolved against the calling session's context.
#[async_trait]
pub trait Scheme: Send + Sync {
    fn name(&self) -> &str;

    /// One line for the `schemes` prompt section; empty omits the scheme from it.
    fn prompt_doc(&self) -> &str {
        ""
    }

    async fn resolve(&self, url: &SchemeUrl, cx: &SchemeContext) -> Result<Target, ToolError>;

    /// Called only for [`Target::Virtual`].
    async fn read(&self, url: &SchemeUrl, _cx: &SchemeContext) -> Result<SchemeRead, ToolError> {
        Err(ToolError(format!("{url} cannot be read")))
    }

    /// Called only for [`Target::Virtual`]. Stores `content` at `url` so a later
    /// read returns it; actions are tools, not writes. Returns the tool result text.
    async fn write(
        &self,
        url: &SchemeUrl,
        _content: &str,
        _cx: &SchemeContext,
    ) -> Result<String, ToolError> {
        Err(ToolError(format!("{url} is read-only")))
    }

    /// May a `write` through this scheme run again after a crash left its outcome unknown?
    /// Defaults to `Never`; override with `Safe` when repeating a write is idempotent (such as `local://`).
    fn write_replay(&self) -> Replay {
        Replay::Never
    }
}

/// Whether a host may register a scheme under `name`: lowercase, at least two characters
/// of `a-z0-9+.-` starting with a letter, and not the reserved `out`, `file` or `tool`.
pub fn valid_scheme_name(name: &str) -> bool {
    HOST_NAME.is_match(name) && !matches!(name, "out" | "file" | "tool")
}

/// An immutable, ordered scheme list, swapped whole when host schemes change.
type SchemeList = Arc<[Arc<dyn Scheme>]>;

/// Host schemes applied in order over `base`, replacing matching built-ins in place.
fn layered(base: &[Arc<dyn Scheme>], host: &[Arc<dyn Scheme>]) -> Result<SchemeList, crate::Error> {
    let mut entries = base.to_vec();
    for scheme in host {
        let name = scheme.name();
        if !valid_scheme_name(name) {
            return Err(crate::Error::Scheme(if HOST_NAME.is_match(name) {
                format!("Scheme {name}:// is reserved")
            } else {
                format!("Invalid scheme name: {name}")
            }));
        }
        crate::tools::replace_or_push(&mut entries, scheme.clone(), |scheme| scheme.name());
    }
    Ok(entries.into())
}

/// An ordered, per-session registry of built-in and host-provided schemes. Clones share
/// the live host set that `Session::set_schemes` replaces.
#[derive(Clone)]
pub struct Schemes {
    context: SchemeContext,
    outputs: Arc<out::Outputs>,
    /// `out://` first, then the built-ins.
    base: SchemeList,
    entries: Arc<Mutex<SchemeList>>,
}

#[expose]
impl Schemes {
    /// Applies host handlers in order, replacing matching built-ins in place.
    /// `out://` is always registered first and backed by `outputs`;
    /// `out`, `file` and `tool` are reserved and cannot be supplied by a host.
    #[ext(skip = "construction or internal state rebuilding with no meaning across the wire")]
    pub fn new(
        context: SchemeContext,
        outputs: Arc<out::Outputs>,
        builtins: Vec<Arc<dyn Scheme>>,
        host: &[Arc<dyn Scheme>],
    ) -> Result<Self, crate::Error> {
        let mut base: Vec<Arc<dyn Scheme>> = vec![outputs.clone()];
        base.extend(builtins);
        let entries = layered(&base, host)?;
        Ok(Self {
            context,
            outputs,
            base: base.into(),
            entries: Arc::new(Mutex::new(entries)),
        })
    }

    /// Replaces the host schemes over the built-ins; on `Err` nothing changes.
    pub(crate) fn set_host(&self, host: &[Arc<dyn Scheme>]) -> Result<(), crate::Error> {
        let entries = layered(&self.base, host)?;
        *self.entries.lock().unwrap_or_else(PoisonError::into_inner) = entries;
        Ok(())
    }

    fn snapshot(&self) -> SchemeList {
        self.entries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The session facts passed to every handler call.
    #[ext(skip = "served by tools.schemeContext")]
    pub fn context(&self) -> &SchemeContext {
        &self.context
    }

    /// The output store backing `out://` in this session.
    #[ext(skip = "live handle; tools.allocateOutput")]
    pub fn outputs(&self) -> &Arc<out::Outputs> {
        &self.outputs
    }

    pub(crate) fn get(&self, name: &str) -> Option<Arc<dyn Scheme>> {
        Self::find(&self.snapshot(), name).cloned()
    }

    fn find<'a>(entries: &'a [Arc<dyn Scheme>], name: &str) -> Option<&'a Arc<dyn Scheme>> {
        entries.iter().find(|entry| entry.name() == name)
    }

    fn handler(&self, url: &SchemeUrl) -> Result<Arc<dyn Scheme>, ToolError> {
        let entries = self.snapshot();
        Self::find(&entries, &url.scheme)
            .cloned()
            .ok_or_else(|| Self::unknown(&entries, &url.scheme))
    }

    fn unknown(entries: &[Arc<dyn Scheme>], scheme: &str) -> ToolError {
        let supported = entries
            .iter()
            .map(|entry| format!("{}://", entry.name()))
            .collect::<Vec<_>>()
            .join(", ");
        ToolError(format!(
            "Unknown scheme: {scheme}://. Supported: {supported}"
        ))
    }

    /// Non-empty scheme documentation in registration order.
    #[ext(skip = "served by tools.promptDocs")]
    pub fn prompt_docs(&self) -> Vec<String> {
        self.snapshot()
            .iter()
            .map(|entry| entry.prompt_doc())
            .filter(|doc| !doc.is_empty())
            .map(str::to_owned)
            .collect()
    }

    /// Recognizes scheme URLs, including a missing slash or a prefixed filesystem path.
    /// Explicit unknown schemes error; file URLs and drive letters remain plain paths.
    #[ext(skip = "served by tools.parseUrl")]
    pub fn parse(&self, input: &str) -> Result<Option<SchemeUrl>, ToolError> {
        Self::parse_with(&self.snapshot(), input)
    }

    fn parse_with(
        entries: &[Arc<dyn Scheme>],
        input: &str,
    ) -> Result<Option<SchemeUrl>, ToolError> {
        if let Some((scheme, path)) = split(input) {
            if scheme.len() == 1 || scheme == "file" {
                return Ok(None);
            }
            if Self::find(entries, &scheme).is_some() {
                return Ok(Some(SchemeUrl {
                    scheme,
                    path: path.to_owned(),
                }));
            }
            return Err(Self::unknown(entries, &scheme));
        }
        if let Some(captures) = SINGLE_SLASH.captures(input) {
            let scheme = captures[1].to_ascii_lowercase();
            if Self::find(entries, &scheme).is_some() {
                return Ok(Some(SchemeUrl {
                    scheme,
                    path: captures.get(2).map_or("", |path| path.as_str()).to_owned(),
                }));
            }
        }
        for captures in EMBEDDED.captures_iter(input) {
            let scheme = captures[1].to_ascii_lowercase();
            if Self::find(entries, &scheme).is_some() {
                let start = captures.get(1).expect("scheme capture").start();
                return Self::parse_with(entries, &input[start..]);
            }
        }
        Ok(None)
    }

    /// Recognizes only a whole, registered URL, without repairing model path typos.
    /// Unknown schemes, file URLs and drive letters return `None`.
    #[ext(skip = "served by tools.exactUrl")]
    pub fn exact(&self, text: &str) -> Option<SchemeUrl> {
        let (scheme, path) = split(text)?;
        if scheme.len() == 1 || scheme == "file" || Self::find(&self.snapshot(), &scheme).is_none()
        {
            return None;
        }
        Some(SchemeUrl {
            scheme,
            path: path.to_owned(),
        })
    }

    /// Resolves a URL from `parse` or `exact` against this session. Hosts showing URLs
    /// (links, tool paths) use `exact` to recognize them, then this.
    #[ext(skip = "served by tools.locate, tools.readFile and tools.writeFile")]
    pub async fn resolve(&self, url: &SchemeUrl) -> Result<Target, ToolError> {
        Ok(self.resolve_handler(url).await?.1)
    }

    pub(crate) async fn resolve_handler(
        &self,
        url: &SchemeUrl,
    ) -> Result<(Arc<dyn Scheme>, Target), ToolError> {
        let handler = self.handler(url)?;
        let target = handler.resolve(url, &self.context).await?;
        Ok((handler, target))
    }

    /// Reads a URL's virtual resource or resolved file.
    #[ext(skip = "served by tools.locate, tools.readFile and tools.writeFile")]
    pub async fn read(&self, url: &SchemeUrl) -> Result<SchemeRead, ToolError> {
        let (handler, target) = self.resolve_handler(url).await?;
        match target {
            Target::Virtual => handler.read(url, &self.context).await,
            Target::File { path, .. } => {
                let bytes = tokio::fs::read(path).await.map_err(|error| {
                    if error.kind() == std::io::ErrorKind::NotFound {
                        ToolError(format!("{url} not found"))
                    } else {
                        ToolError(format!("{url}: {error}"))
                    }
                })?;
                match String::from_utf8(bytes) {
                    Ok(text) => Ok(SchemeRead::Text(text)),
                    Err(err) => Ok(SchemeRead::Binary {
                        bytes: err.into_bytes(),
                        mime_type: None,
                    }),
                }
            }
        }
    }

    /// Reads a URL as UTF-8 text, returning an error for binary resources.
    #[ext(skip = "served by tools.locate, tools.readFile and tools.writeFile")]
    pub async fn read_text(&self, url: &SchemeUrl) -> Result<String, ToolError> {
        match self.read(url).await? {
            SchemeRead::Text(text) => Ok(text),
            SchemeRead::Binary { .. } => Err(ToolError(format!("{url} is binary, not UTF-8 text"))),
        }
    }

    /// Writes a URL that resolved to [`Target::Virtual`], returning the handler's result text.
    #[ext(skip = "served by tools.locate, tools.readFile and tools.writeFile")]
    pub async fn write(&self, url: &SchemeUrl, content: &str) -> Result<String, ToolError> {
        self.handler(url)?.write(url, content, &self.context).await
    }
}

pub(crate) fn available(names: Vec<String>) -> String {
    if names.is_empty() {
        "none".into()
    } else {
        names.join(", ")
    }
}

/// Joins a scheme-relative path, rejecting absolute paths and parent traversal.
/// `real` also rejects symlink escapes, including through existing ancestors of new files.
pub(crate) fn join_contained(
    root: &Path,
    url: &SchemeUrl,
    path: &str,
    real: bool,
) -> Result<PathBuf, ToolError> {
    let path = path.trim_end_matches('/');
    if path.starts_with('/') {
        return Err(ToolError(format!(
            "Absolute paths are not allowed in {}:// URLs",
            url.scheme
        )));
    }
    if path.split('/').any(|component| component == "..") {
        return Err(ToolError(format!(
            "Path traversal (..) is not allowed in {}:// URLs",
            url.scheme
        )));
    }
    let joined = if path.is_empty() {
        root.to_path_buf()
    } else {
        root.join(path)
    };
    if real && !crate::tools::file_key(&joined).starts_with(crate::tools::file_key(root)) {
        return Err(ToolError(format!(
            "{url} escapes the {}:// root",
            url.scheme
        )));
    }
    Ok(joined)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Named {
        name: &'static str,
        doc: &'static str,
    }

    #[async_trait]
    impl Scheme for Named {
        fn name(&self) -> &str {
            self.name
        }

        fn prompt_doc(&self) -> &str {
            self.doc
        }

        async fn resolve(
            &self,
            _url: &SchemeUrl,
            _cx: &SchemeContext,
        ) -> Result<Target, ToolError> {
            Ok(Target::Virtual)
        }
    }

    fn context() -> SchemeContext {
        SchemeContext {
            session_id: "test".into(),
            root_session_id: "test".into(),
            session_dir: PathBuf::from("/session"),
            cwd: PathBuf::from("/project"),
        }
    }

    fn named(name: &'static str) -> Arc<dyn Scheme> {
        Arc::new(Named { name, doc: name })
    }

    fn outputs() -> Arc<out::Outputs> {
        Arc::new(out::Outputs::new(PathBuf::from("/session/out")))
    }

    fn registry() -> Schemes {
        Schemes::new(
            context(),
            outputs(),
            vec![named("local"), named("skill")],
            &[],
        )
        .unwrap()
    }

    fn url(scheme: &str, path: &str) -> SchemeUrl {
        SchemeUrl {
            scheme: scheme.into(),
            path: path.into(),
        }
    }

    #[test]
    fn parse_urls_and_model_path_typos() {
        let schemes = registry();
        for (input, expected) in [
            ("local://a.md", Some(url("local", "a.md"))),
            ("LOCAL://a.md", Some(url("local", "a.md"))),
            ("local:/a.md", Some(url("local", "a.md"))),
            ("/repo/local://a.md", Some(url("local", "a.md"))),
            ("./local://a.md", Some(url("local", "a.md"))),
            ("out://3", Some(url("out", "3"))),
            ("file:///tmp/x", None),
            ("src/main.rs", None),
            ("C:/x", None),
            ("notes:/x", None),
            ("C://x", None),
            ("local:/", Some(url("local", ""))),
            ("local://a?b#c\nx", Some(url("local", "a?b#c\nx"))),
            ("local:/a\nb", Some(url("local", "a\nb"))),
            (r"C:\repo\local://a.md", Some(url("local", "a.md"))),
            ("/unknown://x/local://a", Some(url("local", "a"))),
        ] {
            assert_eq!(schemes.parse(input).unwrap(), expected, "{input}");
        }
        assert_eq!(
            schemes.parse("https://x").unwrap_err().0,
            "Unknown scheme: https://. Supported: out://, local://, skill://"
        );
    }

    #[test]
    fn exact_does_not_repair_paths() {
        let schemes = registry();
        assert_eq!(schemes.exact("LOCAL://a"), Some(url("local", "a")));
        assert_eq!(schemes.exact("local://"), Some(url("local", "")));
        assert_eq!(
            schemes.exact("LOCAL://a?b#c\nx"),
            Some(url("local", "a?b#c\nx"))
        );
        for text in [
            "local:/a",
            "/repo/local://a",
            "https://x",
            "file:///tmp/x",
            "C://x",
        ] {
            assert_eq!(schemes.exact(text), None, "{text}");
        }
    }

    #[test]
    fn host_schemes_are_validated_and_replaced_in_place() {
        assert!(valid_scheme_name("artifact"));
        assert!(!valid_scheme_name("out"));
        for (name, message) in [
            ("out", "Scheme out:// is reserved"),
            ("file", "Scheme file:// is reserved"),
            ("x", "Invalid scheme name: x"),
            ("Local", "Invalid scheme name: Local"),
            ("local/path", "Invalid scheme name: local/path"),
        ] {
            let error = Schemes::new(context(), outputs(), vec![], &[named(name)])
                .err()
                .expect("invalid host scheme");
            assert_eq!(error.to_string(), message);
        }
        let replacement: Arc<dyn Scheme> = Arc::new(Named {
            name: "local",
            doc: "host local",
        });
        let schemes = Schemes::new(
            context(),
            outputs(),
            vec![named("local"), named("skill")],
            &[replacement.clone(), named("artifact"), named("custom")],
        )
        .unwrap();
        assert!(Arc::ptr_eq(&schemes.get("local").unwrap(), &replacement));
        assert_eq!(
            schemes.prompt_docs(),
            [
                "`out://<n>`: full text of truncated or shaken output; read-only.",
                "host local",
                "skill",
                "artifact",
                "custom",
            ]
        );
        let hidden = Schemes::new(
            context(),
            outputs(),
            vec![Arc::new(Named {
                name: "local",
                doc: "",
            })],
            &[],
        )
        .unwrap();
        assert_eq!(hidden.prompt_docs().len(), 1);
    }

    #[test]
    fn containment_rejects_absolute_paths_and_parent_traversal() {
        let root = Path::new("/root");
        assert_eq!(
            join_contained(root, &url("local", "../x"), "../x", false)
                .unwrap_err()
                .0,
            "Path traversal (..) is not allowed in local:// URLs"
        );
        assert_eq!(
            join_contained(root, &url("local", "/etc"), "/etc", false)
                .unwrap_err()
                .0,
            "Absolute paths are not allowed in local:// URLs"
        );
        assert_eq!(
            join_contained(root, &url("local", "a/"), "a/", false).unwrap(),
            root.join("a")
        );
        assert_eq!(
            join_contained(root, &url("local", ""), "", false).unwrap(),
            root
        );
    }

    #[cfg(unix)]
    #[test]
    fn real_containment_rejects_symlink_escapes_only_when_requested() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(outside.path(), root.path().join("out")).unwrap();
        let url = url("local", "out/x");
        assert_eq!(
            join_contained(root.path(), &url, "out/x", true)
                .unwrap_err()
                .0,
            "local://out/x escapes the local:// root"
        );
        assert_eq!(
            join_contained(root.path(), &url, "out/x", false).unwrap(),
            root.path().join("out/x")
        );
    }
}
