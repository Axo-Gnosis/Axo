//! The `edit` tool (pi `core/tools/edit.ts`, `edit-diff.ts`).

use std::borrow::Cow;
use std::sync::Arc;

use async_trait::async_trait;
use axo_agent::{ExecutionMode, Tool, ToolContext, ToolError, ToolOutput};
use serde::Deserialize;
use serde_json::{Value, json};
use unicode_normalization::UnicodeNormalization;

use crate::tools::files::{detect_line_ending, normalize_to_lf, restore_line_endings, split_bom};
use crate::tools::{FileWrite, SessionTools, ToolAccess};

const GUIDELINES: &[Cow<'static, str>] = &[
    Cow::Borrowed(
        "When changing several places in one file, use one edit call with several entries in edits[].",
    ),
    Cow::Borrowed(
        "When changing several files, send their edit calls together in one message instead of one file per turn.",
    ),
];

#[derive(Deserialize)]
struct EditArgs {
    path: String,
    edits: Vec<Edit>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Edit {
    old_text: String,
    new_text: String,
}

/// One edit matched in the base content (byte offsets).
struct Replacement {
    edit_index: usize,
    index: usize,
    len: usize,
    new_text: String,
}

pub struct EditTool {
    tools: Arc<SessionTools>,
    parameters: Value,
}

impl EditTool {
    pub(crate) fn new(tools: Arc<SessionTools>) -> Self {
        Self {
            tools,
            parameters: json!({
                "type": "object",
                "properties": {
                    "path": { "type": "string", "description": "Path to the file to edit (relative or absolute)" },
                    "edits": {
                        "type": "array",
                        "description": "One or more targeted replacements. Each edit is matched against the original file, not incrementally. Do not include overlapping or nested edits. If two changes touch the same block or nearby lines, merge them into one edit instead.",
                        "items": {
                            "type": "object",
                            "properties": {
                                "oldText": {
                                    "type": "string",
                                    "description": "Exact text for one targeted replacement. It must be unique in the original file and must not overlap with any other edits[].oldText in the same call.",
                                },
                                "newText": { "type": "string", "description": "Replacement text for this targeted edit." },
                            },
                            "required": ["oldText", "newText"],
                        },
                    },
                },
                "required": ["path", "edits"],
            }),
        }
    }
}

#[async_trait]
impl Tool for EditTool {
    fn name(&self) -> &str {
        "edit"
    }

    fn description(&self) -> &str {
        "Edit a single file using exact text replacement. Every edits[].oldText must match a unique, non-overlapping region of the original file. If two changes affect the same block or nearby lines, merge them into one edit instead of emitting overlapping edits. Do not include large unchanged regions just to connect distant changes."
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    /// Sequential: later calls in the batch see the edited file.
    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    fn prompt_guidelines(&self) -> &[Cow<'static, str>] {
        GUIDELINES
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let EditArgs { path, edits } =
            serde_json::from_value(Value::Object(cx.call.arguments.clone()))
                .map_err(|error| ToolError(error.to_string()))?;
        if edits.is_empty() {
            return Err(ToolError(
                "Edit tool input is invalid. edits must contain at least one replacement.".into(),
            ));
        }
        let block_count = edits.len();
        let edit = FileWrite::Edit(Box::new(move |bytes, path| {
            // The model doesn't include the BOM in oldText; restore it and the file's
            // line ending after matching against LF-normalized text.
            let raw = std::str::from_utf8(bytes).map_err(|_| {
                ToolError(format!(
                    "Could not edit file: {path}. File is not valid UTF-8."
                ))
            })?;
            let (bom, content) = split_bom(raw);
            let ending = detect_line_ending(content);
            let base = normalize_to_lf(content);
            let new_content = apply_edits(&base, edits, path).map_err(ToolError)?;
            Ok(format!("{bom}{}", restore_line_endings(&new_content, ending)).into_bytes())
        }));
        ToolAccess::new(self.tools.clone(), cx)
            .file_tool_output(path, edit, |shown| {
                format!("Successfully replaced {block_count} block(s) in {shown}.")
            })
            .await
    }
}

/// Normalizes text for fuzzy matching (pi `normalizeForFuzzyMatch`): NFKC, trailing
/// whitespace stripped per line, smart quotes, Unicode dashes and special spaces made ASCII.
fn normalize_for_fuzzy_match(text: &str) -> String {
    let nfkc: String = text.nfkc().collect();
    let mut out = String::with_capacity(nfkc.len());
    for (i, line) in nfkc.split('\n').enumerate() {
        if i > 0 {
            out.push('\n');
        }
        out.extend(line.trim_end().chars().map(|c| match c {
            '\u{2018}' | '\u{2019}' | '\u{201A}' | '\u{201B}' => '\'',
            '\u{201C}' | '\u{201D}' | '\u{201E}' | '\u{201F}' => '"',
            '\u{2010}'..='\u{2015}' | '\u{2212}' => '-',
            '\u{00A0}' | '\u{2002}'..='\u{200A}' | '\u{202F}' | '\u{205F}' | '\u{3000}' => ' ',
            c => c,
        }));
    }
    out
}

/// Length of a leading `N\t` line-number prefix (one or more ASCII digits and a tab).
fn line_number_len(line: &str) -> Option<usize> {
    let digits = line.bytes().take_while(u8::is_ascii_digit).count();
    (digits > 0 && line.as_bytes().get(digits) == Some(&b'\t')).then_some(digits + 1)
}

/// `text` with a leading `N\t` (from numbered reads) removed from every line, when every
/// non-empty line has one and at least one does; else None.
fn strip_line_numbers(text: &str) -> Option<String> {
    let mut numbered = false;
    for line in text.split('\n').filter(|line| !line.is_empty()) {
        line_number_len(line)?;
        numbered = true;
    }
    numbered.then(|| strip_present_numbers(text))
}

/// Removes a leading `N\t` from each line that has one.
fn strip_present_numbers(text: &str) -> String {
    text.split('\n')
        .map(|line| line_number_len(line).map_or(line, |len| &line[len..]))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Applies `edits` to LF-normalized `base` (pi `applyEditsToNormalizedContent`). All edits
/// match against the same original; when any needs fuzzy matching, matching runs in
/// fuzzy-normalized space and only the touched lines are taken from it. `Err` is the
/// model-facing message.
fn apply_edits(base: &str, edits: Vec<Edit>, path: &str) -> Result<String, String> {
    let total = edits.len();
    let edits: Vec<(String, String)> = edits
        .into_iter()
        .map(|edit| {
            let old = normalize_to_lf(&edit.old_text);
            let new = normalize_to_lf(&edit.new_text);
            // A `N\t` prefix pasted from a numbered read; newText lines without one stay.
            match strip_line_numbers(&old).filter(|_| !base.contains(&old)) {
                Some(stripped) => (stripped, strip_present_numbers(&new)),
                None => (old, new),
            }
        })
        .collect();
    if let Some(i) = edits.iter().position(|(old, _)| old.is_empty()) {
        return Err(if total == 1 {
            format!("oldText must not be empty in {path}.")
        } else {
            format!("edits[{i}].oldText must not be empty in {path}.")
        });
    }

    let mut fuzzy_base = None;
    let used_fuzzy = edits.iter().any(|(old, _)| {
        base.find(old).is_none()
            && fuzzy_base
                .get_or_insert_with(|| normalize_for_fuzzy_match(base))
                .contains(&normalize_for_fuzzy_match(old))
    });
    let fuzzy_content = fuzzy_base.get_or_insert_with(|| normalize_for_fuzzy_match(base));
    let replacement_base = if used_fuzzy {
        fuzzy_content.as_str()
    } else {
        base
    };

    let mut matched = Vec::with_capacity(edits.len());
    for (i, (old, new_text)) in edits.into_iter().enumerate() {
        let fuzzy_old = normalize_for_fuzzy_match(&old);
        let found = replacement_base
            .find(&old)
            .map(|index| (index, old.len()))
            .or_else(|| {
                fuzzy_content
                    .find(&fuzzy_old)
                    .map(|index| (index, fuzzy_old.len()))
            });
        let Some((index, len)) = found else {
            return Err(if total == 1 {
                format!(
                    "Could not find the exact text in {path}. The old text must match exactly including all whitespace and newlines."
                )
            } else {
                format!(
                    "Could not find edits[{i}] in {path}. The oldText must match exactly including all whitespace and newlines."
                )
            });
        };
        // JS `split` semantics: an empty pattern splits between UTF-16 units.
        let occurrences = if fuzzy_old.is_empty() {
            fuzzy_content.encode_utf16().count().saturating_sub(1)
        } else {
            fuzzy_content.matches(fuzzy_old.as_str()).count()
        };
        if occurrences > 1 {
            return Err(if total == 1 {
                format!(
                    "Found {occurrences} occurrences of the text in {path}. The text must be unique. Please provide more context to make it unique."
                )
            } else {
                format!(
                    "Found {occurrences} occurrences of edits[{i}] in {path}. Each oldText must be unique. Please provide more context to make it unique."
                )
            });
        }
        matched.push(Replacement {
            edit_index: i,
            index,
            len,
            new_text,
        });
    }

    matched.sort_by_key(|replacement| replacement.index);
    for pair in matched.windows(2) {
        if pair[0].index + pair[0].len > pair[1].index {
            return Err(format!(
                "edits[{}] and edits[{}] overlap in {path}. Merge them into one edit or target disjoint regions.",
                pair[0].edit_index, pair[1].edit_index
            ));
        }
    }

    let new_content = if used_fuzzy {
        apply_preserving_unchanged_lines(base, replacement_base, &matched)?
    } else {
        apply_replacements(replacement_base, &matched, 0)
    };
    if new_content == base {
        return Err(if total == 1 {
            format!(
                "No changes made to {path}. The replacement produced identical content. This might indicate an issue with special characters or the text not existing as expected."
            )
        } else {
            format!("No changes made to {path}. The replacements produced identical content.")
        });
    }
    Ok(new_content)
}

/// Applies sorted `replacements` (offsets relative to `content` plus `offset`) back to
/// front so earlier offsets stay valid.
fn apply_replacements(content: &str, replacements: &[Replacement], offset: usize) -> String {
    let mut result = content.to_string();
    for replacement in replacements.iter().rev() {
        let start = replacement.index - offset;
        result.replace_range(start..start + replacement.len, &replacement.new_text);
    }
    result
}

/// Applies `replacements` matched against `base` (a fuzzy-normalized view of `original`)
/// while copying every untouched line from `original` (pi
/// `applyReplacementsPreservingUnchangedLines`).
fn apply_preserving_unchanged_lines(
    original: &str,
    base: &str,
    replacements: &[Replacement],
) -> Result<String, String> {
    const OUTSIDE: &str = "Replacement range is outside the base content.";
    let original_lines: Vec<&str> = original.split_inclusive('\n').collect();
    let mut offset = 0;
    let base_lines: Vec<(usize, usize)> = base
        .split_inclusive('\n')
        .map(|line| {
            let span = (offset, offset + line.len());
            offset = span.1;
            span
        })
        .collect();
    if original_lines.len() != base_lines.len() {
        return Err(
            "Cannot preserve unchanged lines because the base content has a different line count."
                .into(),
        );
    }

    // (start line, end line exclusive, replacements range); `replacements` is sorted.
    let mut groups: Vec<(usize, usize, usize, usize)> = Vec::new();
    for (k, replacement) in replacements.iter().enumerate() {
        let (start, end) = (replacement.index, replacement.index + replacement.len);
        let start_line = base_lines
            .iter()
            .position(|&(line_start, line_end)| start >= line_start && start < line_end)
            .ok_or(OUTSIDE)?;
        let mut end_line = start_line;
        while end_line < base_lines.len() && base_lines[end_line].1 < end {
            end_line += 1;
        }
        if end_line >= base_lines.len() {
            return Err(OUTSIDE.into());
        }
        let end_line = end_line + 1;
        match groups.last_mut() {
            Some(group) if start_line < group.1 => {
                group.1 = group.1.max(end_line);
                group.3 = k + 1;
            }
            _ => groups.push((start_line, end_line, k, k + 1)),
        }
    }

    let mut result = String::with_capacity(original.len());
    let mut line = 0;
    for (start_line, end_line, from, to) in groups {
        original_lines[line..start_line]
            .iter()
            .for_each(|text| result.push_str(text));
        let group_start = base_lines[start_line].0;
        let group_end = base_lines[end_line - 1].1;
        result.push_str(&apply_replacements(
            &base[group_start..group_end],
            &replacements[from..to],
            group_start,
        ));
        line = end_line;
    }
    original_lines[line..]
        .iter()
        .for_each(|text| result.push_str(text));
    Ok(result)
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::BTreeMap;
    use std::fs::Permissions;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use axo_agent::{
        Calls, Replay, SteerSignal, Tool, ToolContext, ToolError, ToolInvocationId, ToolOutput,
        ToolUpdates,
    };
    use axo_ai::{ToolCall, UserBlock};
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use serde_json::{Value, json};
    use tempfile::TempDir;
    use tokio::sync::broadcast;
    use tokio::time::timeout;
    use tokio_util::sync::CancellationToken;

    use crate::context::files::NestedContext;
    use crate::ext::Caller;
    use crate::jobs::JobRegistry;
    use crate::jobs::command::CommandRunner;
    use crate::schemes::dir::DirScheme;
    use crate::schemes::out::Outputs;
    use crate::schemes::{Scheme, SchemeContext, SchemeUrl, Schemes, Target};
    use crate::tools::{
        FileAccess, FileChange, FileLedger, FileRead, SessionTools, ToolAccess, lock_file, squash,
    };
    use crate::{ProcessSupervisor, StaticEnv, Supervision};

    struct Vv;

    #[async_trait]
    impl Scheme for Vv {
        fn name(&self) -> &str {
            "vv"
        }

        async fn resolve(
            &self,
            _url: &SchemeUrl,
            _cx: &SchemeContext,
        ) -> Result<Target, ToolError> {
            Ok(Target::Virtual)
        }
    }

    /// Session tools in a temp dir, shared by the file tool tests.
    pub(in crate::tools) struct Fixture {
        pub(in crate::tools) dir: TempDir,
        pub(in crate::tools) session: Arc<SessionTools>,
        tools: Vec<Arc<dyn Tool>>,
    }

    impl Fixture {
        pub(in crate::tools) fn new() -> Self {
            let dir = tempfile::tempdir().expect("tempdir");
            let env = Arc::new(BTreeMap::new());
            let outputs = Arc::new(Outputs::new(dir.path().join("out")));
            let session = Arc::new(SessionTools::new(
                dir.path().to_path_buf(),
                Arc::new(StaticEnv(env)),
                NestedContext::disabled(),
                Schemes::new(
                    SchemeContext {
                        session_id: "test".into(),
                        root_session_id: "test".into(),
                        session_dir: dir.path().into(),
                        cwd: dir.path().into(),
                    },
                    outputs.clone(),
                    vec![
                        Arc::new(DirScheme::local(dir.path().join("local"))),
                        Arc::new(Vv),
                    ],
                    &[],
                )
                .unwrap(),
                CommandRunner {
                    jobs: JobRegistry::new(
                        "test".into(),
                        0,
                        &[],
                        Arc::new(crate::session::children::SessionTable::default()),
                        broadcast::channel(16).0,
                    )
                    .0,
                    outputs,
                    supervisor: ProcessSupervisor::new(Supervision::default()),
                    ci: false,
                    promote_after: Duration::from_secs(60),
                    ledger: FileLedger::default(),
                    snapshots: crate::tools::SnapshotStore::new(dir.path().join("snapshots")),
                },
                Arc::new(crate::tools::deferred::Deferred::default()),
            ));
            Self {
                tools: crate::tools::builtin(
                    &session,
                    None,
                    None,
                    None,
                    None,
                    None,
                    &crate::Settings::default(),
                ),
                session,
                dir,
            }
        }

        pub(in crate::tools) fn path(&self, name: &str) -> PathBuf {
            self.dir.path().join(name)
        }

        pub(in crate::tools) fn put(&self, name: &str, content: &[u8]) {
            std::fs::write(self.path(name), content).expect("write fixture");
        }

        fn get(&self, name: &str) -> Vec<u8> {
            std::fs::read(self.path(name)).expect("read fixture")
        }

        fn context(tool: &str, args: Value) -> ToolContext {
            let Value::Object(arguments) = args else {
                panic!("arguments must be an object");
            };
            let call = Arc::new(ToolCall {
                id: format!("call-{tool}"),
                name: tool.to_owned(),
                arguments,
                arguments_error: None,
                thought_signature: None,
            });
            ToolContext {
                call,
                cancel: CancellationToken::new(),
                updates: ToolUpdates::sink(),
                steer: SteerSignal::never(),
                invocation: ToolInvocationId(0),
                parent: None,
                calls: Calls::none(),
            }
        }

        /// Converts tool failures to the same error output exposed by the agent.
        pub(in crate::tools) async fn call(&self, name: &str, args: Value) -> ToolOutput {
            let tool = self.tools.iter().find(|tool| tool.name() == name).unwrap();
            tool.execute(Self::context(name, args))
                .await
                .unwrap_or_else(|error| ToolOutput {
                    content: vec![UserBlock::Text { text: error.0 }],
                    is_error: true,
                    ..ToolOutput::default()
                })
        }

        async fn read(&self, name: &str) {
            assert!(!self.call("read", json!({ "path": name })).await.is_error);
        }

        async fn edit(&self, name: &str, edits: &[(&str, &str)]) -> ToolOutput {
            let edits: Vec<Value> = edits
                .iter()
                .map(|(old, new)| json!({ "oldText": old, "newText": new }))
                .collect();
            self.call("edit", json!({ "path": name, "edits": edits }))
                .await
        }
    }

    fn change(output: &ToolOutput) -> Value {
        output.details.as_ref().expect("details")["files"][0]["change"].clone()
    }

    #[tokio::test]
    async fn rejected_reads_do_not_grant_freshness() {
        let fx = Fixture::new();
        fx.put("bad", &[0xff]);
        let access = ToolAccess::new(fx.session.clone(), Fixture::context("host", json!({})));
        let caller = Caller::default();
        let args = || vec![json!("bad")];
        let error = access
            .invoke("readFile", args(), &caller)
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "File is not valid UTF-8: bad");
        assert!(fx.session.ledger.recorded(&fx.path("bad")).is_none());
        let output = access.finish(Ok(ToolOutput::default())).await.unwrap();
        assert!(
            output
                .details
                .as_ref()
                .and_then(|d| d.get("files"))
                .is_none()
        );
        let write = json!({ "path": "bad", "content": "changed" });
        assert!(fx.call("write", write.clone()).await.is_error);
        assert_eq!(fx.get("bad"), [0xff]);

        assert_eq!(
            access
                .invoke("readFileBytes", args(), &caller)
                .await
                .unwrap(),
            "/w=="
        );
        let files = access
            .finish(Ok(ToolOutput::default()))
            .await
            .unwrap()
            .details
            .unwrap();
        let files = files["files"].as_array().unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0]["ledger"]["access"], "read");
        assert_eq!(files[0]["ledger"]["sha256"], FileLedger::hash(&[0xff]));
        assert!(!fx.call("write", write).await.is_error);
        assert_eq!(fx.get("bad"), b"changed");

        let cancel = CancellationToken::new();
        let deadline = Duration::from_secs(2);
        let fifo = fx.path("fifo");
        rustix::fs::mkfifoat(rustix::fs::CWD, &fifo, rustix::fs::Mode::RWXU).unwrap();
        let result = timeout(deadline, fx.session.read_file(&cancel, "fifo", None)).await;
        if result.is_err() {
            // Let a regressed blocking open reach EOF so runtime shutdown won't hang.
            drop(
                std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&fifo)
                    .unwrap(),
            );
        }
        assert_eq!(
            result.expect("FIFO read hung").err().unwrap().0,
            format!("{} is not a regular file", fifo.display())
        );
        assert!(fx.session.ledger.recorded(&fifo).is_none());

        #[cfg(target_os = "linux")]
        {
            let path = "/proc/self/status";
            assert_eq!(std::fs::metadata(path).unwrap().len(), 0);
            let error = fx
                .session
                .read_file(&cancel, path, Some(1))
                .await
                .err()
                .unwrap();
            assert_eq!(error.0, format!("{path} exceeds the read limit of 1 bytes"));
            assert!(fx.session.ledger.recorded(Path::new(path)).is_none());
        }

        fx.put("locked", b"content");
        let guard = lock_file(&fx.path("locked")).await;
        let mut read = std::pin::pin!(fx.session.read_file(&cancel, "locked", None));
        assert!(futures::poll!(&mut read).is_pending());
        cancel.cancel();
        let error = timeout(deadline, read)
            .await
            .expect("read waited for lock")
            .err()
            .unwrap();
        assert_eq!(error.0, "Operation aborted");
        assert!(fx.session.ledger.recorded(&fx.path("locked")).is_none());
        drop(guard);
    }

    #[tokio::test]
    async fn plain_read_fallback_does_not_rewrite_prompt_parts() {
        use crate::input::{PromptPart, prepare};

        let fx = Fixture::new();
        let plain = "Shot 1 PM.png";
        let narrow = "Shot 1\u{202f}PM.png";
        let cancel = CancellationToken::new();
        let access = ToolAccess::new(fx.session.clone(), Fixture::context("host", json!({})));
        let caller = Caller::default();
        let recorded = |path: &str| access.invoke("recorded", vec![json!(path)], &caller);
        let part = |path: &str| vec![PromptPart::File { path: path.into() }];

        fx.put(narrow, b"fallback");
        let FileRead::File { bytes, .. } =
            fx.session.read_file(&cancel, plain, None).await.unwrap()
        else {
            panic!("expected a file");
        };
        assert_eq!(bytes, b"fallback");
        let hash = fx.session.ledger.recorded(&fx.path(narrow)).unwrap();
        assert_eq!(recorded(plain).await.unwrap(), hash);
        assert_eq!(recorded(narrow).await.unwrap(), hash);
        let prepared = prepare(part(plain), &fx.session).await.unwrap();
        assert!(matches!(&prepared.parts[..], [PromptPart::File { path }] if path == plain));

        fx.put(plain, b"exact");
        let FileRead::File { bytes, .. } =
            fx.session.read_file(&cancel, plain, None).await.unwrap()
        else {
            panic!("expected a file");
        };
        assert_eq!(bytes, b"exact");

        std::fs::create_dir(fx.path("local")).unwrap();
        fx.put(&format!("local/{narrow}"), b"scheme");
        for path in ["absent.png", "local://Shot 1 PM.png"] {
            assert!(fx.session.read_file(&cancel, path, None).await.is_err());
            assert!(prepare(part(path), &fx.session).await.is_err());
            assert!(recorded(path).await.unwrap().is_null());
        }
    }

    #[tokio::test]
    async fn virtual_read_uses_the_resolving_handler() {
        struct Once {
            schemes: Schemes,
            resolves: AtomicUsize,
            reads: AtomicUsize,
        }
        #[async_trait]
        impl Scheme for Once {
            fn name(&self) -> &str {
                "vv"
            }

            async fn resolve(&self, _: &SchemeUrl, _: &SchemeContext) -> Result<Target, ToolError> {
                if self.resolves.fetch_add(1, Ordering::Relaxed) != 0 {
                    return Err(ToolError("resolved twice".into()));
                }
                // A second lookup would now get the built-in Vv, which can't read.
                self.schemes.set_host(&[]).unwrap();
                Ok(Target::Virtual)
            }

            async fn read(
                &self,
                _: &SchemeUrl,
                _: &SchemeContext,
            ) -> Result<crate::schemes::SchemeRead, ToolError> {
                self.reads.fetch_add(1, Ordering::Relaxed);
                Ok(crate::schemes::SchemeRead::Text("original".into()))
            }
        }

        let fx = Fixture::new();
        let schemes = &fx.session.schemes;
        let path = "vv://resource";
        for direct in [false, true] {
            let handler = Arc::new(Once {
                schemes: schemes.clone(),
                resolves: AtomicUsize::new(0),
                reads: AtomicUsize::new(0),
            });
            schemes
                .set_host(&[handler.clone() as Arc<dyn Scheme>])
                .unwrap();
            let text = if direct {
                schemes
                    .read_text(&schemes.exact(path).unwrap())
                    .await
                    .unwrap()
            } else {
                let read = fx
                    .session
                    .read_file(&CancellationToken::new(), path, None)
                    .await
                    .unwrap();
                let FileRead::Virtual {
                    content: crate::schemes::SchemeRead::Text(text),
                    ..
                } = read
                else {
                    panic!("expected virtual text")
                };
                text
            };
            assert_eq!(text, "original");
            assert_eq!(handler.resolves.load(Ordering::Relaxed), 1);
            assert_eq!(handler.reads.load(Ordering::Relaxed), 1);
        }
    }

    #[tokio::test]
    async fn distinct_native_targets_do_not_squash_together() {
        let fx = Fixture::new();
        let mut changes = Vec::new();
        for (alias, byte, old, new) in [
            ("first", 0xfe, "original", "one"),
            ("second", 0xff, "original", "two"),
            ("also-first", 0xfe, "one", "three"),
        ] {
            let target = fx.dir.path().join(std::ffi::OsStr::from_bytes(&[byte]));
            if old == "original" {
                std::fs::write(&target, old).unwrap();
            }
            symlink(&target, fx.path(alias)).unwrap();
            fx.read(alias).await;
            let output = fx.edit(alias, &[(old, new)]).await;
            let change: FileChange = serde_json::from_value(change(&output)).unwrap();
            assert_eq!(
                URL_SAFE_NO_PAD.decode(&change.key).unwrap(),
                target.canonicalize().unwrap().as_os_str().as_bytes()
            );
            changes.push(change);
        }
        assert_ne!(changes[0].key, changes[1].key);
        assert_eq!(changes[0].key, changes[2].key);
        assert_eq!(squash(&changes).len(), 2);
    }

    #[tokio::test]
    async fn write_and_edit_record_changes_with_stored_snapshots() {
        let fx = Fixture::new();
        let created = fx
            .call("write", json!({ "path": "a.txt", "content": "one\ntwo\n" }))
            .await;
        let created = change(&created);
        assert_eq!(created["created"], true);
        assert!(created.get("before").is_none());
        assert_eq!(created["after"]["bytes"], 8);
        assert_eq!(created["diff"]["additions"], 2);
        assert_eq!(created["diff"]["deletions"], 0);
        assert!(created["diff"].get("patch").is_none());
        let written = created["after"]["sha256"].as_str().unwrap();
        assert_eq!(
            fx.session.snapshots.read(written).await.unwrap(),
            b"one\ntwo\n"
        );

        let edited = fx.edit("a.txt", &[("two", "2")]).await;
        let ledger = &edited.details.as_ref().unwrap()["files"][0]["ledger"];
        let edited = change(&edited);
        assert_eq!(edited["before"]["sha256"], written);
        assert_eq!(edited["diff"]["additions"], 1);
        assert_eq!(edited["diff"]["deletions"], 1);
        assert_eq!(edited["diff"]["firstChangedLine"], 2);
        let patch = edited["diff"]["patch"].as_str().unwrap();
        assert!(patch.contains("-two") && patch.contains("+2"), "{patch}");
        assert_eq!(ledger["sha256"], edited["after"]["sha256"]);

        let unchanged = fx
            .call("write", json!({ "path": "a.txt", "content": "one\n2\n" }))
            .await;
        let details = unchanged.details.unwrap();
        assert!(details["files"][0].get("ledger").is_some());
        assert!(details["files"][0].get("change").is_none());
    }

    #[tokio::test]
    async fn non_utf8_files_refuse_edit_and_snapshot_as_binary() {
        let fx = Fixture::new();
        let original = [0xff, 0xfe, b'a'];
        fx.put("b.bin", &original);
        fx.read("b.bin").await;
        let refused = fx.edit("b.bin", &[("a", "b")]).await;
        assert!(refused.is_error);
        assert_eq!(
            refused.content,
            vec![UserBlock::Text {
                text: "Could not edit file: b.bin. File is not valid UTF-8.".into()
            }]
        );
        assert_eq!(fx.get("b.bin"), original);

        let written = fx
            .call("write", json!({ "path": "b.bin", "content": "text\n" }))
            .await;
        let written = change(&written);
        assert_eq!(written["before"]["binary"], true);
        assert!(written.get("diff").is_none());
        let before = written["before"]["sha256"].as_str().unwrap();
        assert_eq!(fx.session.snapshots.read(before).await.unwrap(), original);
    }

    #[test]
    fn write_replays_only_safe_targets() {
        let fx = Fixture::new();
        let write = fx
            .tools
            .iter()
            .find(|tool| tool.name() == "write")
            .expect("write registered");
        for (path, expected) in [
            ("src/a.rs", Replay::Safe),
            ("local://a.md", Replay::Safe),
            ("vv://x", Replay::Never),
        ] {
            let Value::Object(arguments) = json!({ "path": path }) else {
                panic!("arguments must be an object");
            };
            let call = ToolCall {
                id: "call-write".into(),
                name: "write".into(),
                arguments,
                arguments_error: None,
                thought_signature: None,
            };
            assert_eq!(write.replay(&call), expected, "{path}");
        }
    }

    #[tokio::test]
    async fn exact_match_replaces_the_text() {
        let fx = Fixture::new();
        fx.put("a.txt", b"hello world\nsecond line\n");
        fx.read("a.txt").await;
        assert!(!fx.edit("a.txt", &[("world", "there")]).await.is_error);
        assert_eq!(fx.get("a.txt"), b"hello there\nsecond line\n");
    }

    #[tokio::test]
    async fn multiple_disjoint_edits_match_the_original() {
        let fx = Fixture::new();
        fx.put("a.txt", b"one\ntwo\nthree\n");
        fx.read("a.txt").await;
        assert!(
            !fx.edit("a.txt", &[("three", "3"), ("one", "1")])
                .await
                .is_error
        );
        assert_eq!(fx.get("a.txt"), b"1\ntwo\n3\n");
    }

    #[tokio::test]
    async fn missing_text_is_an_error() {
        let fx = Fixture::new();
        fx.put("a.txt", b"hello\n");
        fx.read("a.txt").await;
        assert!(fx.edit("a.txt", &[("absent", "x")]).await.is_error);
        assert_eq!(fx.get("a.txt"), b"hello\n");
    }

    #[tokio::test]
    async fn fuzzy_match_smart_quotes() {
        let fx = Fixture::new();
        fx.put(
            "q.rs",
            "let s = \u{201C}hello\u{201D};\n// \u{2018}keep\u{2019}\n".as_bytes(),
        );
        fx.read("q.rs").await;
        assert!(
            !fx.edit("q.rs", &[(r#"let s = "hello";"#, r#"let s = "bye";"#)])
                .await
                .is_error
        );
        // The edited line is rewritten; untouched lines keep their original bytes.
        assert_eq!(
            String::from_utf8(fx.get("q.rs")).unwrap(),
            "let s = \"bye\";\n// \u{2018}keep\u{2019}\n"
        );
    }

    #[tokio::test]
    async fn fuzzy_match_trailing_whitespace() {
        let fx = Fixture::new();
        fx.put("w.rs", b"keep  \nfn a() {   \n    x();\n}\n");
        fx.read("w.rs").await;
        assert!(
            !fx.edit("w.rs", &[("fn a() {\n    x();", "fn b() {\n    x();")])
                .await
                .is_error
        );
        assert_eq!(fx.get("w.rs"), b"keep  \nfn b() {\n    x();\n}\n");
    }

    #[tokio::test]
    async fn duplicate_match_is_an_error() {
        let fx = Fixture::new();
        fx.put("d.txt", b"same\nother\nsame\n");
        fx.read("d.txt").await;
        assert!(fx.edit("d.txt", &[("same", "x")]).await.is_error);
        assert_eq!(fx.get("d.txt"), b"same\nother\nsame\n");
        assert!(
            fx.edit("d.txt", &[("other", "y"), ("same", "x")])
                .await
                .is_error
        );
        assert_eq!(fx.get("d.txt"), b"same\nother\nsame\n");
    }

    #[tokio::test]
    async fn overlapping_edits_are_an_error() {
        let fx = Fixture::new();
        fx.put("o.txt", b"one two three\n");
        fx.read("o.txt").await;
        assert!(
            fx.edit("o.txt", &[("one two", "1 2"), ("two three", "2 3")])
                .await
                .is_error
        );
        assert_eq!(fx.get("o.txt"), b"one two three\n");
    }

    #[tokio::test]
    async fn crlf_and_bom_are_preserved() {
        let fx = Fixture::new();
        fx.put("c.txt", b"\xEF\xBB\xBFalpha\r\nbeta\r\ngamma\r\n");
        fx.read("c.txt").await;
        // The model sends LF; matching runs on LF-normalized, BOM-stripped content.
        assert!(
            !fx.edit("c.txt", &[("alpha\nbeta", "alpha\nBETA\nextra")])
                .await
                .is_error
        );
        assert_eq!(
            fx.get("c.txt"),
            b"\xEF\xBB\xBFalpha\r\nBETA\r\nextra\r\ngamma\r\n"
        );
    }

    #[tokio::test]
    async fn unread_file_edits_by_match_but_write_is_refused() {
        let fx = Fixture::new();
        fx.put("u.txt", b"original\n");
        assert!(!fx.edit("u.txt", &[("original", "changed")]).await.is_error);
        assert_eq!(fx.get("u.txt"), b"changed\n");
        fx.put("u.txt", b"other\n");
        assert!(
            fx.call(
                "write",
                json!({ "path": "u.txt", "content": "clobbered\n" }),
            )
            .await
            .is_error
        );
        assert_eq!(fx.get("u.txt"), b"other\n");
    }

    #[tokio::test]
    async fn external_modification_is_edited_by_match() {
        let fx = Fixture::new();
        fx.put("e.txt", b"original\n");
        fx.read("e.txt").await;
        fx.put("e.txt", b"original\nexternal\n");
        assert!(!fx.edit("e.txt", &[("original", "changed")]).await.is_error);
        assert_eq!(fx.get("e.txt"), b"changed\nexternal\n");

        fx.put("e.txt", b"external again\n");
        let refused = fx
            .call(
                "write",
                json!({ "path": "e.txt", "content": "clobbered\n" }),
            )
            .await;
        assert!(refused.is_error);
        let [UserBlock::Text { text }] = &refused.content[..] else {
            panic!("expected one text block");
        };
        assert!(
            text.starts_with("File changed since it was last read"),
            "{text}"
        );
        assert_eq!(fx.get("e.txt"), b"external again\n");
    }

    #[tokio::test]
    async fn numbered_old_text_is_stripped() {
        let fx = Fixture::new();
        fx.put("n.txt", b"a\nb\nc\n");
        assert!(
            !fx.edit("n.txt", &[("2\tb\n3\tc", "2\tB\nnew")])
                .await
                .is_error
        );
        assert_eq!(fx.get("n.txt"), b"a\nB\nnew\n");

        fx.put("l.txt", b"1\tx\n");
        assert!(!fx.edit("l.txt", &[("1\tx", "y")]).await.is_error);
        assert_eq!(fx.get("l.txt"), b"y\n");
    }

    #[tokio::test]
    async fn consecutive_own_edits_are_allowed() {
        let fx = Fixture::new();
        fx.put("s.txt", b"a\nb\nc\n");
        fx.read("s.txt").await;
        assert!(!fx.edit("s.txt", &[("a", "A")]).await.is_error);
        assert!(!fx.edit("s.txt", &[("b", "B")]).await.is_error);
        assert!(!fx.edit("s.txt", &[("c", "C")]).await.is_error);
        assert_eq!(fx.get("s.txt"), b"A\nB\nC\n");
    }

    #[tokio::test]
    async fn own_writes_count_as_read() {
        let fx = Fixture::new();
        assert!(
            !fx.call("write", json!({ "path": "n.txt", "content": "new file\n" }))
                .await
                .is_error
        );
        assert!(!fx.edit("n.txt", &[("new", "edited")]).await.is_error);
        assert!(
            !fx.call(
                "write",
                json!({ "path": "n.txt", "content": "rewritten\n" }),
            )
            .await
            .is_error
        );
        assert_eq!(fx.get("n.txt"), b"rewritten\n");
    }

    #[tokio::test]
    async fn write_refuses_an_existing_file_it_cannot_read() {
        if rustix::process::geteuid().is_root() {
            return;
        }
        let fx = Fixture::new();
        fx.put("w.txt", b"keep");
        let path = fx.path("w.txt");
        std::fs::set_permissions(&path, Permissions::from_mode(0o200)).expect("chmod");
        let output = fx
            .call("write", json!({ "path": "w.txt", "content": "new" }))
            .await;
        std::fs::set_permissions(&path, Permissions::from_mode(0o600)).expect("chmod");
        assert!(output.is_error);
        assert_eq!(fx.get("w.txt"), b"keep");
    }

    #[test]
    fn missing_files_share_one_key_through_symlinked_parents() {
        let dir = tempfile::tempdir().expect("tempdir");
        let real = dir.path().join("real");
        let link = dir.path().join("link");
        std::fs::create_dir(&real).expect("mkdir");
        std::os::unix::fs::symlink(&real, &link).expect("symlink");
        let ledger = FileLedger::default();
        ledger.record(&link.join("new.txt"), b"x", FileAccess::Read);
        let recorded = ledger.recorded(&real.join("new.txt"));
        assert!(recorded.is_some());
        assert_eq!(recorded, ledger.recorded(&link.join("new.txt")));
    }

    #[test]
    fn dangling_symlinks_key_by_their_target() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = std::fs::canonicalize(dir.path()).expect("canonicalize");
        std::fs::create_dir(root.join("in")).expect("mkdir");
        let link = |name: &str, target: &Path| {
            let link = root.join("in").join(name);
            std::os::unix::fs::symlink(target, &link).expect("symlink");
            link
        };
        let gone = root.join("gone.txt");
        for (name, target) in [
            ("abs", gone.as_path()),
            ("rel", Path::new("../gone.txt")),
            ("fold", Path::new("nope/../../gone.txt")),
            ("chain", Path::new("rel")),
        ] {
            assert_eq!(crate::tools::file_key(&link(name, target)), gone, "{name}");
        }
        let dir_link = link("dir", &root.join("newdir"));
        assert_eq!(
            crate::tools::file_key(&dir_link.join("x")),
            root.join("newdir/x")
        );
        let looped = link("loop", Path::new("loop"));
        assert_eq!(crate::tools::file_key(&looped), looped);
    }
}
