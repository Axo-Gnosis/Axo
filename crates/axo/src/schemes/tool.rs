//! Read-only documentation for the session's deferred and hidden tools.

use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use axo_agent::ToolError;
use indexmap::IndexMap;

use super::{Scheme, SchemeContext, SchemeRead, SchemeUrl, Target};
use crate::session::SessionHooks;
use crate::session::prompt::GroupLoadOutcome;
use crate::tools::Exposure;
use crate::tools::deferred::{Deferred, DeferredEntry, summary};

/// Defensive cap on rendered single-tool documentation returned by `tool://<name>`.
const MAX_TOOL_DOC_BYTES: usize = 32 * 1024;

pub(crate) struct ToolScheme {
    deferred: Arc<Deferred>,
    hooks: OnceLock<Weak<SessionHooks>>,
}

impl ToolScheme {
    pub(crate) fn new(deferred: Arc<Deferred>) -> Self {
        Self {
            deferred,
            hooks: OnceLock::new(),
        }
    }

    pub(crate) fn attach(&self, hooks: Weak<SessionHooks>) {
        let _ = self.hooks.set(hooks);
    }
}

fn push_entries(text: &mut String, entries: &[&DeferredEntry]) {
    for entry in entries {
        text.push_str(&format!(
            "\n- {}: {}",
            entry.tool.name(),
            summary(entry.tool.as_ref())
        ));
    }
}

#[async_trait]
impl Scheme for ToolScheme {
    fn name(&self) -> &str {
        "tool"
    }

    async fn resolve(&self, _url: &SchemeUrl, _cx: &SchemeContext) -> Result<Target, ToolError> {
        Ok(Target::Virtual)
    }

    async fn read(&self, url: &SchemeUrl, cx: &SchemeContext) -> Result<SchemeRead, ToolError> {
        if url.path.is_empty() {
            let entries = self.deferred.entries();
            if entries.is_empty() {
                return Ok(SchemeRead::Text("No deferred tools.".into()));
            }
            let mut ungrouped_deferred = Vec::new();
            let mut ungrouped_hidden = Vec::new();
            let mut groups: IndexMap<&str, usize> = IndexMap::new();
            for entry in &entries {
                if let Some(group) = entry.group.as_deref().filter(|g| !g.is_empty()) {
                    *groups.entry(group).or_default() += 1;
                } else if entry.exposure == Exposure::Hidden {
                    ungrouped_hidden.push(entry);
                } else {
                    ungrouped_deferred.push(entry);
                }
            }
            let mut text = format!(
                "{} deferred/hidden tools. Run one with call; read tool://<name> for its arguments, or tool://<group>/ to list a group.",
                entries.len()
            );
            push_entries(&mut text, &ungrouped_deferred);
            for (group, count) in groups {
                text.push_str(&format!(
                    "\n- group {group}/ ({count} tools) — read tool://{group}/ to list"
                ));
            }
            if !ungrouped_hidden.is_empty() {
                text.push_str("\n\nHidden tools:");
                push_entries(&mut text, &ungrouped_hidden);
            }
            return Ok(SchemeRead::Text(text));
        }
        if let Some(group) = url.path.strip_suffix('/') {
            if group.is_empty() {
                return Err(ToolError(
                    "Empty tool group; read tool:// to list available tools and groups.".into(),
                ));
            }
            let mut entries = self.deferred.group(group);
            if entries.is_empty() {
                if let Some(hooks) = self.hooks.get().and_then(Weak::upgrade) {
                    match hooks.load_tool_group(group, cx).await? {
                        GroupLoadOutcome::Unknown => {}
                        GroupLoadOutcome::LoadedDirect(names) => {
                            return Ok(SchemeRead::Text(format!(
                                "Group {group} ({} direct tools — invoke directly by name, no call wrapper needed):\n- {}",
                                names.len(),
                                names.join("\n- ")
                            )));
                        }
                        GroupLoadOutcome::LoadedDeferred => {
                            entries = self.deferred.group(group);
                            if entries.is_empty() {
                                return Ok(SchemeRead::Text(format!(
                                    "Group {group} has no tools."
                                )));
                            }
                        }
                    }
                } else {
                    let loaders = self.deferred.loaders();
                    let mut owned = false;
                    for loader in loaders {
                        if loader.load_group(group, cx).await? {
                            owned = true;
                            break;
                        }
                    }
                    if owned {
                        entries = self.deferred.group(group);
                        if entries.is_empty() {
                            return Ok(SchemeRead::Text(format!("Group {group} has no tools.")));
                        }
                    }
                }
            }
            if entries.is_empty() {
                return Err(ToolError(format!(
                    "No tool group named {group}; read tool:// to list available tools and groups."
                )));
            }
            let mut text = format!(
                "Group {group} ({} tools). Read tool://<name> for arguments, then invoke with call.",
                entries.len()
            );
            let refs: Vec<&DeferredEntry> = entries.iter().collect();
            push_entries(&mut text, &refs);
            return Ok(SchemeRead::Text(text));
        }
        let name = &url.path;
        let entry = self.deferred.get(name).ok_or_else(|| {
            ToolError(format!(
                "No deferred tool named {name}; read tool:// to list them."
            ))
        })?;
        let tool = &entry.tool;
        let mut text = format!("# {}\n\n{}", tool.name(), tool.description());
        let guidelines = tool.prompt_guidelines();
        if !guidelines.is_empty() {
            text.push_str("\n\nGuidelines:");
            for guideline in guidelines {
                text.push_str(&format!("\n- {guideline}"));
            }
        }
        let parameters = serde_json::to_string(tool.parameters())
            .map_err(|error| ToolError(error.to_string()))?;
        let name =
            serde_json::to_string(tool.name()).map_err(|error| ToolError(error.to_string()))?;
        text.push_str(&format!(
            "\n\nArguments (JSON Schema):\n{parameters}\n\nRun it: call {{\"tool\": {name}, \"args\": {{ … }}}}"
        ));
        if text.len() > MAX_TOOL_DOC_BYTES {
            let end = crate::tools::truncate::floor_char_boundary(&text, MAX_TOOL_DOC_BYTES);
            text.truncate(end);
            text.push_str("\n… [tool documentation truncated]");
        }
        Ok(SchemeRead::Text(text))
    }

    async fn write(
        &self,
        _url: &SchemeUrl,
        _content: &str,
        _cx: &SchemeContext,
    ) -> Result<String, ToolError> {
        Err(ToolError(
            "tool:// is read-only; run a deferred tool with call.".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axo_agent::{Tool, ToolContext, ToolOutput};
    use serde_json::{Value, json};

    use super::*;
    use crate::tools::ToolGroupLoader;

    struct DummyTool {
        name: &'static str,
        description: String,
        params: Value,
    }

    #[async_trait]
    impl Tool for DummyTool {
        fn name(&self) -> &str {
            self.name
        }
        fn description(&self) -> &str {
            &self.description
        }
        fn parameters(&self) -> &Value {
            &self.params
        }
        async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
            Ok(ToolOutput::default())
        }
    }

    struct StubLoader {
        deferred: Arc<Deferred>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl ToolGroupLoader for StubLoader {
        async fn load_group(&self, group: &str, _cx: &SchemeContext) -> Result<bool, ToolError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            match group {
                "cold" => {
                    self.deferred.set(vec![DeferredEntry::new(
                        Arc::new(DummyTool {
                            name: "cold_tool",
                            description: "Loaded lazily".into(),
                            params: json!({"type": "object"}),
                        }),
                        Exposure::Hidden,
                        Some("cold".into()),
                    )]);
                    Ok(true)
                }
                "empty" => Ok(true),
                _ => Ok(false),
            }
        }
    }

    fn cx() -> SchemeContext {
        SchemeContext {
            session_id: "t".into(),
            root_session_id: "t".into(),
            session_dir: "/x".into(),
            cwd: "/x".into(),
        }
    }

    fn url(path: &str) -> SchemeUrl {
        SchemeUrl {
            scheme: "tool".into(),
            path: path.into(),
        }
    }

    #[tokio::test]
    async fn empty_group_is_rejected_and_ignored_in_index() {
        let deferred = Arc::new(Deferred::default());
        let loader = Arc::new(StubLoader {
            deferred: deferred.clone(),
            calls: AtomicUsize::new(0),
        });
        deferred.set_loaders(vec![loader.clone()]);
        deferred.set(vec![DeferredEntry::new(
            Arc::new(DummyTool {
                name: "empty_grp_tool",
                description: "Should appear ungrouped".into(),
                params: json!({"type": "object"}),
            }),
            Exposure::Deferred,
            Some(String::new()),
        )]);
        let scheme = ToolScheme::new(deferred);

        let err = scheme.read(&url("/"), &cx()).await.unwrap_err();
        assert!(err.0.contains("Empty tool group"), "{}", err.0);
        assert_eq!(loader.calls.load(Ordering::Relaxed), 0);

        let SchemeRead::Text(index) = scheme.read(&url(""), &cx()).await.unwrap() else {
            panic!("expected text");
        };
        assert!(
            index.contains("- empty_grp_tool: Should appear ungrouped"),
            "{index}"
        );
        assert!(!index.contains("group /"), "{index}");
    }

    #[tokio::test]
    async fn tool_group_loader_populates_and_handles_empty_or_unknown() {
        let deferred = Arc::new(Deferred::default());
        let loader = Arc::new(StubLoader {
            deferred: deferred.clone(),
            calls: AtomicUsize::new(0),
        });
        deferred.set_loaders(vec![loader]);
        let scheme = ToolScheme::new(deferred);

        let SchemeRead::Text(cold) = scheme.read(&url("cold/"), &cx()).await.unwrap() else {
            panic!("expected text");
        };
        assert!(cold.contains("Group cold (1 tools)"), "{cold}");
        assert!(cold.contains("- cold_tool: Loaded lazily"), "{cold}");

        let SchemeRead::Text(empty) = scheme.read(&url("empty/"), &cx()).await.unwrap() else {
            panic!("expected text");
        };
        assert_eq!(empty, "Group empty has no tools.");

        let err = scheme.read(&url("missing/"), &cx()).await.unwrap_err();
        assert!(err.0.contains("No tool group named missing"), "{}", err.0);
    }

    #[tokio::test]
    async fn oversized_tool_doc_truncates_on_utf8_boundary() {
        let deferred = Arc::new(Deferred::default());
        deferred.set(vec![DeferredEntry::new(
            Arc::new(DummyTool {
                name: "huge",
                description: "é".repeat(MAX_TOOL_DOC_BYTES),
                params: json!({"type": "object"}),
            }),
            Exposure::Deferred,
            None,
        )]);
        let scheme = ToolScheme::new(deferred);
        let SchemeRead::Text(doc) = scheme.read(&url("huge"), &cx()).await.unwrap() else {
            panic!("expected text");
        };
        assert!(doc.ends_with("\n… [tool documentation truncated]"));
        let prefix = doc
            .strip_suffix("\n… [tool documentation truncated]")
            .unwrap();
        assert!(prefix.len() <= MAX_TOOL_DOC_BYTES);
    }
}
