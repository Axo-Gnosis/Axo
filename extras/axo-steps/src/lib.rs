//! Optional execution-checklist tool for `axo` hosts.
//!
//! Registers a `HostTool` named [`TOOL_NAME`] (`"steps"`) that validates a full ordered
//! checklist and records it via [`axo::SessionTools::set_steps`] as a branch-scoped
//! [`axo::Entry::Steps`] snapshot. Hosts opt in with `axo_steps::host_tool()` and can
//! include [`prompt_section()`] in their session prompt guidance.

use std::sync::Arc;

use async_trait::async_trait;
use axo::{HostTool, SessionTools, StepItem};
use axo_agent::{Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::UserBlock;
use serde::Deserialize;
use serde_json::{Value, json};

/// Model-facing tool name registered by [`host_tool`].
pub const TOOL_NAME: &str = "steps";

/// Maximum items accepted in one checklist snapshot.
pub const MAX_STEPS: usize = 12;

/// Returns a [`HostTool`] that exposes [`TOOL_NAME`] directly on every session.
pub fn host_tool() -> HostTool {
    HostTool::direct(Arc::new(|tools: &Arc<SessionTools>| {
        Arc::new(StepsTool::new(Arc::clone(tools))) as Arc<dyn Tool>
    }))
}

/// Default host-agnostic prompt guidance describing when and how to use [`TOOL_NAME`].
pub fn prompt_section() -> &'static str {
    "Use the `steps` tool on multi-step work (3+ distinct phases) to publish and update a short checklist of your progress. \
Send the full ordered list on every call, batched in parallel with the first real tool call of each phase so it adds no extra turn. \
Skip `steps` for 1-2 step edits, pure questions, or open-ended exploration where the steps are not yet known. \
Mark every step done (or skipped/failed) right before your final reply."
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StepsRequest {
    steps: Vec<StepItem>,
}

struct StepsTool {
    tools: Arc<SessionTools>,
    parameters: Value,
}

impl StepsTool {
    fn new(tools: Arc<SessionTools>) -> Self {
        let parameters = json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["steps"],
            "properties": {
                "steps": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": MAX_STEPS,
                    "description": "Full ordered checklist replacing any previous list for the current work.",
                    "items": {
                        "type": "object",
                        "additionalProperties": false,
                        "required": ["title", "status"],
                        "properties": {
                            "title": {
                                "type": "string",
                                "minLength": 1,
                                "description": "Short imperative step title (2-6 words), plain user-facing wording."
                            },
                            "status": {
                                "type": "string",
                                "enum": ["pending", "in_progress", "done", "skipped", "failed"]
                            }
                        }
                    }
                }
            }
        });
        Self { tools, parameters }
    }
}

#[async_trait]
impl Tool for StepsTool {
    fn name(&self) -> &str {
        TOOL_NAME
    }

    fn description(&self) -> &str {
        "Publish or update the live checklist of steps (1 to 12 items; use for multi-step work with 3+ phases). Always send the full ordered list, batched in parallel with the first tool call of the step you are starting, and mark all steps done before your final reply."
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let request: StepsRequest =
            serde_json::from_value(Value::Object(cx.call.arguments.clone()))
                .map_err(|err| ToolError(format!("invalid steps arguments: {err}")))?;

        if request.steps.is_empty() {
            return Err(ToolError("steps must contain at least one item".into()));
        }
        if request.steps.len() > MAX_STEPS {
            return Err(ToolError(format!(
                "steps may contain at most {MAX_STEPS} items"
            )));
        }

        for (idx, step) in request.steps.iter().enumerate() {
            if step.title.trim().is_empty() {
                return Err(ToolError(format!("step {} has an empty title", idx + 1)));
            }
        }

        self.tools
            .set_steps(Some(&cx.call.id), request.steps)
            .await
            .map_err(|err| ToolError(err.to_string()))?;

        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: "OK".to_owned(),
            }],
            details: None,
            ..ToolOutput::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axo::{
        Axo, Entry, JsonlStore, ProjectAccess, Registrations, SessionOptions, StaticEnv, StepStatus,
    };
    use axo_agent::AgentMessage;
    use axo_ai::Message;
    use axo_ai::testing::{reply_text, reply_tool_calls, serve_scripted};
    use axo_ai::{
        FileCredentialStore, Models, ModelsConfig, ModelsOptions, ScriptedApi, ScriptedTurn,
    };
    use std::collections::BTreeMap;
    use tempfile::tempdir;

    #[tokio::test]
    async fn steps_tool_records_entry_with_call_id_and_rejects_invalid() {
        let dir = tempdir().unwrap();
        let config = ModelsConfig::parse_jsonc(
            &json!({"providers": {"test": {
                "api": "openai-completions",
                "baseUrl": "http://127.0.0.1:9/v1",
                "models": [{"id": "m"}],
            }}})
            .to_string(),
        )
        .unwrap();
        let models = Arc::new(
            Models::load(ModelsOptions {
                http_client: None,
                websocket_client: None,
                cache_dir: None,
                config,
                extended_context: false,
                credentials: Arc::new(FileCredentialStore::new(dir.path().join("auth.json"))),
            })
            .await
            .unwrap(),
        );
        let turns = vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    "tc_steps_1",
                    TOOL_NAME,
                    json!({
                        "steps": [
                            { "title": "Read files", "status": "in_progress" },
                            { "title": "Apply edit", "status": "pending" }
                        ]
                    }),
                ),
                ("tc_steps_bad", TOOL_NAME, json!({ "steps": [] })),
            ])),
            ScriptedTurn::Reply(reply_text("All done.")),
        ];
        serve_scripted(&models, Arc::new(ScriptedApi::new(turns)));

        let store = Arc::new(JsonlStore::new(dir.path().join("sessions")));
        let axo = Axo::builder(models, store)
            .cache_dir(dir.path().join("cache"))
            .build();
        let cwd = dir.path().join("work");
        std::fs::create_dir_all(&cwd).unwrap();
        let session = axo
            .create_session(SessionOptions {
                cwd,
                model: Some("test/m".into()),
                project_access: Some(ProjectAccess::Ignore),
                exec_env: Some(Arc::new(StaticEnv(Arc::new(BTreeMap::new())))),
                host: Registrations {
                    tools: vec![host_tool()],
                    ..Default::default()
                },
                ..Default::default()
            })
            .await
            .unwrap();

        session.prompt("do it").await.unwrap();
        let attached = session.attach(None).await;
        let step_entries: Vec<_> = attached
            .missed
            .iter()
            .filter_map(|seq| match &*seq.entry {
                Entry::Steps { call_id, steps, .. } => Some((call_id.clone(), steps.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(step_entries.len(), 1);
        assert_eq!(step_entries[0].0.as_deref(), Some("tc_steps_1"));
        assert_eq!(
            step_entries[0].1,
            vec![
                StepItem {
                    title: "Read files".into(),
                    status: StepStatus::InProgress
                },
                StepItem {
                    title: "Apply edit".into(),
                    status: StepStatus::Pending
                },
            ]
        );
        let bad_result = attached.missed.iter().find_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(tr)),
                ..
            } if tr.tool_call_id == "tc_steps_bad" => Some(tr.is_error),
            _ => None,
        });
        assert_eq!(
            bad_result,
            Some(true),
            "empty steps payload must record an error ToolResult"
        );
        session.shutdown().await;
    }
}
