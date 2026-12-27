//! `send`: messages a subagent, parent, team channel, or active descendants on the session Board.

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use axo_agent::{Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::UserBlock;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::coordination::SendReceipt;
use crate::jobs::JobRegistry;
use crate::session::children::SessionTable;
use crate::session::{AgentRoutes, coordination};

pub(crate) const SEND: &str = "send";

#[derive(Deserialize)]
struct SendArgs {
    #[serde(default)]
    to: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    steer: bool,
    #[serde(default)]
    wake: Option<Vec<String>>,
}

pub(crate) struct SendTool {
    jobs: Arc<JobRegistry>,
    sessions: Arc<SessionTable>,
    routes: AgentRoutes,
    parameters: Value,
}

impl SendTool {
    pub(crate) fn new(
        jobs: Arc<JobRegistry>,
        sessions: Arc<SessionTable>,
        routes: AgentRoutes,
    ) -> Self {
        Self {
            jobs,
            sessions,
            routes,
            parameters: json!({
                "type": "object",
                "properties": {
                    "to": {"type": "string"},
                    "message": {"type": "string"},
                    "steer": {"type": "boolean", "default": false},
                    "wake": { "type": "array", "items": { "type": "string" } }
                },
                "required": ["to", "message"],
                "additionalProperties": false
            }),
        }
    }
}

#[async_trait]
impl Tool for SendTool {
    fn name(&self) -> &str {
        SEND
    }

    fn description(&self) -> &str {
        "Message an agent (agent_N, \"parent\"), team channel (team_N / \"team\"), or all active descendants on the session Board (\"all\"). By default messages deliver as mail between steps, waking waiting or Idle agents; pass steer: true (owned targets) to interrupt mid-step after current tools. Use to: \"parent\" for mid-run updates, escalations, or results from peer-woken turns (your final reply on a parent-assigned turn already reports to parent). On team channels, omit wake for an FYI (delivered on catch-up); pass wake: [\"name\"] to wake/revive members, or [\"team\"] to wake all teammates."
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    fn output_schema(&self) -> Option<&Value> {
        static SCHEMA: LazyLock<Value> = LazyLock::new(super::result_schema::<SendReceipt>);
        Some(&SCHEMA)
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let args: SendArgs = serde_json::from_value(Value::Object(cx.call.arguments.clone()))
            .map_err(|error| ToolError(format!("invalid send arguments: {error}")))?;
        let call_id = Some(cx.parent.as_deref().unwrap_or(&cx.call.id).to_owned());
        let receipt = coordination::send(
            &self.jobs,
            &self.sessions,
            &self.routes,
            &args.to,
            &args.message,
            args.steer,
            args.wake,
            call_id,
        )
        .await
        .map_err(|error| ToolError(error.to_string()))?;
        let text = receipt.text();
        let receipt = json!(receipt);
        Ok(ToolOutput {
            content: vec![UserBlock::Text { text }],
            structured_content: cx.parent.is_some().then(|| receipt.clone()),
            details: Some(receipt),
            ..ToolOutput::default()
        })
    }
}
