//! `kill`: stops a background job, a subagent's run, or every running member of a team.

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use axo_agent::{Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::UserBlock;
use serde_json::{Value, json};

use crate::coordination::KillReceipt;
use crate::jobs::{JobId, Killer};
use crate::session::coordination::parse_team_id;
use crate::tools::SessionTools;

pub(crate) const KILL: &str = "kill";

pub(crate) struct KillTool {
    tools: Arc<SessionTools>,
    parameters: Value,
}

impl KillTool {
    pub(crate) fn new(tools: Arc<SessionTools>) -> Self {
        Self {
            tools,
            parameters: json!({
                "type": "object",
                "properties": {"id": {"type": "string"}},
                "required": ["id"],
                "additionalProperties": false
            }),
        }
    }
}

#[async_trait]
impl Tool for KillTool {
    fn name(&self) -> &str {
        KILL
    }

    fn description(&self) -> &str {
        "Stop a background job (bg_N), a subagent's run (agent_N), or a team (team_N). List them with read proc://."
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    fn output_schema(&self) -> Option<&Value> {
        static SCHEMA: LazyLock<Value> = LazyLock::new(super::result_schema::<KillReceipt>);
        Some(&SCHEMA)
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let raw_id = cx
            .call
            .arguments
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("");
        let (id, stopping, text) = if let Some(team_id) = parse_team_id(raw_id) {
            let count = self
                .tools
                .runner
                .jobs
                .kill_team(team_id)
                .ok_or_else(|| ToolError(format!("No team {team_id}")))?;
            let stopping = count > 0;
            let text = if stopping {
                format!("Stopping {team_id} ({count} running).")
            } else {
                format!("{team_id} has no running members.")
            };
            (team_id.to_owned(), stopping, text)
        } else {
            let id = JobId::parse(raw_id).ok_or_else(|| {
                ToolError(format!(
                    "{raw_id} is not a job or team id; use bg_N, agent_N, or team_N"
                ))
            })?;
            let stopping = self.tools.runner.jobs.kill(id, Killer::Model);
            let text = if stopping {
                format!("Stopping {id}.")
            } else {
                format!("{id} is not running.")
            };
            (id.to_string(), stopping, text)
        };
        let receipt = json!(KillReceipt { id, stopping });
        Ok(ToolOutput {
            content: vec![UserBlock::Text { text }],
            structured_content: cx.parent.is_some().then(|| receipt.clone()),
            details: Some(receipt),
            ..ToolOutput::default()
        })
    }
}
