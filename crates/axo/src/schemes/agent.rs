//! `agent://<name>`: an exact lookup, not a listing of hidden definitions.

use std::sync::Arc;

use async_trait::async_trait;
use axo_agent::ToolError;

use super::{Scheme, SchemeContext, SchemeRead, SchemeUrl, Target};
use crate::context::agents::{AgentDef, TeamMember};
use crate::context::definitions::LiveDefinitions;
use crate::jobs::{JobId, Namespace};

pub(crate) struct AgentScheme {
    definitions: Arc<LiveDefinitions>,
}

impl AgentScheme {
    pub(crate) fn new(definitions: Arc<LiveDefinitions>) -> Self {
        Self { definitions }
    }
}

#[async_trait]
impl Scheme for AgentScheme {
    fn name(&self) -> &str {
        "agent"
    }

    fn prompt_doc(&self) -> &str {
        "agent://<name> identifies a registered agent or team. Read for a summary; if spawn is available, pass the reference directly as agent."
    }

    async fn resolve(&self, _url: &SchemeUrl, _cx: &SchemeContext) -> Result<Target, ToolError> {
        Ok(Target::Virtual)
    }

    async fn read(&self, url: &SchemeUrl, _cx: &SchemeContext) -> Result<SchemeRead, ToolError> {
        // The URL is already parsed; its path is the bare catalog name, never re-stripped.
        let name = url.path.as_str();
        if name.is_empty() {
            return Err(ToolError(
                "Use agent://<name> to inspect a registered agent or team.".into(),
            ));
        }
        // Old spawn receipts in saved conversations point here.
        let head = name.split_once('/').map_or(name, |(head, _)| head);
        if JobId::parse(head).is_some_and(|id| id.ns == Namespace::Agent) {
            return Err(ToolError(format!(
                "For a spawned agent, read proc://{name}"
            )));
        }

        let defs = self.definitions.get();
        // A summary describes eligibility only; it grants no permission to spawn.
        let definition = defs.agent_def(name).filter(|def| def.allows_subagent());
        let (kind, description, roster) = match definition {
            Some(AgentDef::Agent(spec)) => ("Agent", &spec.description, None),
            Some(AgentDef::Team(team)) => ("Team", &team.description, Some(&team.members)),
            None => {
                return Err(ToolError(format!(
                    "No spawnable agent or team named {name}"
                )));
            }
        };
        let mut lines = vec![format!("# {kind}: {name}")];
        if !description.is_empty() {
            lines.push(description.clone());
        }
        if let Some(members) = roster {
            let names = members
                .iter()
                .map(TeamMember::roster_name)
                .collect::<Vec<_>>();
            lines.push(format!("Members: {}", names.join(", ")));
        }
        lines.push(format!(
            r#"Example if available: spawn {{"agent":"agent://{name}","task":"…"}}"#
        ));
        Ok(SchemeRead::Text(lines.join("\n")))
    }
}
