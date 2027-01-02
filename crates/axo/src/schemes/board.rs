//! `board://`: read-only view of the session Board and shared `# team` channel history.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use axo_agent::ToolError;
use axo_ai::now_ms;

use super::proc::format_child_inline;
use super::{Scheme, SchemeContext, SchemeRead, SchemeUrl, Target};
use crate::coordination::RoomScope;
use crate::jobs::JobKind;
use crate::session::children::{OwnedTeam, SessionTable};
use crate::session::coordination::parse_team_id;

pub(crate) struct BoardScheme {
    root_session_id: String,
    /// `Some((owner_session_id, team_id))` for team members; `None` for spawners/root.
    team: Option<(String, String)>,
    sessions: Arc<SessionTable>,
}

impl BoardScheme {
    pub(crate) fn new(
        root_session_id: String,
        team: Option<(String, String)>,
        sessions: Arc<SessionTable>,
    ) -> Self {
        Self {
            root_session_id,
            team,
            sessions,
        }
    }

    fn team_members_line(&self, scope: &RoomScope) -> Option<String> {
        let RoomScope::Team {
            owner_session_id,
            team_id,
            ..
        } = scope
        else {
            return None;
        };
        let roster = self.sessions.team_roster(owner_session_id, team_id)?;
        let jobs_by_session: HashMap<String, crate::jobs::JobInfo> = self
            .sessions
            .registry(owner_session_id)
            .map(|registry| {
                registry
                    .list()
                    .into_iter()
                    .filter_map(|job| match &job.kind {
                        JobKind::Child { session_id, .. } => Some((session_id.clone(), job)),
                        _ => None,
                    })
                    .collect()
            })
            .unwrap_or_default();
        let now = now_ms();
        let summary = roster
            .roster
            .iter()
            .map(|entry| {
                let status = jobs_by_session
                    .get(&entry.session_id)
                    .and_then(|job| format_child_inline(job, &self.sessions, now))
                    .unwrap_or_else(|| "idle".to_owned());
                format!("{}: {status}", entry.name)
            })
            .collect::<Vec<_>>()
            .join(", ");
        (!summary.is_empty()).then(|| format!("Members: {summary}"))
    }
}

#[async_trait]
impl Scheme for BoardScheme {
    fn name(&self) -> &str {
        "board"
    }

    fn prompt_doc(&self) -> &str {
        "board://: session Board history; board://team (or board://<team_id>): shared # team channel history."
    }

    async fn resolve(&self, _url: &SchemeUrl, _cx: &SchemeContext) -> Result<Target, ToolError> {
        Ok(Target::Virtual)
    }

    async fn read(&self, url: &SchemeUrl, cx: &SchemeContext) -> Result<SchemeRead, ToolError> {
        let log = self
            .sessions
            .coordination(&self.root_session_id)
            .ok_or_else(|| ToolError("Board history is unavailable for this session.".into()))?;

        let scope = if url.path.is_empty() {
            RoomScope::Board
        } else if url.path == "team" {
            if let Some((owner, team_id)) = self.team.as_ref() {
                log.find_team_scope(team_id, owner)
                    .unwrap_or_else(|| RoomScope::Team {
                        owner_session_id: owner.clone(),
                        team_id: team_id.clone(),
                        name: None,
                    })
            } else {
                match self.sessions.resolve_owned_team(&cx.session_id) {
                    OwnedTeam::None => {
                        return Err(ToolError(
                            "This session is not in a team. Use board://<team_id>.".into(),
                        ));
                    }
                    OwnedTeam::One(record) => RoomScope::Team {
                        owner_session_id: record.owner_session_id,
                        team_id: record.team_id,
                        name: record.name,
                    },
                    OwnedTeam::Many(ids) => {
                        return Err(ToolError(format!(
                            "Multiple teams exist ({}); specify board://<team_id>.",
                            ids.join(", ")
                        )));
                    }
                }
            }
        } else if let Some(team_id) = parse_team_id(&url.path) {
            log.find_team_scope(team_id, &cx.session_id)
                .ok_or_else(|| ToolError(format!("No team found for board://{team_id}.")))?
        } else {
            return Err(ToolError(format!(
                "Unsupported board:// path: {}. Use board://, board://team, or board://<team_id>.",
                url.path
            )));
        };

        let text = log.read_room_text(&scope);
        let Some(members_line) = self.team_members_line(&scope) else {
            return Ok(SchemeRead::Text(text));
        };
        if let Some((first, rest)) = text.split_once('\n') {
            Ok(SchemeRead::Text(format!("{first}\n{members_line}\n{rest}")))
        } else {
            Ok(SchemeRead::Text(format!("{text}\n{members_line}")))
        }
    }
}
