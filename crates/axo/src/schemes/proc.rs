//! `proc://`: lists and inspects the session's background jobs, including child status,
//! results and projected transcripts.

use std::sync::Arc;

use async_trait::async_trait;
use axo_agent::ToolError;
use serde_json::Value;

use super::{Scheme, SchemeContext, SchemeUrl, Target};
use crate::context::conversation::{ToolDetail, lowered, render_conversation};
use crate::jobs::child::{ChildMessage, current_run_text, last_result, turns};
use crate::jobs::{JobId, JobInfo, JobKind, JobRegistry, JobStatus, Namespace, headline};
use crate::session::children::{ChildLog, SessionTable};
use crate::store::SessionStore;

pub(crate) struct ProcScheme {
    jobs: Arc<JobRegistry>,
    sessions: Arc<SessionTable>,
    store: Arc<dyn SessionStore>,
}

impl ProcScheme {
    pub(crate) fn new(
        jobs: Arc<JobRegistry>,
        sessions: Arc<SessionTable>,
        store: Arc<dyn SessionStore>,
    ) -> Self {
        Self {
            jobs,
            sessions,
            store,
        }
    }

    fn job(&self, id: JobId) -> Result<(JobInfo, Option<String>), ToolError> {
        self.jobs
            .get(id)
            .ok_or_else(|| ToolError(format!("No job {id}")))
    }

    async fn status(&self, job: &JobInfo, pending: Option<String>) -> String {
        match &job.kind {
            JobKind::Command {
                command: label,
                artifact,
                ..
            }
            | JobKind::Script {
                label, artifact, ..
            } => {
                let title = if matches!(job.kind, JobKind::Script { .. }) {
                    "Script"
                } else {
                    "Command"
                };
                let mut text = format!(
                    "Job: {}\n{title}: {label}\nStatus: {}\nOutput: artifact://{artifact}",
                    job.id,
                    job.status.label()
                );
                if let Some(result) = &pending {
                    text.push_str("\n\nResult:\n");
                    text.push_str(result);
                }
                text
            }
            JobKind::Child {
                session_id,
                agent,
                model,
                team,
                ..
            } => {
                let mut text = format!(
                    "Job: {}\nAgent: {}",
                    job.id,
                    agent.as_deref().unwrap_or("subagent"),
                );
                if let Some(team) = team {
                    text.push_str(&format!("\nTeam: {} ({})", team.id, team.member));
                }
                text.push_str(&format!(
                    "\nModel: {model}\nSession: {session_id}\nStatus: {}",
                    job.status.label()
                ));
                let log = self.child_log(job).await;
                child_details(&mut text, job.status, log, pending);
                text
            }
        }
    }

    /// The child's log, located through its registry row; no global lookup or revival.
    async fn child_log(&self, job: &JobInfo) -> Result<ChildLog, ToolError> {
        let JobKind::Child {
            session_id, path, ..
        } = &job.kind
        else {
            return Err(ToolError(format!("No job {}", job.id)));
        };
        self.sessions
            .child_log(&*self.store, session_id, path)
            .await
            .map_err(|error| ToolError(error.to_string()))
    }
}

/// The paths `proc://` serves; anything else is rejected.
enum ProcPath {
    List,
    Job(JobId),
    Result(JobId, Option<String>),
    Transcript(JobId),
}

fn parse(path: &str) -> Option<ProcPath> {
    if path.is_empty() {
        return Some(ProcPath::List);
    }
    let (head, rest) = match path.split_once('/') {
        Some((head, rest)) => (head, Some(rest)),
        None => (path, None),
    };
    let id = JobId::parse(head)?;
    let Some(rest) = rest else {
        return Some(ProcPath::Job(id));
    };
    if id.ns != Namespace::Agent {
        return None;
    }
    match rest {
        "result" | "result/" => Some(ProcPath::Result(id, None)),
        "transcript" => Some(ProcPath::Transcript(id)),
        rest => rest
            .strip_prefix("result/")
            .map(|pointer| ProcPath::Result(id, Some(pointer.to_owned()))),
    }
}

fn unsupported(url: &SchemeUrl) -> ToolError {
    ToolError(format!(
        "Unsupported proc:// path: {}. Use proc://, proc://<id>, proc://agent_N/result[/<json-pointer>] or proc://agent_N/transcript.",
        url.path
    ))
}

fn list(jobs: &[JobInfo]) -> String {
    if jobs.is_empty() {
        return "No background jobs.".into();
    }
    jobs.iter()
        .map(|job| match &job.kind {
            JobKind::Command { command, .. } => {
                format!("{}  {}  {}", job.id, job.status.label(), headline(command))
            }
            JobKind::Script { label, .. } => format!(
                "{}  {}  script: {}",
                job.id,
                job.status.label(),
                headline(label)
            ),
            JobKind::Child {
                agent, model, team, ..
            } => {
                let name = team
                    .as_ref()
                    .map(|team| format!("{} of {}", team.member, team.id));
                format!(
                    "{}  {}  {}  {}",
                    job.id,
                    job.status.label(),
                    name.as_deref()
                        .unwrap_or_else(|| agent.as_deref().unwrap_or("subagent")),
                    model
                )
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Projects `pointer` out of a child result. The value is the parent's copy for the matching
/// run, else the yield recovered from the child log; only an untyped result parses its text,
/// so a yielded JSON-looking string stays a string whether or not the parent has published it.
fn project(
    id: JobId,
    parent: Option<Value>,
    result: ChildMessage,
    pointer: &str,
) -> Result<String, ToolError> {
    let value = match parent.or(result.value) {
        Some(value) => value,
        None => serde_json::from_str::<Value>(&result.text).map_err(|_| {
            ToolError(format!(
                "{id}'s result is not JSON; read proc://{id}/result"
            ))
        })?,
    };
    let value = value
        .pointer(&format!("/{pointer}"))
        .ok_or_else(|| ToolError(format!("No value at /{pointer} in {id}'s result")))?;
    match value {
        Value::String(text) => Ok(text.clone()),
        value => serde_json::to_string_pretty(value).map_err(|error| ToolError(error.to_string())),
    }
}

/// Appends a child's turns and output from its log, then any pending text not already shown.
fn child_details(
    text: &mut String,
    status: JobStatus,
    log: Result<ChildLog, ToolError>,
    pending: Option<String>,
) {
    let mut shown = None;
    match log {
        Ok(log) => {
            text.push_str(&format!("\nTurns: {}", turns(log.entries())));
            if status == JobStatus::Running
                && let Some(latest) = current_run_text(log.entries())
            {
                text.push_str("\n\nLatest output:\n");
                text.push_str(&latest);
                shown = Some(latest);
            } else if let Some(result) = last_result(log.entries(), log.output_schema()) {
                text.push_str(if result.partial {
                    "\n\nResult (partial: turn budget exhausted):\n"
                } else {
                    "\n\nResult:\n"
                });
                text.push_str(&result.text);
                shown = Some(result.text);
            }
        }
        Err(error) => text.push_str(&format!("\nChild log unavailable: {error}")),
    }
    if let Some(pending) = pending.filter(|pending| shown.as_ref() != Some(pending)) {
        text.push_str("\n\nPending message:\n");
        text.push_str(&pending);
    }
}

#[async_trait]
impl Scheme for ProcScheme {
    fn name(&self) -> &str {
        "proc"
    }

    fn prompt_doc(&self) -> &str {
        "proc:// background jobs and subagents: read proc:// lists them, proc://bg_N or proc://agent_N shows one's status, proc://agent_N/result (or proc://agent_N/result/<json-pointer>) a subagent's full result, proc://agent_N/transcript its conversation (read ranges with a selector, e.g. proc://agent_N/transcript:-50). Message a subagent with send; stop a job with kill."
    }

    async fn resolve(&self, _url: &SchemeUrl, _cx: &SchemeContext) -> Result<Target, ToolError> {
        Ok(Target::Virtual)
    }

    async fn read(&self, url: &SchemeUrl, _cx: &SchemeContext) -> Result<String, ToolError> {
        match parse(&url.path).ok_or_else(|| unsupported(url))? {
            ProcPath::List => Ok(list(&self.jobs.list())),
            ProcPath::Job(id) => {
                let (job, pending) = self.job(id)?;
                Ok(self.status(&job, pending).await)
            }
            ProcPath::Result(id, pointer) => {
                let (job, _) = self.job(id)?;
                let log = self.child_log(&job).await?;
                let result = last_result(log.entries(), log.output_schema()).ok_or_else(|| {
                    ToolError(format!(
                        "{id} has no result yet (status: {})",
                        job.status.label()
                    ))
                })?;
                let Some(pointer) = pointer else {
                    return Ok(result.text);
                };
                let parent = self.jobs.child_result_value(id, result.run_id.as_deref());
                project(id, parent, result, &pointer)
            }
            ProcPath::Transcript(id) => {
                let (job, _) = self.job(id)?;
                let log = self.child_log(&job).await?;
                // ponytail: every read renders the whole transcript (and re-reads a parked
                // child's file) before the read tool pages it; cache the text per child
                // revision if long transcripts page slowly.
                let text = render_conversation(&lowered(&log.messages()), ToolDetail::OneLine);
                Ok(if text.is_empty() {
                    "(no messages yet)".into()
                } else {
                    text
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn result(text: &str, value: Option<Value>) -> ChildMessage {
        ChildMessage {
            run_id: Some("run".into()),
            text: text.into(),
            is_error: false,
            partial: false,
            note: false,
            usage: None,
            value,
        }
    }

    #[test]
    fn typed_json_looking_string_stays_a_string() {
        let id = JobId::parse("agent_1").unwrap();
        let typed = || result(r#"{"key":1}"#, Some(json!(r#"{"key":1}"#)));
        // Before the parent publishes: only the log's recovered yield.
        assert!(project(id, None, typed(), "key").is_err());
        // After: the parent's copy for the matching run.
        assert!(project(id, Some(json!(r#"{"key":1}"#)), typed(), "key").is_err());
        // An untyped answer with the same text parses as JSON.
        assert_eq!(
            project(id, None, result(r#"{"key":1}"#, None), "key").unwrap(),
            "1"
        );
    }
}
