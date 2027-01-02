//! `proc://`: lists and inspects the session's background jobs, including child status,
//! results and projected transcripts.

use std::fmt::Write as _;
use std::sync::Arc;

use async_trait::async_trait;
use axo_agent::ToolError;
use axo_ai::now_ms;
use serde_json::Value;

use super::{Scheme, SchemeContext, SchemeRead, SchemeUrl, Target};
use crate::context::conversation::{ToolDetail, lowered, render_conversation};
use crate::jobs::child::{ChildMessage, current_run_text, last_result, turns};
use crate::jobs::{
    ChildProgress, CommandExit, JobId, JobInfo, JobKind, JobRegistry, JobStatus, Killer, Namespace,
    Promotion, ScriptExit, ToolActivity, headline,
};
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
        let now = now_ms();
        let JobInfo {
            id,
            status,
            started_at,
            kind,
            ..
        } = job;
        match kind {
            JobKind::Command {
                command,
                tool,
                cwd,
                output,
                promotion,
                ended_at,
                exit,
                ..
            } => {
                let mut text = format!("Job: {id}\nCommand: {command}");
                if tool != "bash" {
                    let _ = write!(text, "\nTool: {tool}");
                }
                let _ = write!(text, "\nCwd: {}", cwd.display());
                format_bg_status(
                    &mut text,
                    *status,
                    *started_at,
                    *ended_at,
                    now,
                    *promotion,
                    exit.as_ref().map(format_command_exit),
                    *output,
                    pending.as_deref(),
                );
                text
            }
            JobKind::Script {
                label,
                output,
                promotion,
                ended_at,
                exit,
                ..
            } => {
                let mut text = format!("Job: {id}\nScript: {label}");
                format_bg_status(
                    &mut text,
                    *status,
                    *started_at,
                    *ended_at,
                    now,
                    *promotion,
                    exit.as_ref().map(format_script_exit),
                    *output,
                    pending.as_deref(),
                );
                text
            }
            JobKind::Child {
                session_id,
                agent,
                model,
                team,
                progress,
                unread_mail,
                stopped,
                ..
            } => {
                let (queued_steers, queued_follow_ups, active_jobs) =
                    child_live_details(&self.sessions, session_id);
                let mut text = format!(
                    "Job: {id}\nAgent: {}",
                    agent.as_deref().unwrap_or("subagent"),
                );
                if let Some(team) = team {
                    let _ = write!(text, "\nTeam: {} ({})", team.id, team.member);
                }
                let _ = write!(text, "\nModel: {model}\nSession: {session_id}");
                let label = child_status_label(*status, *stopped);
                if status.is_active() {
                    let _ = write!(
                        text,
                        "\nStatus: {label} ({})",
                        format_elapsed(*started_at, None, now)
                    );
                } else {
                    let _ = write!(text, "\nStatus: {label}");
                }
                let mut printed_turns = false;
                if let Some(progress) = progress {
                    let ChildProgress {
                        turns: turn_count,
                        max_turns,
                        wrapping_up,
                        yield_failures,
                        tools,
                        waiting,
                        ..
                    } = progress.as_ref();
                    if status.is_active()
                        && let Some(active) = format_active_tools(tools, *waiting)
                    {
                        let _ = write!(text, "\nActive: {active}");
                    }
                    if *max_turns > 0 {
                        let _ = write!(text, "\nTurns: {turn_count} / {max_turns}");
                    } else {
                        let _ = write!(text, "\nTurns: {turn_count}");
                    }
                    if *wrapping_up {
                        text.push_str(" (wrapping up)");
                    }
                    if *yield_failures > 0 {
                        let _ = write!(text, ", {yield_failures} yield failure(s)");
                    }
                    printed_turns = true;
                }
                if let Some(queued) = format_queued(queued_steers, queued_follow_ups) {
                    let _ = write!(text, "\nQueued: {queued}");
                }
                if *unread_mail > 0 {
                    let _ = write!(text, "\nUnread mail: {unread_mail}");
                }
                if !active_jobs.is_empty() {
                    let summary = active_jobs
                        .iter()
                        .map(|(job_id, desc)| format!("{job_id} ({desc})"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    let _ = write!(text, "\nBackground jobs: {summary}");
                }
                let log = self.child_log(job).await;
                child_details(&mut text, *status, !printed_turns, log, pending);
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

fn child_status_label(status: JobStatus, stopped: bool) -> &'static str {
    match status {
        JobStatus::Failed if stopped => "stopped",
        _ => status.label(),
    }
}

fn format_promotion(promotion: Promotion) -> &'static str {
    match promotion {
        Promotion::Async => "async",
        Promotion::Timer => "timer",
        Promotion::Steer => "steer",
        Promotion::Host => "host",
    }
}

fn format_killer(killer: Killer) -> &'static str {
    match killer {
        Killer::Model => "model",
        Killer::Host => "host",
    }
}

fn format_exit_tail(timed_out: Option<f64>, killed_by: Option<Killer>, aborted: bool) -> String {
    if let Some(after_secs) = timed_out {
        format!("timed out after {after_secs:.0}s")
    } else if let Some(by) = killed_by {
        format!("killed by {}", format_killer(by))
    } else if aborted {
        "aborted".into()
    } else {
        "interrupted".into()
    }
}

fn format_command_exit(exit: &CommandExit) -> String {
    match exit {
        CommandExit::Exited { code } => format!("exit {code}"),
        CommandExit::Signaled { signal } => format!("signal {signal}"),
        CommandExit::TimedOut { after_secs } => format_exit_tail(Some(*after_secs), None, false),
        CommandExit::Killed { by } => format_exit_tail(None, Some(*by), false),
        CommandExit::Aborted => format_exit_tail(None, None, true),
        CommandExit::Interrupted => format_exit_tail(None, None, false),
    }
}

fn format_script_exit(exit: &ScriptExit) -> String {
    match exit {
        ScriptExit::Returned => "returned".into(),
        ScriptExit::Failed => "failed".into(),
        ScriptExit::TimedOut { after_secs } => format_exit_tail(Some(*after_secs), None, false),
        ScriptExit::Killed { by } => format_exit_tail(None, Some(*by), false),
        ScriptExit::Aborted => format_exit_tail(None, None, true),
        ScriptExit::Interrupted => format_exit_tail(None, None, false),
    }
}

#[allow(clippy::too_many_arguments)]
fn format_bg_status(
    text: &mut String,
    status: JobStatus,
    started_at: i64,
    ended_at: Option<i64>,
    now: i64,
    promotion: Option<Promotion>,
    exit: Option<String>,
    output: u64,
    pending: Option<&str>,
) {
    let _ = write!(
        text,
        "\nStatus: {} ({})",
        status.label(),
        format_elapsed(started_at, ended_at, now)
    );
    if let Some(promotion) = promotion {
        let _ = write!(text, "\nStarted via: {}", format_promotion(promotion));
    }
    if let Some(exit) = exit {
        let _ = write!(text, "\nExit: {exit}");
    }
    let _ = write!(text, "\nOutput: out://{output}");
    if let Some(result) = pending {
        text.push_str("\n\nResult:\n");
        text.push_str(result);
    }
}

fn format_bg_row(
    job: &JobInfo,
    ended_at: Option<i64>,
    now: i64,
    promotion: Option<Promotion>,
    exit: Option<String>,
    summary: String,
) -> String {
    let mut meta = vec![format_elapsed(job.started_at, ended_at, now)];
    if let Some(exit) = exit {
        meta.push(exit);
    } else if let Some(promotion) = promotion {
        meta.push(format_promotion(promotion).into());
    }
    format!(
        "{}  {} ({})  {summary}",
        job.id,
        job.status.label(),
        meta.join(", ")
    )
}

fn format_elapsed(started_at: i64, ended_at: Option<i64>, now: i64) -> String {
    let ms = ended_at.unwrap_or(now).saturating_sub(started_at).max(0);
    let secs = ms / 1000;
    if secs < 1 {
        return "<1s".into();
    }
    if secs < 60 {
        return format!("{secs}s");
    }
    let mins = secs / 60;
    let rem_secs = secs % 60;
    if mins < 60 {
        return format!("{mins}m{rem_secs:02}s");
    }
    let hours = mins / 60;
    let rem_mins = mins % 60;
    format!("{hours}h{rem_mins:02}m")
}

fn format_tool_activity(activity: &ToolActivity) -> String {
    match activity.target.as_deref() {
        Some(target) if !target.is_empty() => format!("{} {target}", activity.name),
        _ => activity.name.clone(),
    }
}

fn format_active_tools(tools: &[ToolActivity], waiting: bool) -> Option<String> {
    if !tools.is_empty() {
        let mut parts: Vec<String> = tools.iter().take(2).map(format_tool_activity).collect();
        if tools.len() > 2 {
            parts.push(format!("+{} more", tools.len() - 2));
        }
        return Some(parts.join(", "));
    }
    waiting.then(|| "wait".into())
}

fn format_queued(steers: usize, follow_ups: usize) -> Option<String> {
    let plural = |n: usize, singular: &str| {
        if n == 1 {
            format!("1 {singular}")
        } else {
            format!("{n} {singular}s")
        }
    };
    match (steers > 0, follow_ups > 0) {
        (false, false) => None,
        (true, false) => Some(plural(steers, "steer")),
        (false, true) => Some(plural(follow_ups, "follow-up")),
        (true, true) => Some(format!(
            "{}, {}",
            plural(steers, "steer"),
            plural(follow_ups, "follow-up")
        )),
    }
}

fn child_live_counts(sessions: &SessionTable, session_id: &str) -> (usize, usize, usize) {
    let Some(live) = sessions.live(session_id) else {
        return (0, 0, 0);
    };
    let (steers, follow_ups) = live.queued_counts();
    let active_jobs = live
        .jobs()
        .into_iter()
        .filter(|job| job.status.is_active())
        .count();
    (steers, follow_ups, active_jobs)
}

fn child_live_details(
    sessions: &SessionTable,
    session_id: &str,
) -> (usize, usize, Vec<(String, String)>) {
    let Some(live) = sessions.live(session_id) else {
        return (0, 0, Vec::new());
    };
    let (steers, follow_ups) = live.queued_counts();
    let active_jobs = live
        .jobs()
        .into_iter()
        .filter(|job| job.status.is_active())
        .map(|job| {
            let desc = match &job.kind {
                JobKind::Command { command, .. } => headline(command).to_owned(),
                JobKind::Script { label, .. } => format!("script: {}", headline(label)),
                JobKind::Child { agent, team, .. } => team
                    .as_ref()
                    .map(|t| t.member.clone())
                    .or_else(|| agent.clone())
                    .unwrap_or_else(|| "subagent".into()),
            };
            (job.id, desc)
        })
        .collect();
    (steers, follow_ups, active_jobs)
}

/// Shared compact inline status for one child job, reused by `proc://` and `board://team`.
pub(crate) fn format_child_inline(
    job: &JobInfo,
    sessions: &SessionTable,
    now: i64,
) -> Option<String> {
    let JobKind::Child {
        session_id,
        progress,
        unread_mail,
        stopped,
        ..
    } = &job.kind
    else {
        return None;
    };
    let label = child_status_label(job.status, *stopped);
    let (queued_steers, queued_follow_ups, active_jobs) = child_live_counts(sessions, session_id);
    let mut details = Vec::new();
    if job.status.is_active() {
        if let Some(progress) = progress {
            if let Some(active) = format_active_tools(&progress.tools, progress.waiting) {
                details.push(active);
            }
            if progress.wrapping_up {
                details.push("wrapping up".into());
            }
        }
        details.push(format_elapsed(job.started_at, None, now));
    }
    if *unread_mail > 0 {
        details.push(format!("{unread_mail} unread mail"));
    }
    if let Some(queued) = format_queued(queued_steers, queued_follow_ups) {
        details.push(queued);
    }
    if active_jobs > 0 {
        details.push(format!("{active_jobs} bg"));
    }
    Some(if details.is_empty() {
        label.to_owned()
    } else {
        format!("{label} ({})", details.join(", "))
    })
}

fn list(jobs: &[JobInfo], sessions: &SessionTable) -> String {
    if jobs.is_empty() {
        return "No background jobs.".into();
    }
    let now = now_ms();
    jobs.iter()
        .map(|job| match &job.kind {
            JobKind::Command {
                command,
                promotion,
                ended_at,
                exit,
                ..
            } => format_bg_row(
                job,
                *ended_at,
                now,
                *promotion,
                exit.as_ref().map(format_command_exit),
                headline(command).to_owned(),
            ),
            JobKind::Script {
                label,
                promotion,
                ended_at,
                exit,
                ..
            } => format_bg_row(
                job,
                *ended_at,
                now,
                *promotion,
                exit.as_ref().map(format_script_exit),
                format!("script: {}", headline(label)),
            ),
            JobKind::Child {
                agent, model, team, ..
            } => {
                let name = team
                    .as_ref()
                    .map(|team| format!("{} of {}", team.member, team.id));
                let inline = format_child_inline(job, sessions, now)
                    .unwrap_or_else(|| job.status.label().to_owned());
                format!(
                    "{}  {inline}  {}  {model}",
                    job.id,
                    name.as_deref()
                        .unwrap_or_else(|| agent.as_deref().unwrap_or("subagent"))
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

/// Appends a child's turns (when not already printed from live progress) and output from its
/// log, then any pending text not already shown.
fn child_details(
    text: &mut String,
    status: JobStatus,
    include_turns: bool,
    log: Result<ChildLog, ToolError>,
    pending: Option<String>,
) {
    let mut shown = None;
    match log {
        Ok(log) => {
            if include_turns {
                let _ = write!(text, "\nTurns: {}", turns(log.entries()));
            }
            if status == JobStatus::Running
                && let Some(latest) = current_run_text(log.entries())
            {
                text.push_str("\n\nLatest output:\n");
                text.push_str(&latest);
                shown = Some(latest);
            } else if let Some(result) = last_result(log.entries(), log.output_schema()) {
                text.push_str(if result.partial {
                    "\n\nResult (paused at turn limit; context intact, use `send` to continue):\n"
                } else {
                    "\n\nResult:\n"
                });
                text.push_str(&result.text);
                shown = Some(result.text);
            }
        }
        Err(error) => {
            let _ = write!(text, "\nChild log unavailable: {error}");
        }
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

    async fn read(&self, url: &SchemeUrl, _cx: &SchemeContext) -> Result<SchemeRead, ToolError> {
        let text = match parse(&url.path).ok_or_else(|| unsupported(url))? {
            ProcPath::List => list(&self.jobs.list(), &self.sessions),
            ProcPath::Job(id) => {
                let (job, pending) = self.job(id)?;
                self.status(&job, pending).await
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
                if let Some(pointer) = pointer {
                    let parent = self.jobs.child_result_value(id, result.run_id.as_deref());
                    project(id, parent, result, &pointer)?
                } else {
                    result.text
                }
            }
            ProcPath::Transcript(id) => {
                let (job, _) = self.job(id)?;
                let log = self.child_log(&job).await?;
                // ponytail: every read renders the whole transcript (and re-reads a parked
                // child's file) before the read tool pages it; cache the text per child
                // revision if long transcripts page slowly.
                let text = render_conversation(&lowered(&log.messages()), ToolDetail::OneLine);
                if text.is_empty() {
                    "(no messages yet)".into()
                } else {
                    text
                }
            }
        };
        Ok(SchemeRead::Text(text))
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
            stopped: false,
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
