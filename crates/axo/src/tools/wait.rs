//! `wait`: blocks until a background job's result is in, or a new user message arrives.

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use axo_agent::{
    AgentMessage, ExecutionMode, QueuedMessage, Replay, Tool, ToolContext, ToolError, ToolOutput,
};
use axo_ai::{Message, ToolCall, UserBlock};
use schemars::JsonSchema;
use serde::Serialize;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use crate::coordination::{WaitReason, WaitReceipt};
use crate::jobs::{JobHost, JobId, ReservedMessage, add_result_files, render_results};
use crate::session::team::{TeamSeat, TeamWaitOutcome, WaitGuard};
use crate::tools::SessionTools;

pub(crate) const DESCRIPTION: &str = "Block until a background job (bg_N) or subagent (agent_N) reports or a message arrives, then return every pending result. Returns immediately when none is running (or when all other teammates are idle); in a team, fails on mutual wait deadlock. A steer interrupts the wait.";
pub(crate) const PULL_DESCRIPTION: &str = "Block until a background job (bg_N) or subagent (agent_N) reports, then return every pending result. Returns immediately when none is running.";
const MAIL_ARRIVED: &str = "New messages arrived; they follow this result.";

pub struct WaitTool {
    tools: Arc<SessionTools>,
    team: Option<TeamSeat>,
    parameters: Value,
}

impl WaitTool {
    pub(crate) fn new(tools: Arc<SessionTools>, team: Option<TeamSeat>) -> Self {
        Self {
            tools,
            team,
            parameters: json!({ "type": "object", "properties": {} }),
        }
    }
}

#[derive(Serialize, JsonSchema)]
struct WaitResult<'a> {
    reason: WaitReason,
    results: Vec<WaitMessage<'a>>,
    running: Vec<String>,
}

#[derive(Serialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
struct WaitMessage<'a> {
    job: String,
    message: String,
    label: &'a str,
    text: &'a str,
    is_error: bool,
    value: Option<&'a Value>,
}

fn output(
    text: String,
    reason: WaitReason,
    results: &[ReservedMessage],
    running: Option<Vec<JobId>>,
) -> ToolOutput {
    let jobs = results
        .iter()
        .map(|result| result.msg.to_string())
        .collect();
    let mut details = json!(WaitReceipt { reason, jobs });
    add_result_files(&mut details, results);
    ToolOutput {
        content: vec![UserBlock::Text { text }],
        details: Some(details),
        structured_content: running.map(|running| {
            json!(WaitResult {
                reason,
                running: running.iter().map(ToString::to_string).collect(),
                results: results
                    .iter()
                    .map(|result| WaitMessage {
                        job: result.msg.job.to_string(),
                        message: result.msg.to_string(),
                        label: &result.label,
                        text: &result.text,
                        is_error: result.is_error,
                        value: result.value.as_ref(),
                    })
                    .collect(),
            })
        }),
        ..ToolOutput::default()
    }
}

fn format_mail(messages: &[QueuedMessage]) -> String {
    let parts: Vec<String> = messages
        .iter()
        .filter_map(|queued| {
            let content = match &queued.message {
                AgentMessage::Llm(Message::User(user)) => &user.content,
                AgentMessage::Custom(custom) => &custom.content,
                _ => return None,
            };
            let text = content
                .iter()
                .filter_map(UserBlock::as_text)
                .collect::<Vec<_>>()
                .join("\n");
            (!text.is_empty()).then_some(text)
        })
        .collect();
    if parts.is_empty() {
        MAIL_ARRIVED.into()
    } else {
        parts.join("\n\n")
    }
}

async fn reacquire_slot(
    host: Option<&Arc<dyn JobHost>>,
    cancel: &CancellationToken,
) -> Result<(), ToolError> {
    let Some(host) = host else {
        return Ok(());
    };
    let Some(sem) = host.run_slots() else {
        return Ok(());
    };
    tokio::select! {
        permit = sem.acquire_owned() => {
            if let Ok(permit) = permit {
                host.restore_run_slot(permit);
            }
            Ok(())
        }
        () = cancel.cancelled() => Err(ToolError("Operation aborted".into())),
    }
}

#[async_trait]
impl Tool for WaitTool {
    fn name(&self) -> &str {
        "wait"
    }

    fn description(&self) -> &str {
        DESCRIPTION
    }

    fn parameters(&self) -> &Value {
        &self.parameters
    }

    fn output_schema(&self) -> Option<&Value> {
        static SCHEMA: LazyLock<Value> = LazyLock::new(super::result_schema::<WaitResult<'static>>);
        Some(&SCHEMA)
    }

    /// Sequential: each earlier call's result, and with it a promoted job's admission,
    /// commits before `wait` looks for running jobs.
    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    fn replay(&self, _call: &ToolCall) -> Replay {
        Replay::Safe
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let ToolContext {
            cancel,
            mut steer,
            invocation,
            parent,
            ..
        } = cx;
        let nested = parent.is_some();
        let jobs = &self.tools.runner.jobs;
        let host = jobs.host();
        // Subscribe before the first check so no change between check and await is missed.
        let mut changed = jobs.subscribe();
        let mut team_changed = self.team.as_ref().map(|seat| seat.team.subscribe());
        let mut guard: Option<WaitGuard> = None;
        let mut released_slot = false;
        let outcome = loop {
            if steer.is_pending() {
                let running = jobs.running_admitted(parent.as_deref());
                let ids: Vec<String> = running.iter().map(ToString::to_string).collect();
                break Ok(output(
                    format!(
                        "Wait interrupted by a new message; {} background job(s) still running: {}.",
                        ids.len(),
                        ids.join(", ")
                    ),
                    WaitReason::Interrupted,
                    &[],
                    nested.then_some(running),
                ));
            }
            let results = jobs.reserve_for(invocation);
            if !results.is_empty() {
                break Ok(output(
                    render_results(&results),
                    WaitReason::Results,
                    &results,
                    nested.then(|| jobs.running_admitted(parent.as_deref())),
                ));
            }
            if jobs.has_mail() {
                let text = if host.as_ref().is_some_and(|host| !host.can_steer_mid_turn()) {
                    let mail = jobs.take_mail();
                    if mail.is_empty() {
                        continue;
                    }
                    let text = format_mail(&mail);
                    if let Some(host) = &host
                        && let Err(err) = host.commit_mail(mail).await
                    {
                        break Err(ToolError(format!("failed to record delivered mail: {err}")));
                    }
                    text
                } else {
                    MAIL_ARRIVED.into()
                };
                break Ok(output(
                    text,
                    WaitReason::Mail,
                    &[],
                    nested.then(|| jobs.running_admitted(parent.as_deref())),
                ));
            }
            match &self.team {
                None => {
                    if jobs.running_admitted(parent.as_deref()).is_empty() {
                        break Ok(output(
                            "No background jobs are running.".into(),
                            WaitReason::Idle,
                            &[],
                            nested.then(Vec::new),
                        ));
                    }
                }
                Some(seat) => match seat.poll_wait(&mut guard) {
                    TeamWaitOutcome::Active => {}
                    TeamWaitOutcome::Catchup { label, block } => {
                        break Ok(output(
                            format!(
                                "Unread # {label} messages arrived while the team is waiting:\n\n{block}"
                            ),
                            WaitReason::Mail,
                            &[],
                            nested.then(|| jobs.running_admitted(parent.as_deref())),
                        ));
                    }
                    TeamWaitOutcome::MutualWait(message) => {
                        break Err(ToolError(message));
                    }
                    TeamWaitOutcome::AllIdle { catchup } => {
                        let text = match catchup {
                            Some(block) => format!(
                                "No other members of {} are running (all idle) and no mail is pending.\n\n{block}",
                                seat.team.id()
                            ),
                            None => format!(
                                "No other members of {} are running (all idle) and no mail is pending. Wake a teammate with send, or finish your turn.",
                                seat.team.id()
                            ),
                        };
                        break Ok(output(text, WaitReason::Idle, &[], nested.then(Vec::new)));
                    }
                },
            }
            if let Some(host) = &host
                && !released_slot
                && let Some(permit) = host.take_run_slot()
            {
                drop(permit);
                released_slot = true;
            }
            tokio::select! {
                // The registry owns the sender and outlives this call, so this never errors.
                _ = changed.changed() => {}
                () = async {
                    match &mut team_changed {
                        Some(rx) => { let _ = rx.changed().await; }
                        None => std::future::pending().await,
                    }
                } => {}
                () = steer.pending() => {}
                () = cancel.cancelled() => break Err(ToolError("Operation aborted".into())),
            }
        };
        drop(guard);
        if released_slot && !cancel.is_cancelled() {
            reacquire_slot(host.as_ref(), &cancel).await?;
        }
        outcome
    }
}
