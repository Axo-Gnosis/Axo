use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::Arc;

use axo_agent::{AgentMessage, CustomMessage, QueuedMessage, Replay};
use axo_ai::{
    AssistantMessage, Message, Model, StopReason, ToolCall, ToolResultMessage, UserBlock,
    UserMessage, now_ms,
};

use super::delivery::enqueue;
use super::driver::SessionBackend;
use super::journal::{self, View};
use super::{RecoveryPolicy, RunRequest, SessionHooks};
use crate::compaction::Limits;
use crate::error::Error;
use crate::input::{PromptPart, render};
use crate::jobs::JobId;
use crate::recovery::{self, RecoveryPlan, open_run, plan_recovery, unconsumed_submissions};
use crate::schemes::out::{command_log_tail, command_logs};
use crate::store::{self, Entry, EntryId, SeqEntry, SubmissionKind};

/// What `Session::start` runs after recovery.
#[allow(clippy::large_enum_variant)] // One owned startup value; boxing would add an allocation.
pub(super) enum Resumption {
    /// Continue the open run; requeued input goes through the agent's queues.
    Continue(Vec<(SubmissionKind, QueuedMessage)>),
    /// No run was open: everything is queued; with wake, prompts and mail start a run.
    Requeue {
        queued: Vec<(SubmissionKind, QueuedMessage)>,
        wake: bool,
    },
    RecoverResponse(RunRequest),
}

fn report_finished_nested_calls(text: &mut String, entries: &[SeqEntry], call_id: &str) {
    let mut counts = BTreeMap::new();
    let mut total = 0;
    for seq in entries {
        if let Entry::NestedToolCall {
            root_call_id, name, ..
        } = &*seq.entry
            && root_call_id == call_id
        {
            *counts.entry(name).or_insert(0) += 1;
            total += 1;
        }
    }
    if total > 0 {
        let counts = counts
            .into_iter()
            .map(|(name, n)| format!("{name} ×{n}"))
            .collect::<Vec<_>>()
            .join(", ");
        let _ = write!(
            text,
            " {total} nested calls had finished ({counts}); their effects stay."
        );
    }
}

/// What recovering a terminal response read from the journal.
struct RecoveredResponse {
    response: AssistantMessage,
    results: Vec<ToolResultMessage>,
    /// The run is settled and only its `run_end` is missing.
    finished: bool,
}
impl SessionHooks {
    fn settle_pending_receipts(&self, keep_queued: &[SeqEntry], extra_consumed: Option<&str>) {
        let Some(log) = self.coordination_log() else {
            return;
        };
        let mut consumed = super::children::consumed_submissions(&self.journal.view().entries);
        if let Some(id) = extra_consumed {
            consumed.insert(id.to_owned());
        }
        let keep: std::collections::HashSet<String> = keep_queued
            .iter()
            .filter_map(|seq| match &*seq.entry {
                Entry::Submission { submission_id, .. } => Some(submission_id.clone()),
                _ => None,
            })
            .collect();
        log.settle_session_pending(&self.session_id, &consumed, &keep);
    }

    /// Ends each admitted job a closed session left unfinished: writes its `JobEnd` once
    /// and makes the interrupted result pending. Delivery waits for the next prompt, a
    /// resumed run's steering, or `wait`; opening never starts a run for it.
    pub(super) async fn reconcile_jobs(&self, unfinished: Vec<JobId>) -> Result<(), Error> {
        self.tools
            .runner
            .jobs
            .reconcile(
                unfinished,
                &self.journal.view().entries,
                self.tools.schemes.outputs(),
                self,
            )
            .await
    }

    /// The user messages of requeued `submission` entries, rendered from their parts
    /// (skills re-expanded, recorded keywords rendered from their current definitions,
    /// images re-read) and queued under their submission ids so their `message` entries
    /// carry them. A keyword's model is applied when the message is delivered, not here.
    async fn requeued(&self, requeue: Vec<SeqEntry>) -> Vec<(SubmissionKind, QueuedMessage)> {
        let mut queued = Vec::new();
        for seq in requeue {
            if let Entry::Submission {
                submission_id,
                kind,
                parts,
                keywords: names,
                custom,
                ..
            } = Arc::unwrap_or_clone(seq.entry)
            {
                let message = if let Some(custom) = custom {
                    AgentMessage::Custom(CustomMessage {
                        custom_type: custom.custom_type,
                        content: parts
                            .into_iter()
                            .filter_map(|part| match part {
                                PromptPart::Text { text } => Some(UserBlock::Text { text }),
                                _ => None,
                            })
                            .collect(),
                        display: custom.display,
                        details: None,
                        timestamp: now_ms(),
                    })
                } else {
                    // Recorded names, not a re-match: the journal and the injected text
                    // agree even when keyword settings changed since. A name whose
                    // definition is gone is skipped.
                    let defs = self.definitions.get();
                    let keywords: Vec<_> = names
                        .iter()
                        .filter_map(|name| {
                            defs.keywords
                                .iter()
                                .find(|keyword| keyword.name == *name)
                                .cloned()
                        })
                        .collect();
                    AgentMessage::Llm(Message::User(UserMessage {
                        content: render(&parts, &defs.skills, &keywords, &self.tools).await,
                        timestamp: now_ms(),
                    }))
                };
                queued.push((
                    kind,
                    QueuedMessage {
                        message,
                        id: Some(submission_id),
                    },
                ));
            }
        }
        queued
    }

    /// Reads what replaying the terminal response `response_id` needs from `log`.
    /// `finished` means a silent successful Stop whose maintenance checkpoint committed
    /// just before the crash, but not its `run_end`.
    fn recovered_response(
        &self,
        log: &View,
        response_id: &EntryId,
        requeue_empty: bool,
        model: &Model,
    ) -> Result<RecoveredResponse, Error> {
        let at = log
            .entries
            .iter()
            .position(|seq| seq.entry.id() == Some(response_id.as_str()))
            .ok_or_else(|| Error::EntryNotFound(response_id.to_string()))?;
        let Entry::Message {
            message: AgentMessage::Llm(Message::Assistant(response)),
            ..
        } = &*log.entries[at].entry
        else {
            return Err(Error::InvalidHistory(
                "Recovery response is not an assistant".into(),
            ));
        };
        let response = response.clone();
        let finished = if response.stop_reason == StopReason::Stop
            && response.tool_calls().next().is_none()
            && requeue_empty
        {
            let state = recovery::failure_state(&log.entries, &log.projection, &response, model)?;
            let completed =
                Limits::resolve(model, &self.maintenance.settings).is_ok_and(|limits| {
                    recovery::checkpoint_completed(&log.entries, &log.projection, &state, &limits)
                });
            let later_input = log.projection.path().iter().any(|&index| {
                index > at
                    && matches!(
                        &*log.entries[index].entry,
                        Entry::Message {
                            message: AgentMessage::Llm(Message::User(_)) | AgentMessage::Custom(_),
                            ..
                        }
                    )
            });
            !state.hidden && completed && !later_input
        } else {
            false
        };
        let results = log.entries[at + 1..]
            .iter()
            .take_while(|seq| {
                !matches!(
                    &*seq.entry,
                    Entry::Message {
                        message: AgentMessage::Llm(Message::Assistant(_)),
                        ..
                    }
                )
            })
            .filter_map(|seq| match &*seq.entry {
                Entry::Message {
                    message: AgentMessage::Llm(Message::ToolResult(result)),
                    ..
                } if response
                    .tool_calls()
                    .any(|call| call.id == result.tool_call_id) =>
                {
                    Some(result.clone())
                }
                _ => None,
            })
            .collect();
        Ok(RecoveredResponse {
            response,
            results,
            finished,
        })
    }

    /// Recovery for `SessionBackend::Driver`: admits pending tool-spawned children,
    /// closes any open `RunStart` as `Interrupted`, deduplicates any submission matching
    /// `DriverState.last_dispatched_submission_id`, and requeues remaining unconsumed
    /// submissions when `policy == RecoveryPolicy::Resume`.
    async fn recover_external(&self, policy: RecoveryPolicy) -> Result<Option<Resumption>, Error> {
        let jobs = &self.tools.runner.jobs;
        let pending_children = jobs.all_pending_children();
        if !pending_children.is_empty() {
            let mut receipts = Vec::new();
            let mut by_call: BTreeMap<String, Vec<JobId>> = BTreeMap::new();
            for (call_id, job_id) in pending_children {
                by_call.entry(call_id).or_default().push(job_id);
            }
            let mut admitted_ids = Vec::new();
            for (call_id, ids) in by_call {
                let admitted_jobs: Vec<String> = ids.iter().map(ToString::to_string).collect();
                admitted_ids.extend(ids);
                receipts.push(Entry::JobReceipt {
                    base: journal::base(),
                    call_id,
                    admitted_jobs,
                    delivered_jobs: Vec::new(),
                });
            }
            self.append(receipts).await?;
            for id in admitted_ids {
                jobs.admit_child(id).await;
            }
        }

        let (open_run_id, remaining, wake, last_dispatched) = {
            let log = self.journal.view();
            let last_dispatched = self.backend().driver_id().and_then(|driver| {
                log.projection
                    .resumable_driver_state(driver)
                    .and_then(|ds| ds.last_dispatched_submission_id.clone())
            });
            let open_run_id = open_run(&log.entries, &log.projection).map(|(_, id)| id.clone());
            let mut wake = false;
            let mut remaining = Vec::new();
            for (held, seq) in unconsumed_submissions(&log.entries) {
                if let Entry::Submission {
                    submission_id,
                    kind,
                    ..
                } = &*seq.entry
                {
                    if last_dispatched.as_deref() == Some(submission_id.as_str()) {
                        continue;
                    }
                    wake |= !held && matches!(kind, SubmissionKind::Prompt | SubmissionKind::Mail);
                    remaining.push(seq.clone());
                }
            }
            (open_run_id, remaining, wake, last_dispatched)
        };

        if let Some(run_id) = open_run_id {
            let held = if policy == RecoveryPolicy::Resume {
                remaining
            } else {
                Vec::new()
            };
            let queued = held
                .iter()
                .filter_map(|seq| match &*seq.entry {
                    Entry::Submission { submission_id, .. } => Some(submission_id.clone()),
                    _ => None,
                })
                .collect();
            self.append(vec![Entry::RunEnd {
                base: journal::base(),
                usage: Some(store::run_usage(&self.journal.view().entries, &run_id)),
                run_id,
                outcome: store::RunOutcome::Interrupted,
                reason: Some("interrupted".into()),
                queued,
            }])
            .await?;
            self.settle_pending_receipts(&held, last_dispatched.as_deref());
            if policy == RecoveryPolicy::Resume && !held.is_empty() {
                for (kind, message) in self.requeued(held).await {
                    enqueue(self, kind, message);
                }
            }
            return Ok(None);
        }

        if policy == RecoveryPolicy::MarkInterrupted || remaining.is_empty() {
            self.settle_pending_receipts(&[], last_dispatched.as_deref());
            return Ok(None);
        }
        self.settle_pending_receipts(&remaining, last_dispatched.as_deref());
        let queued = self.requeued(remaining).await;
        if wake {
            self.activity
                .send_modify(|activity| activity.running = true);
        }
        Ok(Some(Resumption::Requeue { queued, wake }))
    }

    /// Acts on the recovery plan; returns what to run when a run resumes or requeued
    /// input is left.
    pub(super) async fn recover(
        &self,
        policy: RecoveryPolicy,
    ) -> Result<Option<Resumption>, Error> {
        match self.backend() {
            SessionBackend::Driven => return Ok(None),
            SessionBackend::Driver { .. } => return self.recover_external(policy).await,
            SessionBackend::Native => {}
        }
        let log = self.journal.view();
        let model = self.effective_registry_model().ok_or_else(|| {
            Error::InvalidHistory("Native recovery without registry model".into())
        })?;
        let tools = self.declared_tools();
        let catalog: Vec<_> = self.catalog().into_iter().map(|entry| entry.tool).collect();
        let replay_of = |call: &ToolCall| {
            axo_agent::route(&tools, &catalog, call)
                .map_or(Replay::Never, |routed| routed.tool.replay(&routed.call))
        };
        let plan = plan_recovery(&log.entries, &log.projection, &model, &replay_of);
        let recovered = match &plan {
            RecoveryPlan::RecoverResponse {
                response_id,
                requeue,
                ..
            } if policy == RecoveryPolicy::Resume => {
                Some(self.recovered_response(&log, response_id, requeue.is_empty(), &model)?)
            }
            _ => None,
        };
        // Nothing below reads the snapshot, so no write copies it.
        drop(log);
        let (run_id, outcome, reason, held) = match plan {
            RecoveryPlan::None => {
                self.settle_pending_receipts(&[], None);
                return Ok(None);
            }
            RecoveryPlan::Requeue { requeue, wake } => {
                if policy == RecoveryPolicy::MarkInterrupted {
                    self.settle_pending_receipts(&[], None);
                    return Ok(None);
                }
                self.settle_pending_receipts(&requeue, None);
                let queued = self.requeued(requeue).await;
                if wake {
                    self.activity
                        .send_modify(|activity| activity.running = true);
                }
                return Ok(Some(Resumption::Requeue { queued, wake }));
            }
            RecoveryPlan::Finish {
                run_id,
                outcome,
                reason,
                requeue,
            } => (run_id, outcome, reason, requeue),
            RecoveryPlan::RecoverResponse {
                run_id,
                attempt,
                requeue,
                ..
            } => match recovered {
                None => (run_id, store::RunOutcome::Interrupted, None, requeue),
                Some(RecoveredResponse { finished: true, .. }) => {
                    (run_id, store::RunOutcome::Done, None, requeue)
                }
                Some(RecoveredResponse {
                    response, results, ..
                }) => {
                    self.claim_resume(run_id, attempt).await?;
                    self.settle_pending_receipts(&requeue, None);
                    for (kind, message) in self.requeued(requeue).await {
                        enqueue(self, kind, message);
                    }
                    return Ok(Some(Resumption::RecoverResponse(
                        RunRequest::RecoverResponse {
                            response,
                            model,
                            results,
                        },
                    )));
                }
            },
            // ponytail: Park writes no tool results, so a spawn call parked here leaves its
            // tool-spawned rows pending; give Park interrupted results if that shows up.
            RecoveryPlan::Park { run_id, requeue } => (
                run_id,
                store::RunOutcome::Interrupted,
                Some("restart_limit".to_owned()),
                requeue,
            ),
            RecoveryPlan::Resume {
                run_id,
                attempt,
                interrupted,
                rerun,
                requeue,
            } => {
                let outputs = command_logs(self.tools.schemes.outputs().dir());
                let routed = |call: ToolCall| match axo_agent::route(&tools, &catalog, &call) {
                    Ok(routed) => routed.call.into_owned(),
                    Err(_) => call,
                };
                let mut calls: Vec<_> = interrupted
                    .into_iter()
                    .map(&routed)
                    .map(|call| {
                        let output = outputs
                            .get(&command_log_tail(&call.name, &call.id))
                            .copied();
                        (call, output)
                    })
                    .collect();
                if policy == RecoveryPolicy::MarkInterrupted {
                    // Calls that would have been rerun are not run either.
                    calls.extend(rerun.into_iter().map(routed).map(|call| (call, None)));
                }
                let jobs = &self.tools.runner.jobs;
                let mut admitted = Vec::new();
                let results: Vec<Entry> = calls
                    .into_iter()
                    .map(|(call, output)| {
                        let mut text = format!(
                            "Tool {} was interrupted and may have partially run.",
                            call.name
                        );
                        if let Some(n) = output {
                            text.push_str(&format!(" Output so far: out://{n}"));
                        }
                        self.journal.read(|view| {
                            report_finished_nested_calls(&mut text, &view.entries, &call.id);
                        });
                        // Admit the children started directly or through a nested call.
                        let ids = jobs.spawned_pending(&call.id);
                        let admitted_jobs: Vec<_> = ids.iter().map(ToString::to_string).collect();
                        if !admitted_jobs.is_empty() {
                            text.push_str(&format!(
                                " It started {}; results arrive as messages.",
                                admitted_jobs.join(", ")
                            ));
                        }
                        admitted.extend(ids);
                        Entry::Message {
                            base: journal::base(),
                            message: AgentMessage::Llm(Message::ToolResult(ToolResultMessage {
                                tool_call_id: call.id,
                                tool_name: call.name,
                                content: vec![UserBlock::Text { text }],
                                details: None,
                                is_error: true,
                                timestamp: now_ms(),
                                duration_ms: None,
                            })),
                            submission_id: None,
                            admitted_jobs,
                            delivered_jobs: Vec::new(),
                            setup: None,
                            prompt_estimate: None,
                            driver_checkpoint: None,
                        }
                    })
                    .collect();
                if !results.is_empty() {
                    self.append(results).await?;
                }
                for id in admitted {
                    jobs.admit_child(id).await;
                }
                if policy == RecoveryPolicy::MarkInterrupted {
                    (run_id, store::RunOutcome::Interrupted, None, requeue)
                } else {
                    self.claim_resume(run_id, attempt).await?;
                    self.settle_pending_receipts(&requeue, None);
                    return Ok(Some(Resumption::Continue(self.requeued(requeue).await)));
                }
            }
        };
        // MarkInterrupted drops unconsumed input; Resume holds it without starting a run.
        let held = if policy == RecoveryPolicy::Resume {
            held
        } else {
            Vec::new()
        };
        let queued = held
            .iter()
            .filter_map(|seq| match &*seq.entry {
                Entry::Submission { submission_id, .. } => Some(submission_id.clone()),
                _ => None,
            })
            .collect();
        self.append(vec![Entry::RunEnd {
            base: journal::base(),
            usage: Some(store::run_usage(&self.journal.view().entries, &run_id)),
            run_id,
            outcome,
            reason,
            queued,
        }])
        .await?;
        self.settle_pending_receipts(&held, None);
        for (kind, message) in self.requeued(held).await {
            enqueue(self, kind, message);
        }
        Ok(None)
    }

    async fn claim_resume(&self, run_id: String, attempt: u32) -> Result<(), Error> {
        self.append(vec![Entry::RunResumed {
            base: journal::base(),
            run_id: run_id.clone(),
            attempt,
        }])
        .await?;
        let usage = store::run_usage(&self.journal.view().entries, &run_id);
        {
            let mut live = self.live();
            live.run_id = Some(run_id);
            live.usage = usage;
        }
        self.activity
            .send_modify(|activity| activity.running = true);
        Ok(())
    }
}
