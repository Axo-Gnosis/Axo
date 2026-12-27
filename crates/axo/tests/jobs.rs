//! Background jobs: commands whose processes outlive them stay supervised and stoppable,
//! and promoted commands deliver their results exactly once.

use crate::common;

use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axo::exec::host::ExecSpec;
use axo::tools::CommandRequest;
use axo::{
    CommandExit, JobInfo, JobKind, JobStatus, Killer, MessageDelivery, Promotion, Session,
    SessionEvent, SessionTools, ToolFactory, jobs_from_entries,
};
use axo::{Entry, SeqEntry};
use axo_agent::{AgentEvent, RunOutcome, Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::testing::{RecordedRequest, reply_text, reply_tool_calls};
use axo_ai::{Message, ScriptedTurn, UserBlock};
use common::{Hang, bash_options, dead, journal, only, tool_text, until, within};
use serde_json::{Value, json};
use tokio::sync::broadcast;

struct LateTool(Arc<SessionTools>);

#[async_trait]
impl Tool for LateTool {
    fn name(&self) -> &str {
        "late"
    }

    fn description(&self) -> &str {
        "Runs a delayed host command."
    }

    fn parameters(&self) -> &Value {
        static PARAMETERS: LazyLock<Value> =
            LazyLock::new(|| json!({"type": "object", "properties": {}}));
        &PARAMETERS
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let tools = &self.0;
        let resolved = tools.exec.resolve(&tools.cwd, &cx.cancel, &|_| {}).await;
        let spec = ExecSpec {
            program: "sh".into(),
            args: vec!["-c".into(), "sleep 1; echo late".into()],
            cwd: tools.cwd.clone(),
            env: (*resolved.env).clone(),
            sandbox: None,
        };
        tools
            .run_command(
                cx,
                CommandRequest {
                    spec,
                    label: "late".into(),
                    timeout: None,
                    run_async: true,
                },
            )
            .await
    }
}

/// The text of every user message in `request`, in order.
fn user_texts(request: &RecordedRequest) -> Vec<String> {
    request
        .transcript
        .iter()
        .filter_map(|message| match message {
            Message::User(user) => Some(
                user.content
                    .iter()
                    .filter_map(UserBlock::as_text)
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            _ => None,
        })
        .collect()
}

fn count(lines: &[Value], kind: &str) -> usize {
    lines.iter().filter(|value| value["type"] == kind).count()
}

/// Checks `bg_1`'s `job_start`, its admitting tool result and its `job_end`, each written
/// once and in that order, and returns the index of the `job_end`.
fn assert_job_journaled(
    lines: &[Value],
    session: &Session,
    call_id: &str,
    command: &str,
    output: &str,
) -> usize {
    let start = only(lines, "job_start", |v| v["type"] == "job_start");
    assert_eq!(lines[start]["jobId"], "bg_1");
    assert_eq!(lines[start]["sessionId"], session.id());
    assert_eq!(lines[start]["callId"], call_id);
    assert_eq!(lines[start]["command"], command);
    assert!(lines[start]["artifact"].is_u64(), "{:#?}", lines[start]);

    let admitted = only(lines, "admitting entry", |v| {
        v.get("admittedJobs").is_some()
    });
    assert_eq!(lines[admitted]["admittedJobs"], json!(["bg_1"]));
    assert_eq!(lines[admitted]["message"]["role"], "toolResult");
    assert_eq!(lines[admitted]["message"]["toolCallId"], call_id);

    let end = only(lines, "job_end", |v| v["type"] == "job_end");
    assert_eq!(lines[end]["jobId"], "bg_1");
    assert_eq!(lines[end]["isError"], false);
    let text = lines[end]["text"].as_str().unwrap();
    assert!(text.contains(output), "{text}");

    assert!(start < admitted && admitted < end, "{lines:#?}");
    end
}

/// Checks that `bg_1` was delivered once, by a `job_result` custom message after the
/// job ended and after the prompt's own run settled, and returns its index.
fn assert_delivered_by_message(lines: &[Value], end: usize, output: &str) -> usize {
    let delivered = only(lines, "delivering entry", |v| {
        v.get("deliveredJobs").is_some()
    });
    let entry = &lines[delivered];
    assert_eq!(entry["type"], "message");
    assert_eq!(entry["deliveredJobs"], json!(["bg_1"]));
    assert!(entry.get("submissionId").is_none(), "{entry:#}");
    assert_eq!(entry["message"]["role"], "custom");
    assert_eq!(entry["message"]["customType"], "job_result");
    assert_eq!(entry["message"]["details"]["jobs"], json!(["bg_1"]));
    let text = entry["message"]["content"][0]["text"].as_str().unwrap();
    assert!(text.starts_with("Background job results:"), "{text}");
    assert!(text.contains(output), "{text}");
    assert!(end < delivered, "{lines:#?}");

    // Delivered by a run of its own, started after the prompt's run settled.
    let first_end = lines.iter().position(|v| v["type"] == "run_end").unwrap();
    assert!(first_end < delivered, "{lines:#?}");
    assert_eq!(count(lines, "run_end"), 2, "{lines:#?}");
    delivered
}

/// The last seq written so far.
async fn last_seq(session: &Session) -> u64 {
    session.attach(None).await.missed.last().unwrap().seq
}

/// Waits for a run that ends after `after`, without missing one that already ended.
async fn await_run_end(session: &Session, after: u64) {
    let is_end = |seq: &SeqEntry| matches!(*seq.entry, Entry::RunEnd { .. });
    let mut attach = session.attach(Some(after)).await;
    if attach.missed.iter().any(is_end) {
        return;
    }
    within(async {
        loop {
            match attach.events.recv().await.as_deref() {
                Ok(SessionEvent::Entry(seq)) if is_end(seq) => break,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => panic!("session closed"),
            }
        }
    })
    .await;
}

/// Folds `Job`/`JobGone` events into `rows` until they equal `want`.
async fn await_jobs(
    events: &mut broadcast::Receiver<Arc<SessionEvent>>,
    rows: &mut BTreeMap<String, JobInfo>,
    want: &[JobInfo],
) {
    within(async {
        while !rows.values().eq(want) {
            match events.recv().await.as_deref() {
                Ok(SessionEvent::Job(info)) => {
                    rows.insert(info.id.clone(), info.clone());
                }
                Ok(SessionEvent::JobGone { id }) => {
                    rows.remove(id);
                }
                Ok(_) => {}
                Err(e) => panic!("job events: {e}"),
            }
        }
    })
    .await;
}

/// `read`s `url` through the session's own schemes, as a host displaying it would.
async fn read_url(session: &Session, url: &str) -> String {
    common::read_scheme(session.schemes(), url).await.unwrap()
}

#[tokio::test]
async fn command_events_are_ordered_across_attach() {
    let dir = tempfile::tempdir().unwrap();
    let common::Host { axo, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": "printf a; sleep 0.2; printf b", "async": true}),
            )])),
            ScriptedTurn::Reply(reply_text("started")),
            ScriptedTurn::Reply(reply_text("finished")),
        ],
    )
    .await;
    let session = Arc::new(axo.create_session(bash_options(dir.path())).await.unwrap());
    let mut events = session.attach(None).await.events;
    let prompt = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("Run it.").await }
    });
    let running = within(async {
        loop {
            match &*events.recv().await.unwrap() {
                SessionEvent::Job(info) if info.id == "bg_1" => {
                    assert_eq!(info.status, JobStatus::Running);
                    assert_eq!(info.call_id.as_deref(), Some("c1"));
                    assert!(matches!(
                        info.kind,
                        JobKind::Command {
                            promotion: Some(Promotion::Async),
                            exit: None,
                            ..
                        }
                    ));
                    break info.clone();
                }
                SessionEvent::Entry(seq) if matches!(*seq.entry, Entry::JobEnd { .. }) => {
                    panic!("job_end preceded the running row")
                }
                _ => {}
            }
        }
    })
    .await;
    let mut attached = session.attach(None).await;
    assert_eq!(attached.live.jobs, vec![running]);
    within(async {
        let mut ended = false;
        loop {
            match &*events.recv().await.unwrap() {
                SessionEvent::Entry(seq) => {
                    if let Entry::JobEnd { job_id, exit, .. } = &*seq.entry {
                        assert_eq!(job_id, "bg_1");
                        assert_eq!(*exit, Some(CommandExit::Exited { code: 0 }));
                        ended = true;
                    }
                }
                // The row reads finished at once; its message turns deliverable only
                // after the `job_end` append.
                SessionEvent::Job(info)
                    if info.id == "bg_1"
                        && info.status == JobStatus::Finished
                        && info.messages[0].delivery != MessageDelivery::Writing =>
                {
                    assert!(ended, "deliverable row preceded job_end");
                    assert_eq!(info.messages.len(), 1);
                    assert!(matches!(
                        info.messages[0].delivery,
                        MessageDelivery::Pending | MessageDelivery::Delivered
                    ));
                    break;
                }
                _ => {}
            }
        }
    })
    .await;
    within(async {
        let mut finished = false;
        loop {
            if let SessionEvent::Job(info) = &*attached.events.recv().await.unwrap() {
                assert_eq!(info.id, "bg_1");
                if finished {
                    assert_eq!(
                        info.status,
                        JobStatus::Finished,
                        "attach replayed stale state"
                    );
                }
                if info.status == JobStatus::Finished {
                    finished = true;
                    assert!(matches!(
                        info.kind,
                        JobKind::Command {
                            exit: Some(CommandExit::Exited { code: 0 }),
                            ..
                        }
                    ));
                    if info.messages[0].delivery == MessageDelivery::Delivered {
                        break;
                    }
                }
            }
        }
    })
    .await;
    assert_eq!(within(prompt).await.unwrap().unwrap(), RunOutcome::Done);
    session.shutdown().await;
}

#[tokio::test]
async fn foreground_output_handle_survives_completion_and_host_can_promote() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id": "m"}]),
        json!({"bash": {"promoteAfterMs": 60000}}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": "printf a; sleep 0.2; printf b"}),
            )])),
            ScriptedTurn::Reply(reply_text("finished")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c2",
                "bash",
                json!({"command": "sleep 1"}),
            )])),
            ScriptedTurn::Reply(reply_text("backgrounded")),
            ScriptedTurn::Reply(reply_text("finished")),
        ],
    )
    .await;
    let session = Arc::new(
        host.axo
            .create_session(bash_options(dir.path()))
            .await
            .unwrap(),
    );
    let prompt = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("Run the first command.").await }
    });
    let output = within(async {
        loop {
            if let Some(output) = session.command_output("c1") {
                break output;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert_eq!(output.job(), "bg_1");
    assert!(
        session.jobs().is_empty(),
        "foreground rows must not be listed"
    );
    let mut progress = output.progress();
    within(async {
        while !progress.borrow().done {
            progress.changed().await.unwrap();
        }
    })
    .await;
    assert_eq!(progress.borrow().bytes, 2);
    assert_eq!(output.read(0..2).await.unwrap(), b"ab");
    assert_eq!(output.read(1..100).await.unwrap(), b"b");
    assert_eq!(within(prompt).await.unwrap().unwrap(), RunOutcome::Done);
    let lines = journal(&session);
    let result = only(&lines, "foreground result", |line| {
        line["message"]["toolCallId"] == "c1"
    });
    assert_eq!(
        lines[result]["message"]["details"]["exit"],
        json!({"type": "exited", "code": 0})
    );
    assert!(
        lines[result]["message"]["details"]["durationMs"]
            .as_i64()
            .unwrap()
            >= 0
    );
    let prompt = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("Run the second command.").await }
    });
    until(|| session.command_output("c2").is_some()).await;
    assert!(session.background("c2"));
    assert!(!session.background("unknown"));
    assert_eq!(within(prompt).await.unwrap().unwrap(), RunOutcome::Done);
    let result = tool_text(&session.attach(None).await.missed, "c2");
    let jobs = session.jobs();
    assert_eq!(jobs.len(), 1);
    assert!(
        result.contains(&format!("in the background as {}", jobs[0].id)),
        "{result}"
    );
    assert!(matches!(
        jobs[0].kind,
        JobKind::Command {
            promotion: Some(Promotion::Host),
            ..
        }
    ));
    common::delivered(&session, &jobs[0].id).await;
    session.shutdown().await;
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn abandoned_drain_marks_foreground_capture_partial() {
    for length in [5, 1024] {
        let dir = tempfile::tempdir().unwrap();
        let command = format!(
            "echo \"$BASHPID\" > shell.pid; printf '%0{length}d' 0; while [[ ! -e release ]]; do sleep 0.01; done"
        );
        let host = common::host_with(
            dir.path(),
            json!([{"id": "m"}]),
            json!({"bash": {"promoteAfterMs": 60000}}),
            vec![
                ScriptedTurn::Reply(reply_tool_calls(&[(
                    "c1",
                    "bash",
                    json!({"command": command}),
                )])),
                ScriptedTurn::Reply(reply_text("finished")),
            ],
        )
        .await;
        let options = bash_options(dir.path());
        let cwd = options.cwd.clone();
        let session = Arc::new(host.axo.create_session(options).await.unwrap());
        let prompt = tokio::spawn({
            let session = session.clone();
            async move { session.prompt("Run the command.").await }
        });
        until(|| session.command_output("c1").is_some()).await;
        let output = session.command_output("c1").unwrap();
        let mut progress = output.progress();
        within(async {
            while progress.borrow().bytes < length {
                progress.changed().await.unwrap();
            }
        })
        .await;
        // Keep the pipe open outside the job without leaving a process in its container.
        let pid = std::fs::read_to_string(cwd.join("shell.pid")).unwrap();
        let pipe = std::fs::OpenOptions::new()
            .write(true)
            .open(format!("/proc/{}/fd/1", pid.trim()))
            .unwrap();
        std::fs::write(cwd.join("release"), []).unwrap();
        within(async {
            while !progress.borrow().done {
                progress.changed().await.unwrap();
            }
        })
        .await;
        drop(pipe);
        assert!(progress.borrow().capture_failed);
        assert_eq!(progress.borrow().bytes, length);
        assert_eq!(
            output.read(0..length).await.unwrap(),
            vec![b'0'; length as usize]
        );
        assert_eq!(within(prompt).await.unwrap().unwrap(), RunOutcome::Done);
        let text = tool_text(&session.attach(None).await.missed, "c1");
        assert!(text.contains("[Output capture failed: output drain deadline expired. Showing partial output only.]"), "{text}");
        assert!(!text.contains("Full output:"), "{text}");
        let lines = journal(&session);
        let result = only(&lines, "foreground result", |line| {
            line["message"]["toolCallId"] == "c1"
        });
        let details = &lines[result]["message"]["details"];
        assert_eq!(details["exit"], json!({"type": "exited", "code": 0}));
        assert!(details.get("fullOutput").is_none());
        session.shutdown().await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn retained_drain_failure_follows_the_tool_result() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": "sh -c 'echo $$ > helper.pid; while [ ! -e release ]; do sleep 0.01; done; printf late' & echo root"}),
            )])),
            ScriptedTurn::Reply(reply_text("finished")),
        ],
    )
    .await.axo;
    let options = bash_options(dir.path());
    let cwd = options.cwd.clone();
    let session = host.create_session(options).await.unwrap();

    assert_eq!(
        within(session.prompt("Start the helper.")).await.unwrap(),
        RunOutcome::Done
    );
    let text = tool_text(&session.attach(None).await.missed, "c1");
    assert!(text.contains("still running as bg_1"), "{text}");
    assert!(!text.contains("Output capture failed"), "{text}");
    let output = session.job_output("bg_1").unwrap();
    let mut progress = output.progress();
    assert!(!progress.borrow().done);
    let artifacts = session.schemes().artifacts();
    assert!(artifacts.live().contains(output.path()));

    let pid_file = cwd.join("helper.pid");
    until(|| std::fs::read_to_string(&pid_file).is_ok_and(|pid| pid.ends_with('\n'))).await;
    let pid = std::fs::read_to_string(pid_file).unwrap();
    let pipe = std::fs::OpenOptions::new()
        .write(true)
        .open(format!("/proc/{}/fd/1", pid.trim()))
        .unwrap();
    std::fs::write(cwd.join("release"), []).unwrap();
    within(async { drop(progress.wait_for(|p| p.done).await.unwrap()) }).await;
    drop(pipe);

    assert!(progress.borrow().capture_failed);
    assert_eq!(output.read(0..u64::MAX).await.unwrap(), b"root\nlate");
    assert!(!artifacts.live().contains(output.path()));
    let replay = axo::CommandOutput::open("bg_1".into(), output.artifact(), output.path()).unwrap();
    assert!(replay.progress().borrow().capture_failed);
    session.shutdown().await;
}

#[tokio::test]
async fn async_job_result_is_delivered_once_by_idle_wake() {
    let dir = tempfile::tempdir().unwrap();
    let command = "sleep 1; echo done";
    let common::Host { axo, api, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": command, "async": true}),
            )])),
            ScriptedTurn::Reply(reply_text("started it")),
            ScriptedTurn::Reply(reply_text("it printed done")),
        ],
    )
    .await;
    let session = axo.create_session(bash_options(dir.path())).await.unwrap();

    assert_eq!(
        within(session.prompt("Run it in the background."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let output = tool_text(&session.attach(None).await.missed, "c1");
    assert!(
        output.contains("still running in the background as bg_1"),
        "{output}"
    );
    assert!(!output.contains("done"), "{output}");
    assert_eq!(api.requests().len(), 2);

    // Nobody prompts again: the job's end wakes the idle session.
    await_run_end(&session, last_seq(&session).await).await;
    let requests = api.requests();
    assert_eq!(requests.len(), 3);
    let users = user_texts(&requests[2]);
    let deliveries: Vec<_> = users
        .iter()
        .filter(|text| text.contains("Background job results:"))
        .collect();
    assert_eq!(deliveries.len(), 1, "{users:#?}");
    assert!(deliveries[0].contains("done"), "{users:#?}");
    assert_eq!(users.last(), Some(deliveries[0]), "{users:#?}");
    for request in &requests[..2] {
        assert!(
            !user_texts(request)
                .iter()
                .any(|text| text.contains("Background job results:")),
            "delivered too early"
        );
    }

    // Shutdown awaits any further run: none consumes the result again.
    session.shutdown().await;
    assert_eq!(api.requests().len(), 3);
    let lines = journal(&session);
    let end = assert_job_journaled(&lines, &session, "c1", command, "done");
    assert_delivered_by_message(&lines, end, "done");
}

#[tokio::test]
async fn host_command_is_listed_and_delivered_once() {
    let dir = tempfile::tempdir().unwrap();
    let common::Host { axo, api, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("c1", "late", json!({}))])),
            ScriptedTurn::Reply(reply_text("started it")),
            ScriptedTurn::Reply(reply_text("it printed late")),
        ],
    )
    .await;
    let mut options = bash_options(dir.path());
    let factory: ToolFactory = Arc::new(|tools: &Arc<SessionTools>| -> Arc<dyn Tool> {
        Arc::new(LateTool(tools.clone()))
    });
    options.host.tools = vec![axo::HostTool::direct(factory)];
    let session = axo.create_session(options).await.unwrap();

    assert_eq!(
        within(session.prompt("Run the host command."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let entries = session.attach(None).await.missed;
    let output = tool_text(&entries, "c1");
    assert!(
        output.contains("Command is still running in the background as bg_1. "),
        "{output}"
    );
    let jobs = session.jobs();
    assert_eq!(jobs.len(), 1, "{jobs:?}");
    assert_eq!(jobs[0].id, "bg_1");
    assert!(matches!(&jobs[0].kind, JobKind::Command { command, .. } if command == "late"));
    let first_end = entries
        .iter()
        .find(|entry| matches!(*entry.entry, Entry::RunEnd { .. }))
        .unwrap()
        .seq;
    await_run_end(&session, first_end).await;

    // Shutdown waits for any further run, exposing duplicate automatic delivery.
    session.shutdown().await;
    let requests = api.requests();
    assert_eq!(requests.len(), 3);
    let users = user_texts(&requests[2]);
    let deliveries: Vec<_> = users
        .iter()
        .filter(|text| text.starts_with("Background job results:"))
        .collect();
    assert_eq!(deliveries.len(), 1, "{users:#?}");
    assert!(deliveries[0].contains("\nlate"), "{users:#?}");
    let lines = journal(&session);
    let end = assert_job_journaled(&lines, &session, "c1", "late", "late");
    assert_eq!(lines[end]["text"], "late");
    assert_delivered_by_message(&lines, end, "\nlate");
}

#[tokio::test]
async fn configured_delay_promotes_a_foreground_command() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id": "m"}]),
        json!({"bash": {"promoteAfterMs": 200}}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": "sleep 2; echo done"}),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("c2", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("it printed done")),
        ],
    )
    .await;
    let session = host
        .axo
        .create_session(bash_options(dir.path()))
        .await
        .unwrap();

    assert_eq!(
        within(session.prompt("Run the command, then wait."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let entries = session.attach(None).await.missed;
    let output = tool_text(&entries, "c1");
    assert!(
        output.contains("Command is still running in the background as bg_1. "),
        "{output}"
    );
    assert!(!output.contains("done"), "{output}");
    let waited = tool_text(&entries, "c2");
    assert!(waited.contains("\ndone"), "{waited}");
    session.shutdown().await;
}

#[tokio::test]
async fn wait_consumes_the_result_and_auto_delivery_skips_it() {
    let dir = tempfile::tempdir().unwrap();
    let command = "sleep 1; echo done";
    let common::Host { axo, api, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": command, "async": true}),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("c2", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("it printed done")),
        ],
    )
    .await;
    let session = axo.create_session(bash_options(dir.path())).await.unwrap();

    assert_eq!(
        within(session.prompt("Run it in the background, then wait."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let entries = session.attach(None).await.missed;
    let started = tool_text(&entries, "c1");
    assert!(
        started.contains("still running in the background as bg_1"),
        "{started}"
    );
    let waited = tool_text(&entries, "c2");
    assert!(waited.contains("[bg_1] sleep 1; echo done"), "{waited}");
    assert!(waited.contains("done"), "{waited}");
    let lines = journal(&session);
    let result = only(&lines, "wait result", |line| {
        line["message"]["toolCallId"] == "c2"
    });
    assert_eq!(lines[result]["message"]["details"]["jobs"], json!(["bg_1"]));

    // Shutdown awaits any automatic run, so one that delivered again would show here.
    session.shutdown().await;
    let requests = api.requests();
    assert_eq!(requests.len(), 3);
    for request in &requests {
        assert!(
            !user_texts(request)
                .iter()
                .any(|text| text.contains("Background job results:")),
            "the result was also delivered as a message"
        );
    }
    assert!(requests[2].transcript.iter().any(|message| matches!(
        message,
        Message::ToolResult(result) if result.tool_call_id == "c2"
    )));

    let lines = journal(&session);
    let end = assert_job_journaled(&lines, &session, "c1", command, "done");
    let delivered = only(&lines, "delivering entry", |v| {
        v.get("deliveredJobs").is_some()
    });
    assert_eq!(lines[delivered]["deliveredJobs"], json!(["bg_1"]));
    assert_eq!(lines[delivered]["message"]["role"], "toolResult");
    assert_eq!(lines[delivered]["message"]["toolCallId"], "c2");
    assert!(end < delivered, "{lines:#?}");
    assert!(
        !lines
            .iter()
            .any(|v| v["message"]["customType"] == "job_result"),
        "{lines:#?}"
    );
    assert_eq!(count(&lines, "run_end"), 1, "{lines:#?}");
}

#[tokio::test]
async fn wait_sees_a_job_promoted_in_its_batch() {
    let dir = tempfile::tempdir().unwrap();
    let common::Host { axo, api: _api, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    "c1",
                    "bash",
                    json!({"command": "sleep 1; echo done", "async": true}),
                ),
                ("c2", "wait", json!({})),
            ])),
            ScriptedTurn::Reply(reply_text("it printed done")),
        ],
    )
    .await;
    let session = axo.create_session(bash_options(dir.path())).await.unwrap();

    assert_eq!(
        within(session.prompt("Run it in the background and wait for it."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let waited = tool_text(&session.attach(None).await.missed, "c2");
    assert!(waited.contains("[bg_1] sleep 1; echo done"), "{waited}");
    session.shutdown().await;
}

#[tokio::test]
async fn steer_promotes_a_foreground_command() {
    let dir = tempfile::tempdir().unwrap();
    let command = "sleep 2; echo late";
    let common::Host { axo, api, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": command}),
            )])),
            ScriptedTurn::Reply(reply_text("hello")),
            ScriptedTurn::Reply(reply_text("it printed late")),
        ],
    )
    .await;
    let session = Arc::new(axo.create_session(bash_options(dir.path())).await.unwrap());
    let mut events = session.attach(None).await.events;
    let prompt = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("Run the slow command.").await }
    });

    within(async {
        loop {
            match events.recv().await.as_deref() {
                Ok(SessionEvent::Agent(AgentEvent::ToolExecutionStart { name, .. }))
                    if name == "bash" =>
                {
                    break;
                }
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => panic!("session closed"),
            }
        }
    })
    .await;
    session.steer("hi").await.unwrap();
    assert_eq!(within(prompt).await.unwrap().unwrap(), RunOutcome::Done);

    let output = tool_text(&session.attach(None).await.missed, "c1");
    assert!(
        output.contains("still running in the background as bg_1"),
        "{output}"
    );
    assert!(!output.contains("late"), "{output}");
    let requests = api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        user_texts(&requests[1]).last().map(String::as_str),
        Some("hi")
    );

    await_run_end(&session, last_seq(&session).await).await;
    let requests = api.requests();
    assert_eq!(requests.len(), 3);
    let users = user_texts(&requests[2]);
    let last = users.last().unwrap();
    assert!(last.starts_with("Background job results:"), "{users:#?}");
    assert!(last.contains("late"), "{users:#?}");

    session.shutdown().await;
    assert_eq!(api.requests().len(), 3);
    let lines = journal(&session);
    let end = assert_job_journaled(&lines, &session, "c1", command, "late");
    assert_delivered_by_message(&lines, end, "late");
}

#[tokio::test]
async fn retained_helpers_return_promptly_and_are_killable() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        vec![
            // The helper records its own pid for the test to watch.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": "sh -c 'echo $$ > sleep.pid; exec sleep 300' > /dev/null 2>&1 & echo started"}),
            )])),
            ScriptedTurn::Reply(reply_text("started a helper")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c2",
                "read",
                json!({"path": "proc://"}),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c3",
                "kill",
                json!({"id": "bg_1"}),
            )])),
            ScriptedTurn::Reply(reply_text("stopped it")),
            // A retained helper delivers nothing, so no wake consumes a turn between runs.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c4",
                "kill",
                json!({"id": "bg_1"}),
            )])),
            ScriptedTurn::Reply(reply_text("already stopped")),
        ],
    )
    .await.axo;
    let options = bash_options(dir.path());
    let pid_file = options.cwd.join("sleep.pid");
    let session = host.create_session(options).await.unwrap();

    let started = Instant::now();
    assert_eq!(
        within(session.prompt("Start a detached helper."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the command returned after {:?}",
        started.elapsed()
    );
    let entries = session.attach(None).await.missed;
    let output = tool_text(&entries, "c1");
    assert!(output.contains("started"), "{output}");
    assert!(output.contains("still running as bg_1"), "{output}");

    let deadline = Instant::now() + Duration::from_secs(2);
    let pid: u32 = loop {
        if let Ok(text) = std::fs::read_to_string(&pid_file)
            && let Ok(pid) = text.trim().parse()
        {
            break pid;
        }
        assert!(Instant::now() < deadline, "the helper never wrote its pid");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(!dead(pid), "the helper {pid} must outlive its command");

    assert_eq!(
        within(session.prompt("List the jobs, then stop the helper."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let entries = session.attach(None).await.missed;
    let listing = tool_text(&entries, "c2");
    assert!(listing.contains("bg_1  helpers running"), "{listing}");
    let stopped = tool_text(&entries, "c3");
    assert!(stopped.contains("Stopping bg_1."), "{stopped}");

    let deadline = Instant::now() + Duration::from_secs(3);
    while !dead(pid) {
        assert!(
            Instant::now() < deadline,
            "the helper {pid} survived its kill"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let lines = journal(&session);
    let kill = only(&lines, "kill result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "c3"
    });
    assert_eq!(
        lines[kill]["message"]["details"],
        json!({"id": "bg_1", "stopping": true})
    );

    // A never-promoted job leaves the registry once its container closes.
    until(|| session.jobs().iter().all(|job| job.id != "bg_1")).await;
    assert_eq!(
        within(session.prompt("Stop it again.")).await.unwrap(),
        RunOutcome::Done
    );
    let entries = session.attach(None).await.missed;
    assert_eq!(tool_text(&entries, "c4"), "bg_1 is not running.");
    let lines = journal(&session);
    let again = only(&lines, "second kill result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "c4"
    });
    assert_eq!(
        lines[again]["message"]["details"],
        json!({"id": "bg_1", "stopping": false})
    );
    session.shutdown().await;
}

#[tokio::test]
async fn host_job_api_reports_and_kills() {
    let dir = tempfile::tempdir().unwrap();
    let common::Host { axo, api: _api, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": "sleep 30", "async": true}),
            )])),
            ScriptedTurn::Reply(reply_text("started it")),
            // The stopped job's result wakes the idle session once.
            ScriptedTurn::Reply(reply_text("it was stopped")),
        ],
    )
    .await;
    let session = axo.create_session(bash_options(dir.path())).await.unwrap();
    let mut events = session.attach(None).await.events;
    let mut rows = BTreeMap::new();

    assert_eq!(
        within(session.prompt("Run it in the background."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let jobs = session.jobs();
    assert_eq!(jobs.len(), 1, "{jobs:?}");
    let JobKind::Command {
        artifact,
        command,
        tool,
        cwd,
        promotion,
        promoted_at,
        ended_at,
        exit,
    } = &jobs[0].kind
    else {
        panic!("expected a command job");
    };
    assert_eq!(command, "sleep 30");
    assert_eq!(tool, "bash");
    assert_eq!(cwd, &dir.path().join("work"));
    assert_eq!(*promotion, Some(Promotion::Async));
    assert!(promoted_at.is_some());
    assert_eq!(*ended_at, None);
    assert_eq!(*exit, None);
    assert_eq!(jobs[0].id, "bg_1");
    assert_eq!(jobs[0].call_id.as_deref(), Some("c1"));
    assert!(jobs[0].started_at > 0);
    assert!(jobs[0].messages.is_empty());
    assert_eq!(jobs[0].status, JobStatus::Running);
    let running = jobs.clone();
    assert_eq!(session.attach(None).await.live.jobs, running);
    await_jobs(&mut events, &mut rows, &running).await;
    let listing = read_url(&session, "proc://").await;
    assert!(
        listing.starts_with("bg_1  running (") && listing.ends_with(", async)  sleep 30"),
        "unexpected proc:// listing: {listing}"
    );

    let before_kill = last_seq(&session).await;
    assert!(session.kill_job("bg_1").stopping);
    common::delivered(&session, "bg_1").await;
    until(|| {
        session.jobs().iter().any(|job| {
            job.id == "bg_1"
                && job
                    .messages
                    .iter()
                    .any(|message| message.delivery == MessageDelivery::Delivered)
        })
    })
    .await;
    let failed = session.jobs();
    assert_eq!(failed[0].status, JobStatus::Failed);
    assert!(matches!(
        failed[0].kind,
        JobKind::Command {
            exit: Some(CommandExit::Killed { by: Killer::Host }),
            ended_at: Some(_),
            ..
        }
    ));
    assert_eq!(failed[0].messages.len(), 1);
    assert_eq!(failed[0].messages[0].delivery, MessageDelivery::Delivered);
    await_jobs(&mut events, &mut rows, &failed).await;
    // The result lands before the container closes; once closed, nothing is left to stop.
    let deadline = Instant::now() + Duration::from_secs(3);
    while session.kill_job("bg_1").stopping {
        assert!(Instant::now() < deadline, "bg_1 never closed");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!session.kill_job("bg_9").stopping, "unknown job");
    assert!(!session.kill_job("x").stopping, "invalid id");

    // `proc://` renders the same states with compact metadata (elapsed, promotion/exit).
    let failed_listing = read_url(&session, "proc://").await;
    assert!(
        failed_listing.starts_with("bg_1  failed (")
            && failed_listing.ends_with(", killed by host)  sleep 30"),
        "unexpected proc:// listing: {failed_listing}"
    );
    let detail = read_url(&session, "proc://bg_1").await;
    assert!(
        detail.starts_with("Job: bg_1\nCommand: sleep 30\n")
            && detail.contains("\nStatus: failed (")
            && detail.contains("\nStarted via: async")
            && detail.contains("\nExit: killed by host")
            && detail.contains(&format!("\nOutput: artifact://{artifact}")),
        "{detail}"
    );
    // Result and transcript paths belong to subagents only.
    for path in ["bg_1/result", "bg_1/transcript", "bg_1/result/0"] {
        let error = common::read_scheme(session.schemes(), &format!("proc://{path}"))
            .await
            .unwrap_err();
        assert!(
            error.starts_with("Unsupported proc:// path"),
            "{path}: {error}"
        );
    }

    await_run_end(&session, before_kill).await;
    session.shutdown().await;
    let (header, entries) = axo.open_session_read(session.path()).await.unwrap();
    assert_eq!(jobs_from_entries(&header, &entries), session.jobs());
    let end = entries
        .iter()
        .find_map(|seq| match &*seq.entry {
            Entry::JobEnd { text, exit, .. } => Some((text, exit)),
            _ => None,
        })
        .unwrap();
    assert_eq!(end.0, "Command was stopped by the user");
    assert_eq!(*end.1, Some(CommandExit::Killed { by: Killer::Host }));
}

#[tokio::test]
async fn shutdown_interrupts_background_commands() {
    let dir = tempfile::tempdir().unwrap();
    let common::Host { axo, api: _api, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": "sleep 30", "async": true}),
            )])),
            ScriptedTurn::Reply(reply_text("started it")),
        ],
    )
    .await;
    let session = axo.create_session(bash_options(dir.path())).await.unwrap();
    assert_eq!(
        within(session.prompt("Run it in the background."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    session.shutdown().await;
    until(|| {
        matches!(
            session.jobs()[0].kind,
            JobKind::Command {
                exit: Some(CommandExit::Interrupted),
                ..
            }
        )
    })
    .await;
    assert!(
        read_url(&session, "proc://bg_1")
            .await
            .contains("Command was interrupted when the session closed")
    );
}

#[tokio::test]
async fn resume_wakes_delivers_results_an_abort_paused() {
    let dir = tempfile::tempdir().unwrap();
    let common::Host { axo, api, .. } = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({"command": "sleep 1; echo done", "async": true}),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("c2", "hang", json!({}))])),
            ScriptedTurn::Reply(reply_text("it printed done")),
        ],
    )
    .await;
    let mut options = bash_options(dir.path());
    let factory: ToolFactory =
        Arc::new(|_: &Arc<SessionTools>| -> Arc<dyn Tool> { Arc::new(Hang) });
    options.host.tools = vec![axo::HostTool::direct(factory)];
    let session = axo.create_session(options).await.unwrap();

    // Abort while the hang tool runs; the background job is still pending then.
    let mut events = session.attach(None).await.events;
    let stop = async {
        loop {
            if let SessionEvent::Agent(AgentEvent::ToolExecutionStart { name, .. }) =
                &*events.recv().await.unwrap()
                && name == "hang"
            {
                session.abort();
                return;
            }
        }
    };
    let (outcome, ()) = within(async { tokio::join!(session.prompt("start"), stop) }).await;
    assert!(matches!(outcome.unwrap(), RunOutcome::Aborted(_)));
    assert!(session.attach(None).await.live.auto_paused);

    // The job ends while paused: nothing delivers it.
    until(|| {
        matches!(
            session.jobs()[0].kind,
            JobKind::Command { exit: Some(_), .. }
        )
    })
    .await;
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(api.requests().len(), 2, "auto-pause holds the result");

    let after = last_seq(&session).await;
    let mut events = session.attach(None).await.events;
    session.resume_wakes();
    within(async {
        loop {
            if let SessionEvent::AutoPaused { paused } = &*events.recv().await.unwrap() {
                assert!(!paused);
                return;
            }
        }
    })
    .await;
    assert!(!session.attach(None).await.live.auto_paused);
    await_run_end(&session, after).await;
    let requests = api.requests();
    assert_eq!(requests.len(), 3);
    let users = user_texts(&requests[2]);
    assert!(
        users
            .iter()
            .any(|text| text.contains("Background job results:") && text.contains("done")),
        "{users:#?}"
    );
    session.shutdown().await;
}
