use crate::common;

use std::sync::{Arc, Mutex, OnceLock};

use axo::{
    AgentSpec, BashAccess, Definitions, Entry, HostTool, MessageDelivery, ModeSpec, RecoveryPolicy,
    SessionOptions, SessionTools, SpawnRequest, WriteRoot, WriteScope,
};
use axo_agent::Tool;
use axo_ai::testing::{RecordedRequest, reply_text, reply_tool_calls};
use axo_ai::{Message, ScriptedTurn, UserBlock};
use common::{
    Gated, Hang, delivered, entry, journal, message_text, only, options, read_scheme as read,
    request, tool_text, until, within,
};
use serde_json::{Value, json};

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {"findings": {"type": "array", "items": {"type": "string"}}},
        "required": ["findings"]
    })
}

fn tool_names(request: &RecordedRequest) -> Vec<&str> {
    request
        .transcript
        .iter()
        .filter_map(|message| match message {
            Message::System(system) => Some(system),
            _ => None,
        })
        .flat_map(|system| system.tools_added.iter().map(|tool| tool.name.as_str()))
        .collect()
}

#[tokio::test]
async fn spawn_tool_yields_structured_result() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    "s1",
                    "spawn",
                    json!({
                        "instructions": "You review.",
                        "tools": ["read"],
                        "output": schema(),
                        "task": "review it",
                        "model": "test/child"
                    }),
                ),
                ("w1", "wait", json!({})),
            ])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "r1",
                "read",
                json!({"path":"proc://agent_1/transcript:1+5"}),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "y1",
                "yield",
                json!({"findings":"oops"}),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "y2",
                "yield",
                json!({"findings":["a","b"]}),
            )])),
        ],
    );
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    within(parent.prompt("go")).await.unwrap();

    let lines = journal(&parent);
    let spawned = only(&lines, "spawn result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "s1"
    });
    let receipt = message_text(&lines[spawned]);
    assert!(receipt.starts_with("Spawned agent_1 ("), "{receipt}");
    assert!(!receipt.contains("agent://agent_"), "{receipt}");
    assert_eq!(lines[spawned]["admittedJobs"], json!(["agent_1"]));
    let started = only(&lines, "child start", |v| v["type"] == "child_start");
    assert_eq!(lines[started]["callId"], "s1");
    assert!(started < spawned);
    let end = only(&lines, "child result", |v| {
        v["type"] == "job_end" && v["jobId"] == "agent_1"
    });
    assert_eq!(lines[end]["text"], "{\"findings\":[\"a\",\"b\"]}");
    let waited = only(&lines, "wait result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "w1"
    });
    let waited_text = message_text(&lines[waited]);
    assert!(
        waited_text.contains("[agent_1] subagent\n{\"findings\":[\"a\",\"b\"]}"),
        "{waited_text}"
    );

    let requests = host.api.requests();
    let parent_request = requests.iter().find(|r| r.model.id == "m").unwrap();
    assert_eq!(
        tool_names(parent_request),
        [
            "read", "write", "edit", "bash", "grep", "find", "wait", "kill", "spawn", "send",
            "codemode"
        ]
    );
    let child_requests: Vec<_> = requests.iter().filter(|r| r.model.id == "child").collect();
    assert_eq!(child_requests.len(), 2);
    assert_eq!(tool_names(child_requests[0]), ["read", "send", "yield"]);
    let rejected = child_requests[1]
        .transcript
        .iter()
        .find_map(|message| match message {
            Message::ToolResult(result) if result.tool_call_id == "y1" => Some(result),
            _ => None,
        })
        .unwrap();
    assert!(rejected.is_error);
    assert!(
        rejected
            .content
            .iter()
            .filter_map(UserBlock::as_text)
            .any(|text| text.contains("Validation failed"))
    );

    let schemes = parent.schemes();
    assert_eq!(
        read(schemes, "proc://agent_1/result/findings/0")
            .await
            .unwrap(),
        "a"
    );
    let status = read(schemes, "proc://agent_1").await.unwrap();
    assert!(
        status.contains("Status: finished") && status.contains("Turns: 2"),
        "{status}"
    );
    assert!(!status.contains("Details:"));
    let old = read(schemes, "agent://agent_1/result").await.unwrap_err();
    assert!(old.contains("proc://agent_1/result"), "{old}");
    let transcript = only(&lines, "transcript result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "r1"
    });
    let text = message_text(&lines[transcript]);
    let (header, page) = text.split_once('\n').unwrap();
    assert!(
        header.starts_with("proc://agent_1/transcript:1-5 ("),
        "{text}"
    );
    assert_eq!(page.lines().count(), 5, "{text}");
    parent.shutdown().await;
}

#[tokio::test]
async fn spawn_rerun_adopts_existing_child() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    "s1",
                    "spawn",
                    json!({
                        "instructions": "You check.",
                        "task": "check",
                        "model": "test/child"
                    }),
                ),
                ("w1", "wait", json!({})),
            ])),
            ScriptedTurn::Reply(reply_text("ok")),
            ScriptedTurn::Reply(reply_text("resumed")),
            ScriptedTurn::Reply(reply_text("spare")),
        ],
    )
    .await;
    host.api
        .lane("child", vec![ScriptedTurn::Reply(reply_text("child done"))]);
    let opts = options(dir.path());
    let cwd = opts.cwd.clone();
    let parent = host.axo.create_session(opts).await.unwrap();
    let path = parent.path().to_path_buf();
    within(parent.prompt("go")).await.unwrap();
    parent.shutdown().await;
    drop(parent);

    let original = std::fs::read_to_string(&path).unwrap();
    let mut kept = Vec::new();
    let mut cut = false;
    for line in original.lines() {
        let value: Value = serde_json::from_str(line).unwrap();
        if value["type"] == "message" && value["admittedJobs"] == json!(["agent_1"]) {
            cut = true;
            break;
        }
        kept.push(line);
    }
    assert!(cut, "missing spawn admission receipt");
    let retained: Vec<Value> = kept
        .iter()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert!(retained.iter().any(|v| v["type"] == "run_start"));
    assert!(retained.iter().any(|v| {
        v["type"] == "message"
            && v["message"]["content"].as_array().is_some_and(|blocks| {
                blocks
                    .iter()
                    .any(|b| b["id"] == "s1" && b["name"] == "spawn")
            })
    }));
    assert_eq!(retained.last().unwrap()["type"], "child_start");
    assert_eq!(retained.last().unwrap()["callId"], "s1");
    assert!(!retained.iter().any(|v| v["type"] == "run_end"));
    std::fs::write(&path, format!("{}\n", kept.join("\n"))).unwrap();

    let parent = within(host.axo.open_session(&path, options(dir.path())))
        .await
        .unwrap();
    delivered(&parent, "agent_1").await;
    entry(&parent, |entry| matches!(entry, Entry::RunEnd { .. })).await;
    let lines = journal(&parent);
    let started = only(&lines, "child start", |v| v["type"] == "child_start");
    assert_eq!(lines[started]["callId"], "s1");
    let admission = only(&lines, "spawn admission", |v| {
        v["type"] == "message" && v["admittedJobs"] == json!(["agent_1"])
    });
    assert_eq!(lines[admission]["message"]["toolCallId"], "s1");
    assert!(message_text(&lines[admission]).starts_with("Spawned agent_1 ("));
    let end = only(&lines, "child result", |v| {
        v["type"] == "job_end" && v["jobId"] == "agent_1"
    });
    assert_eq!(lines[end]["text"], "child done");
    let delivery = only(&lines, "recovered wait delivery", |v| {
        v["deliveredJobs"] == json!(["agent_1"])
    });
    assert_eq!(lines[delivery]["message"]["toolCallId"], "w1");
    assert_eq!(
        host.api
            .requests()
            .iter()
            .filter(|r| r.model.id == "child")
            .count(),
        1
    );
    assert_eq!(host.axo.list_sessions(&cwd).await.unwrap().len(), 2);
    parent.shutdown().await;
}

#[tokio::test]
async fn mark_interrupted_admits_children_of_unfinished_spawn() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "s1",
                "spawn",
                json!({"task": "check", "model": "test/child"}),
            )])),
            ScriptedTurn::Reply(reply_text("ok")),
            ScriptedTurn::Reply(reply_text("spare")),
        ],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::HangUntilCancel,
            ScriptedTurn::Reply(reply_text("late")),
        ],
    );
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    let path = parent.path().to_path_buf();
    within(parent.prompt("go")).await.unwrap();
    until(|| host.api.requests().iter().any(|r| r.model.id == "child")).await;
    parent.shutdown().await;
    drop(parent);

    // A crash right after the child started, before the spawn result was written.
    let original = std::fs::read_to_string(&path).unwrap();
    let mut kept = Vec::new();
    for line in original.lines() {
        kept.push(line);
        let value: Value = serde_json::from_str(line).unwrap();
        if value["type"] == "child_start" {
            break;
        }
    }
    std::fs::write(&path, format!("{}\n", kept.join("\n"))).unwrap();

    let parent = within(host.axo.open_session(
        &path,
        SessionOptions {
            recovery: RecoveryPolicy::MarkInterrupted,
            ..options(dir.path())
        },
    ))
    .await
    .unwrap();
    entry(
        &parent,
        |entry| matches!(entry, Entry::JobEnd { job_id, .. } if job_id == "agent_1"),
    )
    .await;
    let lines = journal(&parent);
    let result = only(&lines, "interrupted spawn result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "s1"
    });
    assert_eq!(lines[result]["admittedJobs"], json!(["agent_1"]));
    assert!(message_text(&lines[result]).contains("It started agent_1"));
    let end = only(&lines, "revived child result", |v| {
        v["type"] == "job_end" && v["jobId"] == "agent_1"
    });
    assert_eq!(lines[end]["text"], "late");
    parent.shutdown().await;
}

#[tokio::test]
async fn yield_outcomes() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ok")); 3],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "y",
                "yield",
                json!({"result":"hello"}),
            )])),
            ScriptedTurn::Reply(reply_text("plain")),
            ScriptedTurn::Reply(reply_text("still plain")),
            ScriptedTurn::Reply(reply_tool_calls(&[("y1", "yield", json!({"findings":1}))])),
            ScriptedTurn::Reply(reply_tool_calls(&[("y2", "yield", json!({"findings":1}))])),
            ScriptedTurn::Reply(reply_tool_calls(&[("y3", "yield", json!({"findings":1}))])),
        ],
    );
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    let mut children = Vec::new();
    for (index, output) in [json!({"type":"string"}), schema(), schema()]
        .into_iter()
        .enumerate()
    {
        let handle = parent
            .spawn(SpawnRequest {
                output: Some(output),
                ..request("return your result")
            })
            .await
            .unwrap();
        let job = format!("agent_{}", index + 1);
        assert_eq!(handle.job, job);
        entry(
            &parent,
            |entry| matches!(entry, Entry::JobEnd { job_id, .. } if job_id == &job),
        )
        .await;
        delivered(&parent, &job).await;
        until(|| {
            journal(&parent)
                .iter()
                .filter(|v| v["type"] == "run_end")
                .count()
                == index + 1
        })
        .await;
        children.push(handle);
    }

    let lines = journal(&parent);
    let string = only(&lines, "string result", |v| {
        v["type"] == "job_end" && v["jobId"] == "agent_1"
    });
    assert_eq!(lines[string]["text"], "hello");
    assert!(!lines[string]["isError"].as_bool().unwrap_or(false));
    let plain = only(&lines, "missing yield result", |v| {
        v["type"] == "job_end" && v["jobId"] == "agent_2"
    });
    assert_eq!(lines[plain]["isError"], true);
    assert!(lines[plain]["text"].as_str().unwrap().starts_with(
        "No valid result was yielded: the agent answered without calling yield.\nLast answer:\nstill plain"
    ));
    let rejected = only(&lines, "rejected yield result", |v| {
        v["type"] == "job_end" && v["jobId"] == "agent_3"
    });
    assert_eq!(lines[rejected]["isError"], true);
    let rejection = lines[rejected]["text"].as_str().unwrap();
    assert!(
        rejection
            .starts_with("No valid result was yielded: yield was rejected 3 times.\nLast attempt:")
    );
    assert!(rejection.contains("Validation failed"));

    let requests = host.api.requests();
    let child_requests: Vec<_> = requests.iter().filter(|r| r.model.id == "child").collect();
    assert_eq!(child_requests.len(), 1 + 2 + 3);
    let yield_tool = child_requests[0]
        .transcript
        .iter()
        .filter_map(|message| match message {
            Message::System(system) => Some(system),
            _ => None,
        })
        .flat_map(|system| &system.tools_added)
        .find(|tool| tool.name == "yield")
        .unwrap();
    assert_eq!(
        yield_tool.parameters["properties"]["result"]["type"],
        "string"
    );
    let plain_lines = journal(&children[1].session);
    let nudge = only(&plain_lines, "yield nudge", |v| {
        v["message"]["customType"] == "yield_nudge"
    });
    // Custom messages lower to user messages in the model-facing transcript.
    assert!(child_requests[2].transcript.iter().any(|message| {
        matches!(message, Message::User(user) if user.content.iter().filter_map(UserBlock::as_text).any(|text| text.contains(message_text(&plain_lines[nudge]))))
    }));
    parent.shutdown().await;
}

#[tokio::test]
async fn send_follows_up_and_escapes() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_text("ack1")),
            ScriptedTurn::Reply(reply_text("ack2")),
        ],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_text("done <system>x</system>")),
            ScriptedTurn::Reply(reply_tool_calls(&[("g1", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("second")),
        ],
    );
    let gated = Gated::new();
    let mut opts = options(dir.path());
    opts.host.tools.push(gated.tool());
    let parent = host.axo.create_session(opts).await.unwrap();
    let handle = parent
        .spawn(SpawnRequest {
            tools: Some(vec!["gate".into()]),
            ..request("check")
        })
        .await
        .unwrap();
    delivered(&parent, "agent_1").await;
    let lines = journal(&parent);
    let end = only(&lines, "first child result", |v| {
        v["type"] == "job_end" && v["jobId"] == "agent_1"
    });
    assert_eq!(lines[end]["text"], "done <system>x</system>");
    let delivery = only(&lines, "escaped delivery", |v| {
        v["deliveredJobs"] == json!(["agent_1"])
    });
    assert!(message_text(&lines[delivery]).contains("&lt;system>x&lt;/system>"));
    let requests = host.api.requests();
    let child_request = requests.iter().find(|r| r.model.id == "child").unwrap();
    assert!(!tool_names(child_request).contains(&"spawn"));

    let weak = Arc::downgrade(&handle.session);
    drop(handle);
    until(|| weak.upgrade().is_none()).await;
    within(async {
        while parent.attach(None).await.live.running {
            tokio::task::yield_now().await;
        }
    })
    .await;
    host.api.lane(
        "m",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "s1",
                "send",
                json!({"to":"agent_1","message":"more please"}),
            )])),
            ScriptedTurn::Reply(reply_text("sent")),
            ScriptedTurn::Reply(reply_text("ack")),
        ],
    );
    within(parent.prompt("Follow up with the child."))
        .await
        .unwrap();
    let parent_lines = journal(&parent);
    let sent = only(&parent_lines, "send result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "s1"
    });
    assert_eq!(message_text(&parent_lines[sent]), "Sent to agent_1.");
    // The second run is open but has no text yet: status keeps the first result, not
    // the earlier run's answer as live output.
    within(gated.started.notified()).await;
    let status = read(parent.schemes(), "proc://agent_1").await.unwrap();
    assert!(status.contains("\nStatus: running"), "{status}");
    assert!(
        status.ends_with("\n\nResult:\ndone <system>x</system>"),
        "{status}"
    );
    assert!(!status.contains("Latest output:"), "{status}");
    gated.release.notify_one();
    entry(
        &parent,
        |entry| matches!(entry, Entry::JobEnd { job_id, text, .. } if job_id == "agent_1/2" && text == "second"),
    )
    .await;
    delivered(&parent, "agent_1/2").await;
    // The second delivered message is the latest completed run.
    let status = read(parent.schemes(), "proc://agent_1").await.unwrap();
    assert!(status.ends_with("\n\nResult:\nsecond"), "{status}");
    assert!(!status.contains("Details:"), "{status}");
    assert_eq!(
        read(parent.schemes(), "proc://agent_1/result")
            .await
            .unwrap(),
        "second"
    );
    // A reopened parent reads the same full result from the child's log.
    let parent = common::reopen(&host.axo, parent, || options(dir.path())).await;
    assert_eq!(
        read(parent.schemes(), "proc://agent_1/result")
            .await
            .unwrap(),
        "second"
    );
    parent.shutdown().await;
}

#[tokio::test]
async fn inspecting_a_pending_result_leaves_its_delivery_alone() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("g1", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("done")),
            ScriptedTurn::Reply(reply_text("ack")),
        ],
    )
    .await;
    host.api
        .lane("child", vec![ScriptedTurn::Reply(reply_text("payload 42"))]);
    let gated = Gated::new();
    let mut opts = options(dir.path());
    opts.host.tools.push(gated.tool());
    let parent = Arc::new(host.axo.create_session(opts).await.unwrap());
    // The parent sits in a tool call, so the child's result cannot be delivered yet.
    let run = tokio::spawn({
        let parent = parent.clone();
        async move { parent.prompt("go").await }
    });
    within(gated.started.notified()).await;
    parent.spawn(request("check")).await.unwrap();
    entry(
        &parent,
        |entry| matches!(entry, Entry::JobEnd { job_id, .. } if job_id == "agent_1"),
    )
    .await;
    let status = read(parent.schemes(), "proc://agent_1").await.unwrap();
    assert_eq!(status.matches("payload 42").count(), 1, "{status}");
    assert_eq!(
        read(parent.schemes(), "proc://agent_1/result")
            .await
            .unwrap(),
        "payload 42"
    );
    assert_ne!(
        parent.jobs()[0].messages[0].delivery,
        MessageDelivery::Delivered
    );
    gated.release.notify_one();
    delivered(&parent, "agent_1").await;
    within(run).await.unwrap().unwrap();
    parent.shutdown().await;
}

#[tokio::test]
async fn follow_up_on_idle_session_starts_a_run() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_text("a")),
            ScriptedTurn::Reply(reply_text("b")),
        ],
    )
    .await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    within(session.prompt("one")).await.unwrap();
    session.follow_up("two").await.unwrap();
    until(|| {
        journal(&session)
            .iter()
            .filter(|v| v["type"] == "run_end")
            .count()
            == 2
    })
    .await;
    let requests = host.api.requests();
    assert_eq!(requests.len(), 2);
    let last_user = requests[1]
        .transcript
        .iter()
        .filter_map(|message| match message {
            Message::User(user) => Some(user),
            _ => None,
        })
        .next_back()
        .unwrap();
    assert_eq!(
        last_user
            .content
            .iter()
            .filter_map(UserBlock::as_text)
            .collect::<Vec<_>>()
            .join("\n"),
        "two"
    );
    session.shutdown().await;
}

#[tokio::test]
async fn bash_and_write_ceilings_outlive_the_parent_mode() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"}, {"id":"child"}, {"id":"scoped"}]),
        json!({}),
        vec![],
    )
    .await;
    host.api.lane(
        "scoped",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "w",
                "write",
                json!({"path": "src.rs", "content": "escaped"}),
            )])),
            ScriptedTurn::Reply(reply_text("refused")),
        ],
    );
    let opts = SessionOptions {
        host: axo::Registrations {
            definitions: Definitions {
                modes: vec![ModeSpec {
                    name: "inspect".into(),
                    description: "Inspect without writing.".into(),
                    bash: BashAccess::ReadOnly,
                    writes: Some(vec!["local://".into(), "plans".into()]),
                    ..Default::default()
                }],
                ..Default::default()
            },
            ..Default::default()
        },
        ..options(dir.path())
    };
    let cwd = opts.cwd.clone();
    let parent = host.axo.create_session(opts).await.unwrap();
    parent.set_mode(Some("inspect")).await.unwrap();
    let restricted = within(parent.spawn(SpawnRequest {
        model: Some("test/scoped".into()),
        ..request("Inspect only.")
    }))
    .await
    .unwrap();
    parent.set_mode(None).await.unwrap();
    let free = within(parent.spawn(request("Inspect freely.")))
        .await
        .unwrap();

    let restricted_link = restricted.session.spawn_link().unwrap();
    assert_eq!(restricted_link.bash, BashAccess::ReadOnly);
    assert_eq!(
        restricted_link.writes,
        Some(WriteScope {
            layers: vec![vec![
                WriteRoot::Url("local://".into()),
                WriteRoot::Path(cwd.join("plans")),
            ]],
        })
    );
    let free_link = free.session.spawn_link().unwrap();
    assert_eq!(free_link.bash, BashAccess::Full);
    assert_eq!(free_link.writes, None);
    // The ceilings are durable: they live in the child's header.
    let header = |session: &axo::Session| -> Value {
        let text = std::fs::read_to_string(session.path()).unwrap();
        serde_json::from_str(text.lines().next().unwrap()).unwrap()
    };
    until(|| restricted.session.path().exists() && free.session.path().exists()).await;
    let (restricted_header, free_header) = (header(&restricted.session), header(&free.session));
    assert_eq!(restricted_header["spawn"]["bash"], "readOnly");
    assert_eq!(
        restricted_header["spawn"]["writes"],
        json!([[{"type": "url", "value": "local://"}, {"type": "path", "value": cwd.join("plans")}]])
    );
    assert!(free_header["spawn"].get("bash").is_none());
    assert!(free_header["spawn"].get("writes").is_none());

    // The child is bound by the ceiling although the parent has left the mode.
    let written = |v: &Value| v["type"] == "message" && v["message"]["toolCallId"] == "w";
    until(|| journal(&restricted.session).iter().any(written)).await;
    let lines = journal(&restricted.session);
    let result = &lines[only(&lines, "write result", written)];
    assert_eq!(result["message"]["isError"], true);
    assert!(
        message_text(result).contains("is outside the write scope (local://, "),
        "{result}"
    );
    assert!(!cwd.join("src.rs").exists());
    restricted.session.shutdown().await;
    free.session.shutdown().await;
    parent.shutdown().await;
}

#[tokio::test]
async fn child_scope_through_a_symlink_cannot_leave_the_ceiling() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"}, {"id":"child"}]),
        json!({}),
        vec![],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "ok",
                "write",
                json!({"path": "plans/ok.md", "content": "ready"}),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    );

    let captured_tools = Arc::new(Mutex::new(None));
    let parent_id = Arc::new(OnceLock::new());
    let opts = SessionOptions {
        host: axo::Registrations {
            definitions: Definitions {
                agents: vec![AgentSpec {
                    name: "planner".into(),
                    writes: Some(vec!["plans/ok.md".into(), "plans/linked".into()]),
                    ..Default::default()
                }],
                modes: vec![ModeSpec {
                    name: "plan".into(),
                    description: "Write only in plans.".into(),
                    bash: BashAccess::ReadOnly,
                    writes: Some(vec!["plans".into()]),
                    ..Default::default()
                }],
                ..Default::default()
            },
            tools: vec![HostTool::direct(Arc::new({
                let captured_tools = captured_tools.clone();
                let parent_id = parent_id.clone();
                move |tools: &Arc<SessionTools>| -> Arc<dyn Tool> {
                    if parent_id.get().is_some_and(|id| id != tools.session_id()) {
                        assert_eq!(tools.bash_access(), BashAccess::ReadOnly);
                        assert_eq!(
                            tools.write_scope(),
                            Some(WriteScope {
                                layers: vec![
                                    vec![
                                        WriteRoot::Path(tools.cwd.join("plans/ok.md")),
                                        WriteRoot::Path(tools.cwd.join("plans/linked")),
                                    ],
                                    vec![WriteRoot::Path(tools.cwd.join("plans"))],
                                ],
                            })
                        );
                    }
                    *captured_tools.lock().unwrap() = Some(tools.clone());
                    Arc::new(Hang)
                }
            }))],
            ..Default::default()
        },
        ..options(dir.path())
    };
    let cwd = opts.cwd.clone();
    std::fs::create_dir(cwd.join("plans")).unwrap();
    std::fs::create_dir(cwd.join("outside")).unwrap();
    std::os::unix::fs::symlink("../outside", cwd.join("plans/linked")).unwrap();
    std::os::unix::fs::symlink("plans/ok.md", cwd.join("ok-alias.md")).unwrap();

    let parent = host.axo.create_session(opts).await.unwrap();
    parent_id.set(parent.id().to_owned()).unwrap();
    assert!(captured_tools.lock().unwrap().take().is_some());
    parent.set_mode(Some("plan")).await.unwrap();
    let child = within(parent.spawn(SpawnRequest {
        agent: Some("planner".into()),
        ..request("Write the plan.")
    }))
    .await
    .unwrap();
    let tools = captured_tools.lock().unwrap().take().unwrap();
    assert_eq!(tools.session_id(), child.session.id());

    // Each denied target is allowed by just one layer. Check policy without writing.
    for path in ["plans/unlisted.md", "plans/linked/unlisted.md"] {
        let target = tools.locate(path).await.unwrap();
        let error = tools.check_write(&target).await.unwrap_err();
        assert!(
            error.0.contains("is outside the write scope ("),
            "{path}: {error}"
        );
    }
    entry(&child.session, |entry| {
        matches!(entry, Entry::RunEnd { .. })
    })
    .await;
    tool_text(&child.session.attach(None).await.missed, "ok");
    assert_eq!(
        std::fs::read_to_string(cwd.join("plans/ok.md")).unwrap(),
        "ready"
    );
    // Both layers permit this alias even though its spelling is outside plans/.
    let alias = tools.locate("ok-alias.md").await.unwrap();
    tools.check_write(&alias).await.unwrap();
    child.session.shutdown().await;
    parent.shutdown().await;
}

#[tokio::test]
async fn oversized_one_line_answer_reads_back_in_pages() {
    let answer: String = (0..10_240).map(|n| format!("{n:05} ")).collect();
    assert_eq!(answer.len(), 60 * 1024);
    let page = |id: &str, offset: usize| {
        ScriptedTurn::Reply(reply_tool_calls(&[(
            id,
            "read",
            json!({"path":"proc://agent_1/result", "lineBytes":{"line":1, "offset":offset}}),
        )]))
    };
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    "s1",
                    "spawn",
                    json!({"task":"answer", "model":"test/child"}),
                ),
                ("w1", "wait", json!({})),
            ])),
            page("r1", 0),
            ScriptedTurn::Reply(reply_text("first page")),
        ],
    )
    .await;
    host.api
        .lane("child", vec![ScriptedTurn::Reply(reply_text(&answer))]);
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    within(parent.prompt("go")).await.unwrap();

    let result = |lines: &[Value], id: &str| {
        let at = only(lines, id, |v| {
            v["type"] == "message" && v["message"]["toolCallId"] == id
        });
        lines[at]["message"].clone()
    };
    let lines = journal(&parent);
    let notice = result(&lines, "w1");
    let notice = notice["content"][0]["text"].as_str().unwrap();
    assert!(
        notice.contains("proc://agent_1/result") && notice.contains("lineBytes"),
        "{notice}"
    );
    assert!(!notice.contains(&answer[..1024]), "{notice}");

    let row = |message: &Value| {
        assert_ne!(message["isError"], true, "{message}");
        let text = message["content"][0]["text"].as_str().unwrap();
        text.lines()
            .find_map(|row| row.strip_prefix("1\t"))
            .unwrap_or_else(|| panic!("no row in {text}"))
            .to_owned()
    };
    let first = result(&lines, "r1");
    let next = first["details"]["reads"][0]["nextOffset"].as_u64().unwrap() as usize;
    let head = row(&first);
    assert_eq!(head.len(), next);

    host.api.lane(
        "m",
        vec![page("r2", next), ScriptedTurn::Reply(reply_text("done"))],
    );
    within(parent.prompt("more")).await.unwrap();
    let last = result(&journal(&parent), "r2");
    assert!(
        last["details"]["reads"][0].get("nextOffset").is_none(),
        "{last}"
    );
    assert_eq!(head + &row(&last), answer);
    parent.shutdown().await;
}

#[tokio::test]
async fn solo_spawn_naming_dedup_and_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_text("first done")),
            ScriptedTurn::Reply(reply_text("second done")),
            ScriptedTurn::Reply(reply_text("third done")),
        ],
    );

    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    let first = within(parent.spawn(SpawnRequest {
        name: Some("auth".into()),
        ..request("check auth")
    }))
    .await
    .unwrap();
    assert_eq!(first.name, "auth");

    let dup = within(parent.spawn(SpawnRequest {
        name: Some("auth".into()),
        ..request("check auth again")
    }))
    .await
    .unwrap();
    assert_eq!(dup.name, "auth-2");

    let fallback = within(parent.spawn(request("unlabeled work")))
        .await
        .unwrap();
    assert!(
        !fallback.name.starts_with("agent_"),
        "got {}",
        fallback.name
    );
    assert_ne!(fallback.name, "auth");
    assert_ne!(fallback.name, "auth-2");

    common::runs_ended(&first.session, 1).await;
    common::runs_ended(&dup.session, 1).await;
    common::runs_ended(&fallback.session, 1).await;
    parent.shutdown().await;
}

#[tokio::test]
async fn spawn_flat_model_combines_agent_instructions_and_team_shared_plus_member_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "sp_team",
                "spawn",
                json!({
                    "task": "Shared goal: build poster.",
                    "members": [
                        {
                            "name": "artist",
                            "agent": "alpha",
                            "instructions": "Keep lines crisp.",
                            "tools": ["read"],
                            "task": "Draw band 1."
                        },
                        {
                            "name": "reviewer",
                            "agent": "beta",
                            "instructions": "Check seams."
                        }
                    ]
                }),
            )])),
            ScriptedTurn::Reply(reply_text("spawned")),
        ],
    )
    .await;
    host.api
        .lane("a", vec![ScriptedTurn::Reply(reply_text("artist ok"))]);
    host.api
        .lane("b", vec![ScriptedTurn::Reply(reply_text("reviewer ok"))]);

    let parent = host
        .axo
        .create_session(common::team_options(dir.path()))
        .await
        .unwrap();
    within(parent.prompt("start team")).await.unwrap();
    common::runs_ended(&parent, 1).await;

    for job in ["agent_1", "agent_2"] {
        common::wait_job_end(&parent, job).await;
    }

    let reqs = host.api.requests();
    let req_a = reqs
        .iter()
        .find(|r| r.model.id == "a")
        .expect("artist request");
    let req_b = reqs
        .iter()
        .find(|r| r.model.id == "b")
        .expect("reviewer request");

    let agent_section = |req: &axo_ai::testing::RecordedRequest| -> String {
        req.transcript
            .iter()
            .find_map(|m| match m {
                axo_ai::Message::System(sys) => sys.sections.as_ref()?.get("agent")?.clone(),
                _ => None,
            })
            .unwrap_or_default()
    };
    assert!(
        agent_section(req_a).contains("Keep lines crisp."),
        "extra instructions must reach artist system prompt: {}",
        agent_section(req_a)
    );
    assert!(
        agent_section(req_b).contains("Check seams."),
        "extra instructions must reach reviewer system prompt: {}",
        agent_section(req_b)
    );

    let first_user = |req: &axo_ai::testing::RecordedRequest| -> String {
        req.transcript
            .iter()
            .find_map(|m| match m {
                axo_ai::Message::User(u) => Some(
                    u.content
                        .iter()
                        .filter_map(axo_ai::UserBlock::as_text)
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                _ => None,
            })
            .unwrap_or_default()
    };
    let user_a = first_user(req_a);
    assert!(
        user_a.contains("Shared goal: build poster.") && user_a.contains("Draw band 1."),
        "member with shared + specific task must receive both: {user_a}"
    );
    let user_b = first_user(req_b);
    assert!(
        user_b.contains("Shared goal: build poster.") && !user_b.contains("Draw band 1."),
        "member without specific task must receive shared task: {user_b}"
    );

    parent.shutdown().await;
}
