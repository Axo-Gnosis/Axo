use crate::common;

use std::path::Path;

use axo::{
    Entry, JobKind, SessionEvent, SpawnRequest, TeamHandle, TeamMemberRequest, TeamRef, TeamRequest,
};
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{Message, ScriptedTurn};
use common::{
    Gated, delivered, entry, journal, message_text, only, options, runs_ended, spawn_team,
    team_options, tool_result, until, wait_child_waiting, wait_job_end, within,
};
use serde_json::{Value, json};
use tokio::sync::broadcast;

fn pair_files(dir: &Path) {
    let agents = dir.join("agents");
    std::fs::create_dir_all(&agents).unwrap();
    for (name, text) in [
        ("alpha", "---\nmodel: test/a\n---\nAlpha does A.\n"),
        ("beta", "---\nmodel: test/b\n---\nBeta does B.\n"),
        (
            "pair",
            "---\nmembers: [{agent: alpha, as: a}, {agent: beta, as: b}]\n---\nWork together.\n",
        ),
    ] {
        std::fs::write(agents.join(format!("{name}.md")), text).unwrap();
    }
}

#[tokio::test]
async fn team_members_message_each_other_and_the_parent() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"},{"id":"child"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 6],
    )
    .await;
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    "w1",
                    "send",
                    json!({"to":"team","message":"hello b","wake":["b"]}),
                ),
                ("w2", "send", json!({"to":"parent","message":"progress"})),
            ])),
            ScriptedTurn::Reply(reply_text("a done")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("x1", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("b done")),
        ],
    );
    let parent = host
        .axo
        .create_session(team_options(dir.path()))
        .await
        .unwrap();
    // b's own mail count on its row: posted mail shows as 1 until b takes it.
    let mut events = parent.attach(None).await.events;
    let b_mail = tokio::spawn(async move {
        let mut counts: Vec<u32> = Vec::new();
        loop {
            match events.recv().await.as_deref() {
                Ok(SessionEvent::Job(job)) if job.id == "agent_2" => {
                    let JobKind::Child { unread_mail, .. } = job.kind else {
                        continue;
                    };
                    if counts.last() != Some(&unread_mail) {
                        counts.push(unread_mail);
                    }
                    if counts.ends_with(&[1, 0]) {
                        return counts;
                    }
                }
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => return counts,
            }
        }
    });
    let handle: TeamHandle = parent
        .spawn_team(TeamRequest {
            members: vec![
                TeamMemberRequest {
                    name: "a".into(),
                    agent: Some("alpha".into()),
                    ..Default::default()
                },
                TeamMemberRequest {
                    name: "b".into(),
                    agent: Some("beta".into()),
                    ..Default::default()
                },
            ],
            tasks: [("a".into(), "start".into()), ("b".into(), "start".into())].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(handle.team, "team_1");
    for (job, result) in [("agent_1/2", "a done"), ("agent_2", "b done")] {
        entry(
            &parent,
            |entry| matches!(entry, Entry::JobEnd { job_id, text, .. } if job_id == job && text == result),
        )
        .await;
    }
    let counts = within(b_mail).await.unwrap();
    assert!(counts.ends_with(&[1, 0]), "{counts:?}");

    let lines = journal(&parent);
    let note = only(&lines, "parent note", |v| {
        v["type"] == "job_end"
            && v["jobId"] == "agent_1"
            && v["note"] == true
            && v["text"] == "progress"
    });
    let result = only(&lines, "a result", |v| {
        v["type"] == "job_end" && v["jobId"] == "agent_1/2"
    });
    assert!(note < result);
    let jobs = parent.jobs();
    let a = jobs.iter().find(|job| job.id == "agent_1").unwrap();
    assert!(matches!(
        &a.kind,
        JobKind::Child { team: Some(team), unread_mail: 0, .. }
            if team == &TeamRef { id: "team_1".into(), member: "a".into(), name: None }
    ));
    let b = jobs.iter().find(|job| job.id == "agent_2").unwrap();
    assert!(matches!(&b.kind, JobKind::Child { unread_mail: 0, .. }));
    assert_eq!(handle.members[0].0, "a");
    assert_eq!(handle.members[1].0, "b");
    let a_lines = journal(&handle.members[0].1.session);
    let b_lines = journal(&handle.members[1].1.session);
    let mail = only(&b_lines, "mail submission", |v| {
        v["type"] == "submission" && v["kind"] == "mail"
    });
    for (call, expected_text_prefix, expected_to, expected_scope, expected_delivery) in [
        (
            "w1",
            "Posted #",
            "team",
            axo::RoomScope::Team {
                owner_session_id: parent.id().into(),
                team_id: "team_1".into(),
                name: None,
            },
            axo::RecipientDelivery {
                session_id: handle.members[1].1.session.id().into(),
                label: "b".into(),
                submission_id: Some(b_lines[mail]["submissionId"].as_str().unwrap().into()),
                message_ref: None,
                status: axo::RecipientStatus::Queued,
            },
        ),
        (
            "w2",
            "Sent to your parent.",
            "parent",
            axo::RoomScope::Board,
            axo::RecipientDelivery {
                session_id: parent.id().into(),
                label: "main".into(),
                submission_id: None,
                message_ref: Some("agent_1".into()),
                status: axo::RecipientStatus::Queued,
            },
        ),
    ] {
        let sent = only(&a_lines, "send result", |v| {
            v["type"] == "message" && v["message"]["toolCallId"] == call
        });
        let text = message_text(&a_lines[sent]);
        assert!(
            text.starts_with(expected_text_prefix),
            "expected {text:?} to start with {expected_text_prefix:?}"
        );
        let receipt: axo::SendReceipt =
            serde_json::from_value(a_lines[sent]["message"]["details"].clone()).unwrap();
        assert_eq!(receipt.to, expected_to);
        assert_eq!(receipt.scope, expected_scope);
        assert_eq!(receipt.deliveries, vec![expected_delivery]);
        assert!(!receipt.message_id.is_empty());
        assert!(receipt.seq.is_some());
        assert!(!receipt.held);
        assert!(
            !a_lines[sent]["message"]["isError"]
                .as_bool()
                .unwrap_or(false)
        );
    }
    let prov = &b_lines[mail]["provenance"];
    assert_eq!(prov["kind"], "agent");
    assert_eq!(prov["sessionId"], handle.members[0].1.session.id());
    assert_eq!(prov["route"], "mail");
    assert_eq!(prov["name"], "a");
    assert_eq!(prov["callId"], "w1");
    assert!(prov["coordinationId"].is_string());
    assert_eq!(prov["room"]["kind"], "team");
    let mail_text = b_lines[mail]["parts"][0]["text"].as_str().unwrap();
    assert!(
        mail_text.starts_with("[#") && mail_text.ends_with(" · # team_1 · a -> @b]\nhello b"),
        "unexpected team mail header: {mail_text:?}"
    );
    let received = only(&b_lines, "consumed mail", |v| {
        v["type"] == "message" && v["submissionId"] == b_lines[mail]["submissionId"]
    });
    assert!(mail < received);

    let requests = host.api.requests();
    let first_a = requests.iter().find(|r| r.model.id == "a").unwrap();
    let team_section = first_a
        .transcript
        .iter()
        .find_map(|message| match message {
            Message::System(system) => system.sections.as_ref()?.get("team")?.as_deref(),
            _ => None,
        })
        .unwrap();
    for text in ["- a (you): Alpha does A", "- b: Beta does B"] {
        assert!(team_section.contains(text), "{team_section}");
    }
    for model in ["a", "b"] {
        assert_eq!(requests.iter().filter(|r| r.model.id == model).count(), 2);
    }
    parent.shutdown().await;
}

#[tokio::test]
async fn mail_waits_unread_on_a_paused_member_until_resume_wakes() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"},{"id":"child"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 6],
    )
    .await;
    let gate = Gated::new();
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_text("a done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "w1",
                "send",
                json!({"to":"team","message":"hello b","wake":["b"]}),
            )])),
            ScriptedTurn::Reply(reply_text("a sent")),
            ScriptedTurn::Reply(reply_tool_calls(&[("w2", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("a wait failed")),
        ],
    );
    // b runs a gated tool call so a can queue team mail while b is running,
    // then b is stopped, leaving b auto_paused with that mail still unread.
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("gb", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("b read mail")),
        ],
    );
    let mut opts = team_options(dir.path());
    opts.host.tools.push(gate.tool());
    let parent = host.axo.create_session(opts).await.unwrap();
    let handle = parent
        .spawn_team(TeamRequest {
            members: vec![
                TeamMemberRequest {
                    name: "a".into(),
                    agent: Some("alpha".into()),
                    ..Default::default()
                },
                TeamMemberRequest {
                    name: "b".into(),
                    agent: Some("beta".into()),
                    ..Default::default()
                },
            ],
            tasks: [("a".into(), "start".into()), ("b".into(), "start".into())].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let (a, b) = (&handle.members[0].1, &handle.members[1].1);
    entry(
        &parent,
        |entry| matches!(entry, Entry::JobEnd { job_id, .. } if job_id == &a.job),
    )
    .await;
    within(gate.started.notified()).await;
    let unread = || {
        parent
            .jobs()
            .into_iter()
            .find(|job| job.id == b.job)
            .and_then(|job| match job.kind {
                JobKind::Child { unread_mail, .. } => Some(unread_mail),
                _ => None,
            })
            .unwrap()
    };

    // a wakes running b on # team; then b is stopped, leaving b auto_paused with that mail unread.
    within(a.session.steer("Mail b.")).await.unwrap();
    runs_ended(&a.session, 2).await;
    until(|| unread() == 1).await;
    b.session.abort();
    gate.release.notify_one();
    entry(
        &parent,
        |entry| matches!(entry, Entry::JobEnd { job_id, .. } if job_id == &b.job),
    )
    .await;
    let attached = b.session.attach(None).await;
    assert!(attached.live.auto_paused && !attached.live.running);
    assert_eq!(unread(), 1);
    let b_requests = || {
        host.api
            .requests()
            .iter()
            .filter(|r| r.model.id == "b")
            .count()
    };
    assert_eq!(b_requests(), 1);
    let lines = journal(&b.session);
    let mail = only(&lines, "mail submission", |v| {
        v["type"] == "submission" && v["kind"] == "mail"
    });
    assert!(
        !lines
            .iter()
            .any(|v| v["type"] == "message" && v["submissionId"] == lines[mail]["submissionId"])
    );

    // Waiting while b is paused with unread mail exits cleanly as AllIdle (not a deadlock error).
    within(a.session.steer("Wait on b.")).await.unwrap();
    runs_ended(&a.session, 3).await;
    let a_lines = journal(&a.session);
    let waited = only(&a_lines, "all-idle wait on paused teammate", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "w2"
    });
    assert_eq!(a_lines[waited]["message"]["isError"], false);
    assert_eq!(a_lines[waited]["message"]["details"]["reason"], "idle");
    assert!(
        message_text(&a_lines[waited])
            .starts_with("No other members of team_1 are running (all idle)")
    );
    // An explicit wake lifts the pause and delivers the mail (peer-origin run, does not wake parent).
    let mut events = attached.events;
    b.session.resume_wakes();
    within(async {
        loop {
            match events.recv().await.as_deref() {
                Ok(SessionEvent::AutoPaused { paused: false }) => return,
                Ok(_) | Err(broadcast::error::RecvError::Lagged(_)) => {}
                Err(broadcast::error::RecvError::Closed) => panic!("closed before unpause"),
            }
        }
    })
    .await;
    runs_ended(&b.session, 2).await;
    until(|| unread() == 0).await;
    assert_eq!(b_requests(), 2);
    let lines = journal(&b.session);
    let mail = only(&lines, "mail submission", |v| {
        v["type"] == "submission" && v["kind"] == "mail"
    });
    only(&lines, "consumed mail", |v| {
        v["type"] == "message" && v["submissionId"] == lines[mail]["submissionId"]
    });
    parent.shutdown().await;
}

#[tokio::test]
async fn mutual_wait_fails_both_waits() {
    let dir = tempfile::tempdir().unwrap();
    pair_files(dir.path());
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"},{"id":"child"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 6],
    )
    .await;
    host.config.user.lock().unwrap().layer.agent_roots = vec![dir.path().join("agents")];
    for (model, call, result) in [("a", "wa", "a done"), ("b", "wb", "b done")] {
        host.api.lane(
            model,
            vec![
                ScriptedTurn::Reply(reply_tool_calls(&[(call, "wait", json!({}))])),
                ScriptedTurn::Reply(reply_text(result)),
            ],
        );
    }
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    let handle = parent
        .spawn_team(TeamRequest {
            team: Some("pair".into()),
            tasks: [("a".into(), "go".into()), ("b".into(), "go".into())].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    for (_, member) in &handle.members {
        let job = parent
            .jobs()
            .into_iter()
            .find(|job| job.id == member.job)
            .unwrap();
        assert!(
            matches!(
                &job.kind,
                JobKind::Child { team: Some(TeamRef { id, name: Some(name), .. }), .. }
                    if id == "team_1" && name == "pair"
            ),
            "{job:?}"
        );
    }
    for ((_, member), call) in handle.members.iter().zip(["wa", "wb"]) {
        entry(
            &parent,
            |entry| matches!(entry, Entry::JobEnd { job_id, .. } if job_id == &member.job),
        )
        .await;
        let lines = journal(&member.session);
        let waited = only(&lines, "mutual wait result", |v| {
            v["type"] == "message" && v["message"]["toolCallId"] == call
        });
        assert_eq!(lines[waited]["message"]["isError"], true);
        assert!(
            message_text(&lines[waited])
                .starts_with("Mutual wait: every running member of team_1 is waiting")
        );
    }
    let requests = host.api.requests();
    for model in ["a", "b"] {
        assert_eq!(requests.iter().filter(|r| r.model.id == model).count(), 2);
    }
    parent.shutdown().await;
}

#[tokio::test]
async fn outsider_cannot_message_team_members() {
    let dir = tempfile::tempdir().unwrap();
    pair_files(dir.path());
    std::fs::write(
        dir.path().join("agents/gamma.md"),
        "---\nmodel: test/c\n---\nGamma does C.\n",
    )
    .unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"},{"id":"child"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 6],
    )
    .await;
    host.config.user.lock().unwrap().layer.agent_roots = vec![dir.path().join("agents")];
    host.api
        .lane("a", vec![ScriptedTurn::Reply(reply_text("a done"))]);
    host.api
        .lane("b", vec![ScriptedTurn::Reply(reply_text("b done"))]);
    host.api.lane(
        "c",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "send",
                json!({"to":"b","message":"hi"}),
            )])),
            ScriptedTurn::Reply(reply_text("c done")),
        ],
    );
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    let team = parent
        .spawn_team(TeamRequest {
            team: Some("pair".into()),
            tasks: [("a".into(), "go".into()), ("b".into(), "go".into())].into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let outsider = parent
        .spawn(SpawnRequest {
            agent: Some("gamma".into()),
            task: "try".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    for job in ["agent_1", "agent_2", "agent_3"] {
        entry(
            &parent,
            |entry| matches!(entry, Entry::JobEnd { job_id, .. } if job_id == job),
        )
        .await;
    }
    let lines = journal(&outsider.session);
    let rejected = only(&lines, "outsider send result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "c1"
    });
    assert_eq!(lines[rejected]["message"]["isError"], true);
    assert!(
        message_text(&lines[rejected]).starts_with(
            "No agent named b. Your subagents are agent_N; teams are team_N; broadcast is all; your parent is parent."
        )
    );
    let b = &team.members.iter().find(|(name, _)| name == "b").unwrap().1;
    assert!(
        !journal(&b.session)
            .iter()
            .any(|v| v["type"] == "submission" && v["kind"] == "mail")
    );
    parent.shutdown().await;
}

#[tokio::test]
async fn send_steer_starts_a_run_on_an_idle_child() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"},{"id":"child"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 6],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_text("first")),
            ScriptedTurn::Reply(reply_text("second")),
        ],
    );
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    let child = parent
        .spawn(SpawnRequest {
            task: "start".into(),
            model: Some("test/child".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    delivered(&parent, "agent_1").await;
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
                json!({"to":"agent_1","message":"more","steer":true}),
            )])),
            ScriptedTurn::Reply(reply_text("sent")),
            ScriptedTurn::Reply(reply_text("ack")),
        ],
    );
    within(parent.prompt("Steer the child.")).await.unwrap();
    let parent_lines = journal(&parent);
    let sent = only(&parent_lines, "steer result", |v| {
        v["type"] == "message" && v["message"]["toolCallId"] == "s1"
    });
    assert_eq!(message_text(&parent_lines[sent]), "Sent to agent_1.");
    entry(
        &parent,
        |entry| matches!(entry, Entry::JobEnd { job_id, text, .. } if job_id == "agent_1/2" && text == "second"),
    )
    .await;
    let lines = journal(&child.session);
    let submitted = only(&lines, "steer submission", |v| {
        v["type"] == "submission" && v["kind"] == "steer"
    });
    assert_eq!(lines[submitted]["parts"][0]["text"], "more");
    let consumed = only(&lines, "consumed steer", |v| {
        v["type"] == "message"
            && v["message"]["role"] == "user"
            && v["submissionId"] == lines[submitted]["submissionId"]
    });
    assert!(submitted < consumed);
    parent.shutdown().await;
}

#[tokio::test]
async fn spawn_tool_team_rerun_adopts_every_member() {
    let dir = tempfile::tempdir().unwrap();
    let mut turns = vec![ScriptedTurn::Reply(reply_tool_calls(&[
        (
            "s1",
            "spawn",
            json!({
                "members": [{"name":"a","agent":"agent://alpha"},{"name":"b","agent":"beta"}],
                "task": "check"
            }),
        ),
        ("w1", "wait", json!({})),
    ]))];
    turns.extend(vec![ScriptedTurn::Reply(reply_text("ack")); 8]);
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"},{"id":"child"}]),
        json!({}),
        turns,
    )
    .await;
    host.api
        .lane("a", vec![ScriptedTurn::Reply(reply_text("a done"))]);
    host.api
        .lane("b", vec![ScriptedTurn::Reply(reply_text("b done"))]);
    let opts = team_options(dir.path());
    let cwd = opts.cwd.clone();
    let parent = host.axo.create_session(opts).await.unwrap();
    let path = parent.path().to_path_buf();
    within(parent.prompt("go")).await.unwrap();
    until(|| {
        let lines = journal(&parent);
        ["agent_1", "agent_2"].iter().all(|job| {
            lines
                .iter()
                .any(|v| v["type"] == "job_end" && v["jobId"] == *job)
        })
    })
    .await;
    parent.shutdown().await;
    drop(parent);

    let original = std::fs::read_to_string(&path).unwrap();
    let mut kept = Vec::new();
    let mut cut = false;
    for line in original.lines() {
        let value: Value = serde_json::from_str(line).unwrap();
        if value["type"] == "message" && value["admittedJobs"] == json!(["agent_1", "agent_2"]) {
            cut = true;
            break;
        }
        kept.push(line);
    }
    assert!(cut, "missing team spawn admission receipt");
    std::fs::write(&path, format!("{}\n", kept.join("\n"))).unwrap();

    let parent = within(host.axo.open_session(&path, team_options(dir.path())))
        .await
        .unwrap();
    entry(&parent, |entry| matches!(entry, Entry::RunEnd { .. })).await;
    for job in ["agent_1", "agent_2"] {
        entry(
            &parent,
            |entry| matches!(entry, Entry::JobEnd { job_id, .. } if job_id == job),
        )
        .await;
    }
    let lines = journal(&parent);
    let starts: Vec<_> = lines
        .iter()
        .filter(|v| v["type"] == "child_start")
        .collect();
    assert_eq!(starts.len(), 2);
    for (start, (member, agent)) in starts.iter().zip([("a", "alpha"), ("b", "beta")]) {
        assert_eq!(start["callId"], "s1");
        assert_eq!(start["team"]["id"], "team_1");
        assert_eq!(start["team"]["member"], member);
        assert_eq!(start["agent"], agent);
    }
    let admitted = only(&lines, "team admission", |v| {
        v["type"] == "message" && v["admittedJobs"] == json!(["agent_1", "agent_2"])
    });
    assert_eq!(lines[admitted]["message"]["toolCallId"], "s1");
    assert!(message_text(&lines[admitted]).starts_with("Spawned team_1: a agent_1, b agent_2."));
    for (job, text) in [("agent_1", "a done"), ("agent_2", "b done")] {
        let ended = only(&lines, "child result", |v| {
            v["type"] == "job_end" && v["jobId"] == job
        });
        assert_eq!(lines[ended]["text"], text);
    }
    let requests = host.api.requests();
    for model in ["a", "b"] {
        assert_eq!(requests.iter().filter(|r| r.model.id == model).count(), 1);
    }
    assert_eq!(host.axo.list_sessions(&cwd).await.unwrap().len(), 3);
    parent.shutdown().await;
}

#[tokio::test]
async fn agent_reference_dispatches_a_named_team() {
    let dir = tempfile::tempdir().unwrap();
    pair_files(dir.path());
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "team",
                "spawn",
                json!({"agent":"agent://pair","tasks":{"a":"go","b":"go"}}),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;
    host.config.user.lock().unwrap().layer.agent_roots = vec![dir.path().join("agents")];
    for model in ["a", "b"] {
        host.api.lane(model, vec![ScriptedTurn::HangUntilCancel]);
    }
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    within(parent.prompt("go")).await.unwrap();
    let lines = journal(&parent);
    let receipt = only(&lines, "team receipt", |v| {
        v["message"]["toolCallId"] == "team"
    });
    assert_eq!(
        lines[receipt]["admittedJobs"],
        json!(["agent_1", "agent_2"])
    );
    parent.shutdown().await;
}

#[tokio::test]
async fn run_slots_release_in_wait_allows_revival_without_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"}]),
        json!({"subagents": {"maxConcurrent": 2}}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 8],
    )
    .await;
    host.api.lane(
        "c",
        vec![
            ScriptedTurn::Reply(reply_text("c initial")),
            ScriptedTurn::Reply(reply_text("c revived")),
        ],
    );
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("wa", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("a done")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("gb", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "sb",
                "send",
                json!({"to":"team","message":"wake a","wake":["a"]}),
            )])),
            ScriptedTurn::Reply(reply_text("b done")),
        ],
    );

    let gate = Gated::new();
    let mut opts = team_options(dir.path());
    opts.host.tools.push(gate.tool());
    let parent = host.axo.create_session(opts).await.unwrap();

    // Create an idle standalone child c (agent_1).
    let c = within(parent.spawn(SpawnRequest {
        agent: Some("gamma".into()),
        task: "init".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    wait_job_end(&parent, "agent_1").await;
    until(|| !c.session.is_running()).await;

    // Spawn 2-member team (a = agent_2, b = agent_3) occupying both run_slots.
    let team = spawn_team(&parent, &[("a", "alpha", "wait"), ("b", "beta", "work")]).await;
    let a = &team.members[0].1;

    within(gate.started.notified()).await;
    // Wait for a to issue wait and release its run slot; c can then acquire it while b is still gated.
    within(parent.send("agent_1", "revive while a waits", false, None))
        .await
        .unwrap();
    entry(
        &parent,
        |e| matches!(e, Entry::JobEnd { job_id, text, .. } if job_id == "agent_1/2" && text == "c revived"),
    )
    .await;

    gate.release.notify_one();
    for job in ["agent_2", "agent_3"] {
        wait_job_end(&parent, job).await;
    }

    let a_lines = journal(&a.session);
    let waited = tool_result(&a_lines, "wa");
    assert!(
        !waited["message"]["isError"].as_bool().unwrap_or(false),
        "wait must not fail with Mutual wait: {}",
        message_text(waited)
    );
    assert!(
        !message_text(waited).contains("Mutual wait"),
        "{}",
        message_text(waited)
    );
    parent.shutdown().await;
}

#[tokio::test]
async fn kill_team_stops_running_members_and_marks_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 6],
    )
    .await;
    let gate = Gated::new();
    host.api.lane(
        "a",
        vec![ScriptedTurn::Reply(reply_tool_calls(&[(
            "ga",
            "gate",
            json!({}),
        )]))],
    );
    host.api.lane(
        "b",
        vec![ScriptedTurn::Reply(reply_tool_calls(&[(
            "gb",
            "gate",
            json!({}),
        )]))],
    );

    let mut opts = team_options(dir.path());
    opts.host.tools.push(gate.tool());
    let parent = host.axo.create_session(opts).await.unwrap();
    let team = spawn_team(&parent, &[("a", "alpha", "wait"), ("b", "beta", "wait")]).await;
    within(gate.started.notified()).await;
    until(|| {
        let jobs = parent.jobs();
        team.members.iter().all(|(_, h)| {
            jobs.iter().any(|j| {
                j.id == h.job
                    && matches!(
                        &j.kind,
                        JobKind::Child {
                            progress: Some(p),
                            ..
                        } if !p.tools.is_empty()
                    )
            })
        })
    })
    .await;

    let receipt = parent.kill_job(&team.team);
    assert!(receipt.stopping, "{receipt:?}");
    for (_, handle) in &team.members {
        wait_job_end(&parent, &handle.job).await;
    }

    let jobs = parent.jobs();
    for (_, handle) in &team.members {
        let row = jobs
            .iter()
            .find(|job| job.id == handle.job)
            .expect("team member job row");
        assert!(
            matches!(row.kind, JobKind::Child { stopped: true, .. }),
            "killed member must be marked stopped: {row:?}"
        );
    }

    parent.shutdown().await;
}

#[tokio::test]
async fn team_wait_all_idle_returns_cleanly_with_unread_fyi_catchup() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("parent ok")); 4],
    )
    .await;
    let gate = Gated::new();
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("wa", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("a saw settled plan")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("gb", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "fyi",
                "send",
                json!({"to": "team", "message": "SETTLED PLAN: all done"}),
            )])),
            ScriptedTurn::Reply(reply_text("b done")),
        ],
    );

    let mut opts = team_options(dir.path());
    opts.host.tools.push(gate.tool());
    let parent = host.axo.create_session(opts).await.unwrap();
    let team = spawn_team(&parent, &[("a", "alpha", "wait"), ("b", "beta", "settle")]).await;
    let (_, a) = &team.members[0];
    let (_, b) = &team.members[1];

    within(gate.started.notified()).await;
    wait_child_waiting(&parent, &a.job).await;

    gate.release.notify_one();
    runs_ended(&b.session, 1).await;
    runs_ended(&a.session, 1).await;

    let a_lines = journal(&a.session);
    let waited = tool_result(&a_lines, "wa");
    assert_eq!(waited["message"]["isError"], false);
    assert_eq!(waited["message"]["details"]["reason"], "idle");
    let wait_text = message_text(waited);
    assert!(
        wait_text.starts_with("No other members of team_1 are running (all idle)"),
        "{wait_text}"
    );
    assert!(
        wait_text.contains("[# team_1 catch-up]") && wait_text.contains("SETTLED PLAN: all done"),
        "unread unaddressed FYI must be surfaced on AllIdle wait exit: {wait_text}"
    );

    parent.shutdown().await;
}

#[tokio::test]
async fn team_wait_wakes_with_unread_fyi_even_when_teammate_has_background_command() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("parent ok")); 6],
    )
    .await;
    let gate = Gated::new();
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("wa", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("a saw pass")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "bg",
                "bash",
                json!({"command": "sleep 30", "async": true}),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("wb", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_tool_calls(&[("kb", "kill", json!({"id": "bg_1"}))])),
            ScriptedTurn::Reply(reply_text("b cleaned up")),
        ],
    );
    host.api.lane(
        "c",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("gc", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "fyi",
                "send",
                json!({"to": "team", "message": "PASS: mystery verified"}),
            )])),
            ScriptedTurn::Reply(reply_text("c done")),
        ],
    );

    let mut opts = team_options(dir.path());
    opts.exec_env = common::bash_options(dir.path()).exec_env;
    opts.host.tools.push(gate.tool());
    let parent = host.axo.create_session(opts).await.unwrap();
    let team = spawn_team(
        &parent,
        &[
            ("a", "alpha", "wait"),
            ("b", "beta", "serve and wait"),
            ("c", "gamma", "verify"),
        ],
    )
    .await;
    let (_, a) = &team.members[0];
    let (_, b) = &team.members[1];
    let (_, c) = &team.members[2];

    within(gate.started.notified()).await;
    wait_child_waiting(&parent, &a.job).await;
    wait_child_waiting(&parent, &b.job).await;
    until(|| !b.session.jobs().is_empty()).await;

    gate.release.notify_one();
    runs_ended(&c.session, 1).await;
    runs_ended(&a.session, 1).await;
    runs_ended(&b.session, 1).await;

    for (name, session, call_id) in [("a", &a.session, "wa"), ("b", &b.session, "wb")] {
        let lines = journal(session);
        let waited = tool_result(&lines, call_id);
        assert_eq!(waited["message"]["isError"], false);
        assert_eq!(waited["message"]["details"]["reason"], "mail");
        let text = message_text(waited);
        assert!(
            text.contains("PASS: mystery verified"),
            "{name} should receive unread FYI despite teammate bg job: {text}"
        );
    }

    parent.shutdown().await;
}
