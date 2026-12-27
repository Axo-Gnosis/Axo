use crate::common;

use std::sync::Arc;

use axo::{
    Entry, EntryId, JobKind, JobStatus, MessageKind, ParticipantRecord, RecipientStatus, RoomScope,
    SendReceipt, SpawnRequest, TeamMemberRequest, TeamRequest, jobs_from_entries,
    load_coordination, load_coordination_history,
};
use axo_ai::ScriptedTurn;
use axo_ai::testing::{reply_text, reply_tool_calls};
use common::{
    Gated, journal, message_text, options, read_scheme, request, runs_ended, spawn_team,
    team_options, tool_result, transcript_text, until, wait_child_waiting, wait_job_end, within,
};
use serde_json::json;

// ---------------------------------------------------------------------------
// 1. Doorbell, catch-up, wake: ["team"], idle reset, started_at, & stopped skip
// ---------------------------------------------------------------------------

#[tokio::test]
async fn doorbell_catchup_wake_team_idle_reset_and_stopped_skip() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"},{"id":"c"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 8],
    )
    .await;
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "t1",
                "send",
                json!({"to":"team","message":"fyi before wake"}),
            )])),
            ScriptedTurn::Reply(reply_text("a posted")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "t2",
                "send",
                json!({"to":"team","message":"wake up b","wake":["b"]}),
            )])),
            ScriptedTurn::Reply(reply_text("a woke b")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "t_all",
                "send",
                json!({"to":"team","message":"everyone sync","wake":["team"]}),
            )])),
            ScriptedTurn::Reply(reply_text("a woke team")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "t3",
                "send",
                json!({"to":"team","message":"hey c","wake":["c"]}),
            )])),
            ScriptedTurn::Reply(reply_text("a tried c")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "tb1",
                "send",
                json!({"to":"team","message":"b self post"}),
            )])),
            ScriptedTurn::Reply(reply_text("b idle")),
            ScriptedTurn::Reply(reply_text("b woke")),
            ScriptedTurn::Reply(reply_text("b synced")),
        ],
    );
    host.api.lane(
        "c",
        vec![
            ScriptedTurn::Error("boom".into()),
            ScriptedTurn::Reply(reply_text("unreachable")),
        ],
    );

    let parent = host
        .axo
        .create_session(team_options(dir.path()))
        .await
        .unwrap();
    let handle = spawn_team(
        &parent,
        &[
            ("a", "alpha", "post fyi"),
            ("b", "beta", "post self"),
            ("c", "gamma", "fail"),
        ],
    )
    .await;
    let (a, b, c) = (
        &handle.members[0].1,
        &handle.members[1].1,
        &handle.members[2].1,
    );
    for job in ["agent_1", "agent_2", "agent_3"] {
        wait_job_end(&parent, job).await;
    }
    until(|| !a.session.is_running() && !b.session.is_running()).await;
    assert!(c.session.attach(None).await.live.auto_paused);
    let b_reqs = || {
        host.api
            .requests()
            .iter()
            .filter(|r| r.model.id == "b")
            .count()
    };
    let c_reqs = || {
        host.api
            .requests()
            .iter()
            .filter(|r| r.model.id == "c")
            .count()
    };
    assert_eq!(b_reqs(), 2, "unaddressed # team post must not wake b");
    assert_eq!(c_reqs(), 1);

    let first_b_started_at = parent
        .jobs()
        .into_iter()
        .find(|j| j.id == b.job)
        .unwrap()
        .started_at;
    let snap = parent.coordination_snapshot(None).unwrap();
    let fyi = snap
        .messages
        .iter()
        .find(|m| matches!(&m.scope, RoomScope::Team { .. }) && m.text == "fyi before wake")
        .expect("fyi logged under RoomScope::Team");
    assert!(
        fyi.recipients.is_empty(),
        "unaddressed post has 0 deliveries"
    );

    // Sleep briefly so peer revival started_at advances past original spawn time.
    tokio::time::sleep(std::time::Duration::from_millis(15)).await;

    // Wake Idle b; b receives catch-up containing fyi (not b's own post), returns to Finished,
    // refreshes started_at, clears active tools/waiting, and does NOT report JobEnd to parent.
    within(a.session.steer("wake b now")).await.unwrap();
    runs_ended(&b.session, 2).await;
    until(|| !b.session.is_running()).await;
    until(|| {
        parent
            .jobs()
            .into_iter()
            .find(|j| j.id == b.job)
            .is_some_and(|j| j.status == JobStatus::Finished)
    })
    .await;
    let peer_row = parent.jobs().into_iter().find(|j| j.id == b.job).unwrap();
    assert!(
        peer_row.started_at > first_b_started_at,
        "revival must refresh started_at: {} <= {}",
        peer_row.started_at,
        first_b_started_at
    );
    assert!(
        matches!(
            peer_row.kind,
            JobKind::Child {
                stopped: false,
                progress: Some(ref p),
                ..
            } if p.tools.is_empty() && !p.waiting
        ),
        "idle peer run must clear active tools/waiting and not be marked stopped: {peer_row:?}"
    );
    assert_eq!(b_reqs(), 3);
    assert!(
        !journal(&parent)
            .iter()
            .any(|v| v["type"] == "job_end" && v["jobId"] == "agent_2/2"),
        "peer-woken run must not report JobEnd to parent"
    );
    let b_requests: Vec<_> = host
        .api
        .requests()
        .into_iter()
        .filter(|r| r.model.id == "b")
        .collect();
    let wake_prompt = transcript_text(&b_requests[2]);
    assert!(wake_prompt.contains("[# team_1 catch-up]"), "{wake_prompt}");
    assert!(wake_prompt.contains("fyi before wake"), "{wake_prompt}");
    assert!(wake_prompt.contains("wake up b"), "{wake_prompt}");
    assert!(
        !wake_prompt.contains("b self post"),
        "catch-up must exclude b's own earlier post: {wake_prompt}"
    );
    until(|| {
        let snap = parent.coordination_snapshot(None).unwrap();
        snap.messages.iter().any(|m| {
            m.text == "wake up b"
                && m.recipients.iter().any(|r| {
                    r.session_id == b.session.id()
                        && matches!(r.status, RecipientStatus::Delivered { .. })
                })
        })
    })
    .await;

    // `wake: ["team"]` wakes idle b without waking parent (and skips stopped c).
    until(|| !a.session.is_running()).await;
    within(a.session.steer("ping team")).await.unwrap();
    runs_ended(&b.session, 3).await;
    until(|| !a.session.is_running() && !b.session.is_running()).await;
    assert_eq!(b_reqs(), 4);
    assert!(
        !journal(&parent)
            .iter()
            .any(|v| v["type"] == "job_end" && v["jobId"] == "agent_2/2"),
        "wake:[\"team\"] peer turn must not report JobEnd to parent"
    );

    // Peer wake targeting stopped (auto_paused) teammate c skips with SkippedStopped.
    within(a.session.steer("wake c now")).await.unwrap();
    runs_ended(&a.session, 4).await;
    let a_lines = journal(&a.session);
    let sent = tool_result(&a_lines, "t3");
    let receipt: SendReceipt = serde_json::from_value(sent["message"]["details"].clone()).unwrap();
    assert_eq!(receipt.deliveries.len(), 1);
    assert_eq!(receipt.deliveries[0].session_id, c.session.id());
    assert_eq!(
        receipt.deliveries[0].status,
        RecipientStatus::SkippedStopped
    );
    assert_eq!(c_reqs(), 1);

    parent.shutdown().await;
}

// ---------------------------------------------------------------------------
// 2. Unified board:// scheme (Board + team) does not mutate cursors
// ---------------------------------------------------------------------------

#[tokio::test]
async fn board_scheme_does_not_mutate_cursors() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 6],
    )
    .await;
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "r1",
                "send",
                json!({"to":"team","message":"room note"}),
            )])),
            ScriptedTurn::Reply(reply_text("a done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "r2",
                "send",
                json!({"to":"team","message":"catch up now","wake":["b"]}),
            )])),
            ScriptedTurn::Reply(reply_text("a woke b")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_text("b idle")),
            ScriptedTurn::Reply(reply_text("b caught up")),
        ],
    );

    let parent = host
        .axo
        .create_session(team_options(dir.path()))
        .await
        .unwrap();
    let handle = spawn_team(&parent, &[("a", "alpha", "post"), ("b", "beta", "wait")]).await;
    let (a, b) = (&handle.members[0].1, &handle.members[1].1);
    for job in ["agent_1", "agent_2"] {
        wait_job_end(&parent, job).await;
    }
    until(|| !a.session.is_running() && !b.session.is_running()).await;

    // Broadcast while b is idle so b has an unread Board post in the current wave.
    within(parent.broadcast("board note", None)).await.unwrap();

    // Reading board://, board://team, and board://team_1 returns messages without advancing b's cursors.
    let board_text = read_scheme(b.session.schemes(), "board://").await.unwrap();
    assert!(board_text.contains("board note"), "{board_text}");
    let room_text = read_scheme(b.session.schemes(), "board://team")
        .await
        .unwrap();
    assert!(room_text.contains("room note"), "{room_text}");
    let parent_room = read_scheme(parent.schemes(), "board://team_1")
        .await
        .unwrap();
    assert!(parent_room.contains("room note"), "{parent_room}");

    // Waking b afterwards must still deliver both unread posts as catch-up.
    within(a.session.steer("wake b")).await.unwrap();
    runs_ended(&b.session, 2).await;
    until(|| !b.session.is_running()).await;
    let b_requests: Vec<_> = host
        .api
        .requests()
        .into_iter()
        .filter(|r| r.model.id == "b")
        .collect();
    assert_eq!(b_requests.len(), 2);
    let woke_text = transcript_text(&b_requests[1]);
    assert!(woke_text.contains("[Board]"), "{woke_text}");
    assert!(woke_text.contains("board note"), "{woke_text}");
    assert!(woke_text.contains("[# team_1 catch-up]"), "{woke_text}");
    assert!(woke_text.contains("room note"), "{woke_text}");

    parent.shutdown().await;
}

// ---------------------------------------------------------------------------
// 3. Board never wakes main (active or idle) & side-chat stays private
// ---------------------------------------------------------------------------

#[tokio::test]
async fn board_never_wakes_main_and_keeps_side_chat_private() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("mg", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("main done")),
        ],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("cg", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("child done")),
            ScriptedTurn::Reply(reply_text("revived done")),
            ScriptedTurn::Reply(reply_text("side chat done")),
        ],
    );

    let main_gate = Gated::new();
    let child_gate = Gated::new();
    let mut opts = options(dir.path());
    opts.host.tools.push(main_gate.tool());
    opts.host.tools.push(child_gate.sequential("child_gate"));
    // Actually use `gate` on main and `child_gate`? Child lane uses `gate`, so share main_gate
    // or give child its own turn: main_gate notifies once for main, once for child.
    let parent = Arc::new(host.axo.create_session(opts).await.unwrap());

    let prompt_task = tokio::spawn({
        let parent = parent.clone();
        async move { parent.prompt("start main").await }
    });
    within(main_gate.started.notified()).await;

    let child = within(parent.spawn(SpawnRequest {
        name: Some("auth".into()),
        tools: Some(vec!["gate".into()]),
        ..request("work")
    }))
    .await
    .unwrap();
    assert_eq!(child.name, "auth");
    within(main_gate.started.notified()).await;

    // Steer running child via targeted broadcast while main is mid-turn.
    let receipt =
        within(parent.broadcast("direct steer", Some(vec![child.session.id().to_owned()])))
            .await
            .unwrap();
    assert_eq!(receipt.scope, RoomScope::Board);
    assert_eq!(receipt.deliveries.len(), 1);
    assert_eq!(receipt.deliveries[0].session_id, child.session.id());
    assert_eq!(receipt.deliveries[0].label, "auth");
    assert!(journal(&child.session).iter().any(|v| {
        v["type"] == "submission"
            && v["kind"] == "steer"
            && v["parts"][0]["text"]
                .as_str()
                .is_some_and(|t| t.contains("direct steer"))
    }));

    // Release main's gate first and verify quiet FYI alone does not wake main for an extra turn.
    let main_reqs = || {
        host.api
            .requests()
            .iter()
            .filter(|r| r.model.id == "m")
            .count()
    };
    main_gate.release.notify_one();
    within(prompt_task).await.unwrap().unwrap();
    runs_ended(&parent, 1).await;
    until(|| !parent.is_running()).await;
    assert_eq!(
        main_reqs(),
        2,
        "quiet FYI must not trigger an extra turn on main"
    );

    // Release child's gate so its parent-assigned initial run finishes (and settles parent's result run).
    main_gate.release.notify_one();
    runs_ended(&child.session, 1).await;
    until(|| !child.session.is_running() && !parent.is_running()).await;
    let main_reqs_before = main_reqs();

    // Targeted broadcast revives an idle solo child by label without waking idle main,
    // returns to Finished (never stuck Running), and posts reply to Board with empty recipients.
    let revive_receipt = within(parent.broadcast("follow up", Some(vec!["auth".into()])))
        .await
        .unwrap();
    assert_eq!(revive_receipt.deliveries.len(), 1);
    assert_eq!(revive_receipt.deliveries[0].session_id, child.session.id());
    runs_ended(&child.session, 2).await;
    until(|| !child.session.is_running()).await;
    until(|| {
        parent
            .jobs()
            .into_iter()
            .find(|j| j.id == child.job)
            .is_some_and(|j| j.status == JobStatus::Finished)
    })
    .await;

    let follow_sub = journal(&child.session)
        .into_iter()
        .find(|v| v["type"] == "submission" && v["kind"] == "follow_up")
        .expect("follow_up submission");
    assert_eq!(follow_sub["parts"][0]["text"], "follow up");
    assert!(
        !journal(&child.session).iter().any(|v| {
            v["type"] == "submission"
                && v["kind"] == "quiet"
                && v["parts"][0]["text"]
                    .as_str()
                    .is_some_and(|t| t.contains("follow up"))
        }),
        "current message must never self-duplicate into board catch-up"
    );

    let full_snap = parent.coordination_snapshot(None).unwrap();
    let user_reply = full_snap
        .messages
        .iter()
        .find(|m| m.kind == MessageKind::Result && m.text == "revived done")
        .expect("user-initiated Board result");
    assert!(
        user_reply.recipients.is_empty(),
        "user-initiated Board reply should target `you` (empty recipients), not main"
    );
    assert_eq!(
        main_reqs(),
        main_reqs_before,
        "user-revived child reply must not wake main"
    );
    assert!(
        journal(&parent).iter().any(|v| {
            v["type"] == "submission"
                && v["kind"] == "quiet"
                && v["custom"]["display"] == false
                && v["parts"][0]["text"]
                    .as_str()
                    .is_some_and(|t| t.contains("follow up") && t.contains("proc://"))
        }),
        "main should receive a hidden topic breadcrumb"
    );

    // Direct side-chat on the child stays private (not on Board) and never wakes main.
    within(child.session.prompt("side question")).await.unwrap();
    runs_ended(&child.session, 3).await;
    until(|| !child.session.is_running()).await;
    let after_side = parent.coordination_snapshot(None).unwrap();
    assert!(
        !after_side
            .messages
            .iter()
            .any(|m| m.text == "side chat done"),
        "side-chat reply must stay private and not post to Board"
    );
    assert!(
        journal(&parent).iter().any(|v| {
            v["type"] == "submission"
                && v["kind"] == "quiet"
                && v["custom"]["display"] == false
                && v["parts"][0]["text"]
                    .as_str()
                    .is_some_and(|t| t.contains("side question") && t.contains("proc://"))
        }),
        "main should receive a hidden breadcrumb for side-chat activity"
    );

    // Untargeted Board broadcast also never wakes main; it leaves a hidden passive note.
    within(parent.broadcast("board fyi", None)).await.unwrap();
    assert_eq!(main_reqs(), main_reqs_before);
    assert!(
        journal(&parent).iter().any(|v| {
            v["type"] == "submission"
                && v["kind"] == "quiet"
                && v["custom"]["display"] == false
                && v["parts"][0]["text"]
                    .as_str()
                    .is_some_and(|t| t.contains("board fyi") && t.contains("board://"))
        }),
        "main should receive a hidden note for untargeted Board broadcast"
    );

    // Unified pagination returns older messages both live and from disk (`load_coordination_history`).
    let snap = parent.coordination_snapshot(Some(2)).unwrap();
    assert_eq!(snap.messages.len(), 2);
    assert!(snap.has_more);
    let live_page = parent
        .coordination_history(Some(snap.messages[0].seq), 10)
        .unwrap();
    assert!(!live_page.messages.is_empty());
    assert!(live_page.messages.last().unwrap().seq < snap.messages[0].seq);
    let disk_page =
        load_coordination_history(parent.path(), Some(snap.messages[0].seq), 10).unwrap();
    assert_eq!(disk_page.messages, live_page.messages);
    assert_eq!(disk_page.has_more, live_page.has_more);

    parent.shutdown().await;
}

// ---------------------------------------------------------------------------
// 4. Internal Board wave cutoff + wave injection (history stays intact)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn board_wave_cutoff_and_injection() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("g0", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("wave 0 done")),
            ScriptedTurn::Reply(reply_tool_calls(&[("g1", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("wave 1 done")),
        ],
    )
    .await;
    host.api
        .lane("child", vec![ScriptedTurn::Reply(reply_text("child done"))]);

    let gate = Gated::new();
    let mut opts = options(dir.path());
    opts.host.tools.push(gate.tool());
    let parent = Arc::new(host.axo.create_session(opts).await.unwrap());

    // Start wave 0 run, post a Board broadcast during wave 0, and send a mid-turn steer.
    let run0 = tokio::spawn({
        let parent = parent.clone();
        async move { parent.prompt("wave 0").await }
    });
    within(gate.started.notified()).await;
    within(parent.broadcast("wave 0 stale", None))
        .await
        .unwrap();
    within(parent.steer("mid turn steer")).await.unwrap();

    gate.release.notify_one();
    within(run0).await.unwrap().unwrap();
    runs_ended(&parent, 1).await;

    // New top-level prompt with zero active children advances the internal wave cutoff while
    // keeping session-wide Board history visible in snapshots.
    let run1 = tokio::spawn({
        let parent = parent.clone();
        async move { parent.prompt("wave 1").await }
    });
    within(gate.started.notified()).await;

    within(parent.broadcast("wave 1 fresh", None))
        .await
        .unwrap();
    let snap = parent.coordination_snapshot(None).unwrap();
    assert!(
        snap.messages.iter().any(|m| m.text == "wave 0 stale")
            && snap.messages.iter().any(|m| m.text == "wave 1 fresh"),
        "session-wide Board history must remain intact across waves"
    );

    let _child = within(parent.spawn(request("check board"))).await.unwrap();
    until(|| host.api.requests().iter().any(|r| r.model.id == "child")).await;

    let child_req = host
        .api
        .requests()
        .into_iter()
        .find(|r| r.model.id == "child")
        .unwrap();
    let child_text = transcript_text(&child_req);
    assert!(child_text.contains("[Board]"), "{child_text}");
    assert!(child_text.contains("wave 1 fresh"), "{child_text}");
    assert!(
        !child_text.contains("wave 0 stale"),
        "child must not receive stale previous-wave Board posts: {child_text}"
    );

    gate.release.notify_one();
    within(run1).await.unwrap().unwrap();
    parent.shutdown().await;
}

// ---------------------------------------------------------------------------
// 5. Sidecar durability, transfer::pack/unpack, & fork
// ---------------------------------------------------------------------------

#[tokio::test]
async fn sidecar_durability_transfer_and_fork() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("mg", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("main done")),
            ScriptedTurn::Reply(reply_text("ack")),
            ScriptedTurn::Reply(reply_text("ack")),
        ],
    )
    .await;
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("wa", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("a finished")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("gb", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "sb",
                "send",
                json!({"to":"team","message":"done","wake":["a"]}),
            )])),
            ScriptedTurn::Reply(reply_text("b finished")),
        ],
    );

    let gate = Gated::new();
    let mut opts = team_options(dir.path());
    opts.host.tools.push(gate.tool());
    let parent = Arc::new(host.axo.create_session(opts).await.unwrap());

    // Concurrent snapshot + broadcast must not abort or pollute root journal.
    let run = tokio::spawn({
        let parent = parent.clone();
        async move { parent.prompt("run main").await }
    });
    within(gate.started.notified()).await;

    let mut snap_tasks = Vec::new();
    for _ in 0..8 {
        let p = parent.clone();
        snap_tasks.push(tokio::spawn(async move {
            p.coordination_snapshot(None).unwrap()
        }));
    }
    within(parent.broadcast("concurrent board", None))
        .await
        .unwrap();
    for task in snap_tasks {
        let _ = within(task).await.unwrap();
    }
    gate.release.notify_one();
    within(run).await.unwrap().unwrap();
    runs_ended(&parent, 1).await;

    for line in journal(&parent) {
        let ty = line["type"].as_str().unwrap_or("");
        assert!(
            !matches!(ty, "coordination" | "room" | "board" | "wave_reset"),
            "sidecar data leaked into root journal: {line}"
        );
    }

    let handle = spawn_team(
        &parent,
        &[("a", "alpha", "wait for b"), ("b", "beta", "work")],
    )
    .await;
    within(gate.started.notified()).await;
    wait_child_waiting(&parent, &handle.members[0].1.job).await;
    gate.release.notify_one();
    for job in ["agent_1", "agent_2"] {
        wait_job_end(&parent, job).await;
    }
    until(|| !parent.is_running()).await;

    let b_lines = journal(&handle.members[1].1.session);
    let sb = tool_result(&b_lines, "sb");
    assert_eq!(
        sb["message"]["isError"], false,
        "team wake must succeed: {sb}"
    );

    let old_root_id = parent.id().to_owned();
    let old_a_id = handle.members[0].1.session.id().to_owned();
    let old_b_id = handle.members[1].1.session.id().to_owned();
    let parent_path = parent.path().to_path_buf();

    let (header, entries) = host.axo.open_session_read(&parent_path).await.unwrap();
    let jobs = jobs_from_entries(&header, &entries);
    assert!(jobs.iter().any(|j| j.id == "agent_1"));
    assert!(jobs.iter().any(|j| j.id == "agent_2"));

    // Fork copies pre-fork coordination history and advances its internal cutoff so newly spawned
    // children on the fork do not auto-inject pre-fork Board broadcasts.
    let leaf = EntryId(
        entries
            .iter()
            .rev()
            .find_map(|s| match &*s.entry {
                Entry::Message { base, .. } => Some(base.id.0.clone()),
                _ => None,
            })
            .expect("message entry to fork from"),
    );
    let forked = within(parent.fork(&leaf)).await.unwrap().session;
    let fork_snap = load_coordination(forked.path(), None).unwrap();
    assert!(
        fork_snap
            .messages
            .iter()
            .any(|m| m.text == "concurrent board"),
        "fork must copy pre-fork coordination history"
    );
    forked.shutdown().await;

    // pack + unpack remaps session IDs inside coordination.jsonl.
    let archive = dir.path().join("rooms.tar.gz");
    within(host.axo.pack_session(&parent_path, &archive))
        .await
        .unwrap();
    parent.shutdown().await;
    drop(parent);

    let target = tempfile::tempdir().unwrap();
    let target_host = common::host(target.path(), vec![]).await;
    let unpacked = within(
        target_host
            .axo
            .unpack_session(&archive, &options(target.path()).cwd),
    )
    .await
    .unwrap();
    let loaded = load_coordination(&unpacked.path, None).unwrap();
    assert_eq!(loaded.root_session_id, unpacked.id);
    assert_ne!(loaded.root_session_id, old_root_id);
    for old_id in [&old_root_id, &old_a_id, &old_b_id] {
        assert!(
            !loaded.participants.iter().any(|p| p.session_id == *old_id),
            "stale session id {old_id} remained in participants: {:?}",
            loaded.participants
        );
    }
    assert!(
        loaded.messages.iter().any(|m| m.text == "concurrent board"),
        "messages lost during transfer"
    );
    assert!(
        loaded
            .participants
            .iter()
            .any(|p: &ParticipantRecord| p.session_id == unpacked.id)
    );
}

// ---------------------------------------------------------------------------
// 6. Queued team wakes deduplicate catch-up and reject peer DMs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn queued_team_wakes_deduplicate_catchup_and_reject_peer_dm() {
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
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("dm", "send", json!({"to":"b","message":"direct dm"})),
                (
                    "t1",
                    "send",
                    json!({"to":"team","message":"first update","wake":["b"]}),
                ),
                (
                    "t2",
                    "send",
                    json!({"to":"team","message":"second update","wake":["b"]}),
                ),
            ])),
            ScriptedTurn::Reply(reply_text("a done")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("gb", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("b handled both")),
        ],
    );

    let mut opts = team_options(dir.path());
    opts.host.tools.push(gate.tool());
    let parent = host.axo.create_session(opts).await.unwrap();
    let team = spawn_team(&parent, &[("a", "alpha", "work"), ("b", "beta", "work")]).await;
    let (a, b) = (&team.members[0].1, &team.members[1].1);

    within(gate.started.notified()).await;
    wait_job_end(&parent, &a.job).await;
    gate.release.notify_one();
    wait_job_end(&parent, &b.job).await;

    let a_lines = journal(&a.session);
    let dm = tool_result(&a_lines, "dm");
    assert_eq!(dm["message"]["isError"], true);
    assert!(
        message_text(dm).contains("send(to: \"team\""),
        "{}",
        message_text(dm)
    );

    let b_requests: Vec<_> = host
        .api
        .requests()
        .into_iter()
        .filter(|r| r.model.id == "b")
        .collect();
    let final_transcript = transcript_text(b_requests.last().expect("b request"));
    assert_eq!(
        final_transcript.matches("first update").count(),
        1,
        "first update must appear exactly once, not duplicated in catch-up:\n{final_transcript}"
    );
    assert_eq!(
        final_transcript.matches("second update").count(),
        1,
        "second update must appear exactly once:\n{final_transcript}"
    );

    parent.shutdown().await;
}

// ---------------------------------------------------------------------------
// 7. Stale team send holdback when mail is queued
// ---------------------------------------------------------------------------

#[tokio::test]
async fn stale_team_send_holds_back_when_mail_is_queued_and_succeeds_after_reading() {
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
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("g1", "seq_gate", json!({})),
                (
                    "s1",
                    "send",
                    json!({"to": "team", "message": "stale draft", "wake": ["b"]}),
                ),
            ])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "s2",
                "send",
                json!({"to": "team", "message": "updated after reading b", "wake": ["b"]}),
            )])),
            ScriptedTurn::Reply(reply_text("a done")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "b1",
                "send",
                json!({"to": "team", "message": "newer proposal from b", "wake": ["a"]}),
            )])),
            ScriptedTurn::Reply(reply_text("b posted")),
            ScriptedTurn::Reply(reply_text("b received updated")),
        ],
    );

    let mut opts = team_options(dir.path());
    opts.host.tools.push(gate.sequential("seq_gate"));
    let parent = host.axo.create_session(opts).await.unwrap();
    let team = spawn_team(
        &parent,
        &[("a", "alpha", "draft"), ("b", "beta", "propose")],
    )
    .await;
    let (_, a) = &team.members[0];
    let (_, b) = &team.members[1];

    within(gate.started.notified()).await;
    runs_ended(&b.session, 1).await;
    until(|| {
        parent
            .jobs()
            .into_iter()
            .find(|j| j.id == a.job)
            .is_some_and(|j| {
                matches!(
                    j.kind,
                    JobKind::Child {
                        unread_mail: 1..,
                        ..
                    }
                )
            })
    })
    .await;

    gate.release.notify_one();
    runs_ended(&a.session, 1).await;
    runs_ended(&b.session, 2).await;

    let a_lines = journal(&a.session);
    let s1 = tool_result(&a_lines, "s1");
    assert_eq!(s1["message"]["isError"], false);
    assert!(
        message_text(s1).contains("are delivered immediately below (no need to read board://team)"),
        "{}",
        message_text(s1)
    );
    let s1_receipt: SendReceipt = serde_json::from_value(s1["message"]["details"].clone()).unwrap();
    assert!(s1_receipt.held);
    assert!(s1_receipt.seq.is_none());
    assert!(s1_receipt.deliveries.is_empty());

    let s2 = tool_result(&a_lines, "s2");
    assert!(
        message_text(s2).starts_with("Posted #"),
        "{}",
        message_text(s2)
    );
    let s2_receipt: SendReceipt = serde_json::from_value(s2["message"]["details"].clone()).unwrap();
    assert!(!s2_receipt.held);
    assert!(s2_receipt.seq.is_some());

    let snap = parent.coordination_snapshot(None).unwrap();
    assert!(
        !snap.messages.iter().any(|m| m.text == "stale draft"),
        "held-back message must not be posted to coordination log"
    );
    assert!(
        snap.messages
            .iter()
            .any(|m| m.text == "updated after reading b"),
        "resent message must be posted"
    );

    parent.shutdown().await;
}

// ---------------------------------------------------------------------------
// 8. Owner send to team delivers mail with sender name and breaks wait
// ---------------------------------------------------------------------------

#[tokio::test]
async fn owner_send_to_team_delivers_mail_with_sender_name_and_breaks_wait() {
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
            ScriptedTurn::Reply(reply_text("a woke from owner mail")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("gb", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("b done")),
        ],
    );

    let mut opts = team_options(dir.path());
    opts.host.tools.push(gate.tool());
    let parent = host.axo.create_session(opts).await.unwrap();
    let team = spawn_team(&parent, &[("a", "alpha", "wait"), ("b", "beta", "hold")]).await;
    let (_, a) = &team.members[0];
    let (_, b) = &team.members[1];

    within(gate.started.notified()).await;
    wait_child_waiting(&parent, &a.job).await;

    let receipt = within(parent.send(
        "team_1",
        "Playtester finished; wrap up.",
        false,
        Some(vec!["a".into()]),
    ))
    .await
    .unwrap();
    let sub_id = receipt.deliveries[0]
        .submission_id
        .clone()
        .expect("team mail submission id");

    runs_ended(&a.session, 1).await;
    gate.release.notify_one();
    runs_ended(&b.session, 1).await;

    let a_lines = journal(&a.session);
    let submitted = common::only(&a_lines, "owner team mail submission", |v| {
        v["type"] == "submission" && v["submissionId"] == sub_id
    });
    assert_eq!(a_lines[submitted]["kind"], "mail");
    assert_eq!(a_lines[submitted]["provenance"]["route"], "mail");
    assert_eq!(a_lines[submitted]["provenance"]["name"], "main");

    let waited = tool_result(&a_lines, "wa");
    assert_eq!(waited["message"]["isError"], false);
    assert_eq!(waited["message"]["details"]["reason"], "mail");

    parent.shutdown().await;
}

// ---------------------------------------------------------------------------
// 9. proc:// and board://team_1 surface live tools and bg jobs
// ---------------------------------------------------------------------------

#[tokio::test]
async fn proc_and_board_surface_live_tools_and_bg_jobs() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("r_list", "read", json!({"path": "proc://"})),
                ("r_child", "read", json!({"path": "proc://agent_1"})),
                ("r_board", "read", json!({"path": "board://team_1"})),
            ])),
            ScriptedTurn::Reply(reply_text("parent inspected")),
        ],
    )
    .await;
    let gate = Gated::new();
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "bg",
                "bash",
                json!({"command": "sleep 30", "async": true}),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("wa", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_tool_calls(&[("ka", "kill", json!({"id": "bg_1"}))])),
            ScriptedTurn::Reply(reply_text("a done")),
        ],
    );
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[("gb", "gate", json!({}))])),
            ScriptedTurn::Reply(reply_text("b done")),
        ],
    );

    let mut opts = team_options(dir.path());
    opts.exec_env = common::bash_options(dir.path()).exec_env;
    opts.host.tools.push(gate.tool());
    let parent = host.axo.create_session(opts).await.unwrap();
    let team = spawn_team(
        &parent,
        &[("a", "alpha", "serve and wait"), ("b", "beta", "hold")],
    )
    .await;
    let (_, a) = &team.members[0];
    let (_, b) = &team.members[1];

    within(gate.started.notified()).await;
    wait_child_waiting(&parent, &a.job).await;
    until(|| !a.session.jobs().is_empty()).await;

    within(parent.prompt("inspect team")).await.unwrap();
    runs_ended(&parent, 1).await;

    let p_lines = journal(&parent);
    let list_text = message_text(tool_result(&p_lines, "r_list"));
    assert!(
        list_text.contains("agent_1") && list_text.contains("wait") && list_text.contains("1 bg"),
        "proc:// list must show live tool and bg count: {list_text}"
    );

    let child_text = message_text(tool_result(&p_lines, "r_child"));
    assert!(
        child_text.contains("Active: wait")
            && child_text.contains("Turns:")
            && child_text.contains("Background jobs: bg_1"),
        "proc://agent_1 must show active tools, turns, and child bg jobs: {child_text}"
    );

    let board_text = message_text(tool_result(&p_lines, "r_board"));
    assert!(
        board_text.contains("Members:")
            && board_text.contains("a: running (wait")
            && board_text.contains("1 bg"),
        "board://team_1 must include live Members header: {board_text}"
    );

    gate.release.notify_one();
    let _ = parent
        .send("team_1", "done", false, Some(vec!["a".into()]))
        .await;
    runs_ended(&b.session, 1).await;
    runs_ended(&a.session, 1).await;
    parent.shutdown().await;
}

// ---------------------------------------------------------------------------
// 10. Single owned team shorthand ("team" / board://team) & multi-team ambiguity
// ---------------------------------------------------------------------------

#[tokio::test]
async fn owner_send_and_board_team_resolve_single_owned_team_and_error_on_multiple() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("parent ok")); 4],
    )
    .await;
    host.api
        .lane("a", vec![ScriptedTurn::Reply(reply_text("a done")); 4]);
    host.api
        .lane("b", vec![ScriptedTurn::Reply(reply_text("b done")); 4]);

    let parent = host
        .axo
        .create_session(team_options(dir.path()))
        .await
        .unwrap();

    // With 0 owned teams, send("team") and board://team fail.
    assert!(parent.send("team", "nobody", false, None).await.is_err());
    assert!(read_scheme(parent.schemes(), "board://team").await.is_err());

    // Spawn 1 team: send("team") and board://team resolve to team_1.
    let t1 = parent
        .spawn_team(TeamRequest {
            members: vec![TeamMemberRequest {
                name: "a".into(),
                agent: Some("alpha".into()),
                ..Default::default()
            }],
            task: Some("work 1".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(t1.team, "team_1");
    runs_ended(&t1.members[0].1.session, 1).await;

    let sent = within(parent.send("team", "hello single team", false, None))
        .await
        .unwrap();
    assert!(matches!(
        sent.scope,
        RoomScope::Team { ref team_id, .. } if team_id == "team_1"
    ));
    let room_text = read_scheme(parent.schemes(), "board://team").await.unwrap();
    assert!(
        room_text.contains("# team_1") && room_text.contains("hello single team"),
        "board://team must resolve single owned team: {room_text}"
    );

    // Spawn a second team: "team" becomes ambiguous and errors listing both team IDs.
    let t2 = parent
        .spawn_team(TeamRequest {
            members: vec![TeamMemberRequest {
                name: "b".into(),
                agent: Some("beta".into()),
                ..Default::default()
            }],
            task: Some("work 2".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(t2.team, "team_2");
    runs_ended(&t2.members[0].1.session, 1).await;

    let send_err = parent
        .send("team", "ambiguous", false, None)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        send_err.contains("team_1") && send_err.contains("team_2"),
        "ambiguous send(\"team\") must list team IDs: {send_err}"
    );
    let room_err = read_scheme(parent.schemes(), "board://team")
        .await
        .unwrap_err();
    assert!(
        room_err.contains("team_1") && room_err.contains("team_2"),
        "ambiguous board://team must list team IDs: {room_err}"
    );

    parent.shutdown().await;
}
