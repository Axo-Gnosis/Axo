use crate::common;

use std::process::Command;

use axo::tools::FileLedger;
use axo::{
    ChangeAnchor, ChangeOutcome, ChangeScope, ChangeSource, CommandExit, Entry, EntryId, Error,
    ExpectedDisk, NavigateOptions, RestoreFile, RestoreRequest, RestoreResult, RestoreTarget,
    SessionEvent,
};
use axo_agent::AgentMessage;
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{Message, ScriptedTurn};
use common::{bash_options, entry, options, request, within};
use serde_json::json;

fn applied(result: RestoreResult) -> Vec<axo::FileChange> {
    match result {
        RestoreResult::Applied { changes } => changes,
        other => panic!("expected applied: {other:?}"),
    }
}

fn names(collected: &axo::CollectedChanges) -> Vec<&str> {
    let mut names: Vec<&str> = collected
        .squashed
        .iter()
        .map(|file| {
            std::path::Path::new(&file.path)
                .file_name()
                .and_then(|name| name.to_str())
                .unwrap()
        })
        .collect();
    names.sort_unstable();
    names
}

/// The run ids of `session`'s journal, in start order.
fn run_ids(session: &axo::Session) -> Vec<String> {
    common::journal(session)
        .into_iter()
        .filter_map(|line| {
            (line["type"] == "run_start")
                .then(|| line["runId"].as_str().map(str::to_owned))
                .flatten()
        })
        .collect()
}

/// The id of the assistant message in `session` that made tool call `call_id`.
async fn call_entry(session: &axo::Session, call_id: &str) -> EntryId {
    session
        .attach(None)
        .await
        .missed
        .iter()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::Assistant(reply)),
                ..
            } if reply.tool_calls().any(|call| call.id == call_id) => {
                seq.entry.id().map(|id| EntryId(id.to_owned()))
            }
            _ => None,
        })
        .unwrap()
}

/// The anchor of a change caused by root call `call_id` of `session`.
async fn call_anchor(session: &axo::Session, call_id: &str) -> Option<ChangeAnchor> {
    Some(ChangeAnchor {
        entry_id: call_entry(session, call_id).await,
        call_id: Some(call_id.into()),
    })
}

/// The single change of `collected` to a file named `file`.
fn change<'a>(collected: &'a axo::CollectedChanges, file: &str) -> &'a axo::AttributedChange {
    let [found] = collected
        .changes
        .iter()
        .filter(|item| {
            std::path::Path::new(&item.change.path).file_name() == Some(std::ffi::OsStr::new(file))
        })
        .collect::<Vec<_>>()
        .try_into()
        .unwrap();
    found
}

/// The id of the last `run_end` in `session`'s journal.
fn last_run_end(session: &axo::Session) -> EntryId {
    common::journal(session)
        .iter()
        .rev()
        .find_map(|line| {
            (line["type"] == "run_end").then(|| EntryId(line["id"].as_str().unwrap().into()))
        })
        .unwrap()
}

#[tokio::test]
async fn edit_chain_is_continuous_live_and_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let opts = bash_options(dir.path());
    let file = opts.cwd.join("main.txt");

    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "write",
                json!({ "path": "main.txt", "content": "line1\nline2\n" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c2",
                "bash",
                json!({ "command": "printf 'line1\\nline2_fmt\\n' > main.txt; echo noop" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c3",
                "edit",
                json!({ "path": "main.txt", "edits": [{ "oldText": "line2_fmt", "newText": "line2_final" }] }),
            )])),
            ScriptedTurn::Reply(reply_text("edited")),
            // After reopen: a touch reports nothing, and a bash edit recovers its before bytes
            // through the backfilled ledger stat.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "b_touch",
                "bash",
                json!({ "command": "touch -d '+2 seconds' main.txt" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "b_edit",
                "bash",
                json!({ "command": "printf 'line1\\nline2_reopened\\n' > main.txt" }),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;

    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("write, format, edit")).await.unwrap();

    let collected = session.collect_changes(ChangeScope::Session).await.unwrap();
    let sources: Vec<_> = collected.changes.iter().map(|c| c.change.source).collect();
    assert_eq!(
        sources,
        [
            ChangeSource::Tool,
            ChangeSource::Observed,
            ChangeSource::Tool
        ]
    );
    // Each step diffs against the one before: the bash step's before bytes came from the
    // write's snapshot.
    for change in &collected.changes[1..] {
        let diff = change.change.diff.as_ref().unwrap();
        assert_eq!((diff.additions, diff.deletions), (1, 1));
    }
    let [net] = collected.squashed.try_into().unwrap();
    assert!(net.created && !net.discontinuous);
    assert_eq!(net.mutations, 3);

    let reopened = common::reopen(&host.axo, session, || bash_options(dir.path())).await;
    within(reopened.prompt("touch, then edit")).await.unwrap();
    let collected = reopened
        .collect_changes(ChangeScope::Session)
        .await
        .unwrap();
    assert_eq!(collected.changes.len(), 4, "the touch must report nothing");
    let last = &collected.changes[3].change;
    assert_eq!(last.source, ChangeSource::Observed);
    let patch = last.diff.as_ref().unwrap().patch.as_ref().unwrap();
    assert!(patch.contains("-line2_final\n") && patch.contains("+line2_reopened\n"));
    let [net] = collected.squashed.try_into().unwrap();
    assert!(net.created && !net.discontinuous);
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "line1\nline2_reopened\n"
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn bash_tracks_create_modify_delete_and_git_head_before_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let opts = bash_options(dir.path());
    let cwd = opts.cwd.clone();

    // Initialize a clean git repository with one tracked file never read by the agent.
    let run_git = |args: &[&str]| {
        let status = Command::new("git")
            .args(args)
            .current_dir(&cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .status()
            .expect("git must be available in test shell");
        assert!(status.success(), "git {args:?} failed");
    };
    run_git(&["init", "-q"]);
    std::fs::write(cwd.join("tracked.txt"), "alpha\nbeta\n").unwrap();
    std::fs::write(cwd.join("to_delete.txt"), "bye\n").unwrap();
    run_git(&["add", "."]);
    run_git(&["commit", "-q", "-m", "init"]);

    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({
                    "command": "printf 'alpha\\ngamma\\n' > tracked.txt && printf 'new\\n' > created.txt && rm to_delete.txt && git add tracked.txt && git commit -q -m 'moved head'"
                }),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;

    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("mutate via bash")).await.unwrap();

    let collected = session.collect_changes(ChangeScope::Session).await.unwrap();
    assert_eq!(collected.squashed.len(), 3);

    let find = |name: &str| {
        collected
            .squashed
            .iter()
            .find(|c| c.path.ends_with(name))
            .unwrap_or_else(|| panic!("missing {name}: {:#?}", collected.squashed))
    };

    // Untouched clean git-tracked file recovered exact pre-command HEAD bytes even though bash committed.
    let tracked = find("tracked.txt");
    assert!(!tracked.created && !tracked.deleted);
    assert!(tracked.before.is_some());
    let tracked_diff = tracked.diff.as_ref().unwrap();
    assert_eq!((tracked_diff.additions, tracked_diff.deletions), (1, 1));
    assert!(tracked_diff.patch.as_ref().unwrap().contains("-beta\n"));

    let created = find("created.txt");
    assert!(created.created && !created.deleted);
    assert!(created.before.is_none());
    assert!(created.after.is_some());
    assert_eq!(created.diff.as_ref().unwrap().additions, 1);

    let deleted = find("to_delete.txt");
    assert!(!deleted.created && deleted.deleted);
    assert!(deleted.before.is_some());
    assert!(deleted.after.is_none());
    assert_eq!(deleted.diff.as_ref().unwrap().deletions, 1);
}

#[tokio::test]
async fn bash_output_grants_no_overwrite_permission() {
    let dir = tempfile::tempdir().unwrap();
    let opts = bash_options(dir.path());
    let cwd = opts.cwd.clone();
    std::fs::write(cwd.join("viewed.txt"), "viewed\n").unwrap();
    std::fs::write(cwd.join("reformatted.txt"), "before\n").unwrap();

    let host = common::host(
        dir.path(),
        vec![
            // `cat` shows the bytes but does not unlock `write`.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1",
                "bash",
                json!({ "command": "cat viewed.txt" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c2",
                "write",
                json!({ "path": "viewed.txt", "content": "blind overwrite\n" }),
            )])),
            // `read` gives a later bash edit its before bytes, yet the observed edit does not
            // advance `FileLedger`, so `write` stays blocked.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c3",
                "read",
                json!({ "path": "reformatted.txt" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c4",
                "bash",
                json!({ "command": "printf 'after\\n' > reformatted.txt" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c5",
                "write",
                json!({ "path": "reformatted.txt", "content": "clobber\n" }),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;

    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("check bash guards")).await.unwrap();

    assert_eq!(
        std::fs::read_to_string(cwd.join("viewed.txt")).unwrap(),
        "viewed\n"
    );
    assert_eq!(
        std::fs::read_to_string(cwd.join("reformatted.txt")).unwrap(),
        "after\n"
    );
    let lines = common::journal(&session);
    let c1 = common::only(&lines, "c1", |line| line["message"]["toolCallId"] == "c1");
    assert!(axo::file_records_in(lines[c1]["message"].get("details")).is_empty());

    let collected = session.collect_changes(ChangeScope::Session).await.unwrap();
    let fmt = collected
        .squashed
        .iter()
        .find(|c| c.path.ends_with("reformatted.txt"))
        .unwrap();
    let patch = fmt.diff.as_ref().unwrap().patch.as_ref().unwrap();
    assert!(patch.contains("-before\n") && patch.contains("+after\n"));

    // After reopen the ledger still holds only the `read` hash, never the observed bytes.
    let reopened = common::reopen(&host.axo, session, || bash_options(dir.path())).await;
    let ledger = reopened.file_ledger();
    assert!(!ledger.contains_key(&cwd.join("viewed.txt").canonicalize().unwrap()));
    assert_eq!(
        ledger.get(&cwd.join("reformatted.txt").canonicalize().unwrap()),
        Some(&FileLedger::hash(b"before\n"))
    );
}

/// A parent and its child `agent_1` over two runs. Run 1: the parent edits `shared.txt`
/// v0 -> v1, spawns the child, which edits it v1 -> v2. Run 2: the parent edits `b.txt` and
/// sends the child a message, which makes it create `extra.txt`. Each test drives the runs.
async fn two_run_tree(dir: &std::path::Path) -> common::Host {
    let cwd = options(dir).cwd;
    std::fs::write(cwd.join("shared.txt"), "v0\n").unwrap();
    std::fs::write(cwd.join("b.txt"), "b0\n").unwrap();
    let host = common::host_with(
        dir,
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "p1_edit",
                "edit",
                json!({ "path": "shared.txt", "edits": [{ "oldText": "v0", "newText": "v1" }] }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "p1_spawn",
                "spawn",
                json!({ "task": "edit shared to v2", "model": "test/child" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("p1_wait", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("run 1 done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "p2_edit",
                "edit",
                json!({ "path": "b.txt", "edits": [{ "oldText": "b0", "newText": "b1" }] }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "p2_send",
                "send",
                json!({ "to": "agent_1", "message": "create extra.txt" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("p2_wait", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("run 2 done")),
        ],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1_edit",
                "edit",
                json!({ "path": "shared.txt", "edits": [{ "oldText": "v1", "newText": "v2" }] }),
            )])),
            ScriptedTurn::Reply(reply_text("child run 1 done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c2_write",
                "write",
                json!({ "path": "extra.txt", "content": "from run 2\n" }),
            )])),
            ScriptedTurn::Reply(reply_text("child run 2 done")),
        ],
    );
    host
}

/// The session ids of `collected`'s changes, deduplicated in order.
fn contributors(collected: &axo::CollectedChanges) -> Vec<&str> {
    let mut ids: Vec<&str> = collected
        .changes
        .iter()
        .map(|item| item.session_id.as_str())
        .collect();
    ids.dedup();
    ids
}

#[tokio::test]
async fn tree_collect_squashes_across_parent_child_run_segments_and_emits_tick() {
    let dir = tempfile::tempdir().unwrap();
    let host = two_run_tree(dir.path()).await;
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    let mut events = parent.attach(None).await.events;

    within(parent.prompt("first run")).await.unwrap();
    within(parent.prompt("second run")).await.unwrap();
    // Host-initiated spawn (no tool call_id) creates host_only.txt; must appear in Session
    // scope and not in Run 1 or Run 2.
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "h_write",
                "write",
                json!({ "path": "host_only.txt", "content": "manual\n" }),
            )])),
            ScriptedTurn::Reply(reply_text("host child done")),
        ],
    );
    let host_child = parent.spawn(request("create host_only")).await.unwrap();
    entry(
        &parent,
        |e| matches!(e, Entry::JobEnd { job_id, .. } if job_id == &host_child.job),
    )
    .await;

    // Verify TreeFilesChanged bubbled up from child sessions as well as parent.
    let mut saw_parent_tick = false;
    let mut saw_child_tick = false;
    while let Ok(ev) = events.try_recv() {
        if let SessionEvent::TreeFilesChanged { session_id } = ev.as_ref() {
            if session_id == parent.id() {
                saw_parent_tick = true;
            } else {
                saw_child_tick = true;
            }
        }
    }
    assert!(saw_parent_tick, "expected TreeFilesChanged for parent");
    assert!(
        saw_child_tick,
        "expected TreeFilesChanged bubbled from child"
    );

    let runs = run_ids(&parent);
    assert!(runs.len() >= 2);
    let (run1, run2) = (&runs[0], &runs[1]);

    // Run 1: shared.txt squashed across parent (v0 -> v1) and agent_1 (v1 -> v2).
    let r1 = parent
        .collect_changes(ChangeScope::Run {
            run_id: run1.clone(),
        })
        .await
        .unwrap();
    let sessions: Vec<(&str, &[String])> = r1
        .changes
        .iter()
        .map(|item| (item.session_id.as_str(), item.job_path.as_slice()))
        .collect();
    assert_eq!(sessions.len(), 2);
    assert_eq!(sessions[0], (parent.id(), &[][..]));
    assert_eq!(sessions[1].1, ["agent_1".to_owned()]);
    let [shared] = r1.squashed.try_into().unwrap();
    assert!(shared.path.ends_with("shared.txt"));
    assert!(!shared.discontinuous);
    assert_eq!(shared.mutations, 2);
    // Before lives in parent's store, after lives in child's store; both readable via Axo.
    let before = shared.before.as_ref().unwrap();
    let after = shared.after.as_ref().unwrap();
    assert_eq!(before.session_path, parent.path());
    assert_ne!(after.session_path, parent.path());
    assert_eq!(
        host.axo
            .read_snapshot(&before.session_path, &before.blob.sha256)
            .await
            .unwrap(),
        b"v0\n"
    );
    assert_eq!(
        host.axo
            .read_snapshot(&after.session_path, &after.blob.sha256)
            .await
            .unwrap(),
        b"v2\n"
    );
    let patch = shared.diff.as_ref().unwrap().patch.as_ref().unwrap();
    assert!(patch.contains("-v0\n") && patch.contains("+v2\n"));

    // Run 2: b.txt and extra.txt (caused by p2_send -> agent_1 segment 2).
    let r2 = parent
        .collect_changes(ChangeScope::Run {
            run_id: run2.clone(),
        })
        .await
        .unwrap();
    assert_eq!(names(&r2), ["b.txt", "extra.txt"]);
    let extra = r2
        .changes
        .iter()
        .find(|item| item.change.path.ends_with("extra.txt"))
        .unwrap();
    assert_eq!(extra.job_path, ["agent_1"]);
    assert!(extra.run_id.is_some());

    // Anchors trace each change to the root call its cause chain started from; a later
    // `send` re-anchors the same child's later work, and host-driven work has none.
    let all = parent.collect_changes(ChangeScope::Session).await.unwrap();
    let shared: Vec<_> = all
        .changes
        .iter()
        .filter(|item| item.change.path.ends_with("shared.txt"))
        .map(|item| item.anchor.clone())
        .collect();
    assert_eq!(
        shared,
        [
            call_anchor(&parent, "p1_edit").await,
            call_anchor(&parent, "p1_spawn").await
        ]
    );
    assert_eq!(
        change(&all, "b.txt").anchor,
        call_anchor(&parent, "p2_edit").await
    );
    assert_eq!(
        change(&all, "extra.txt").anchor,
        call_anchor(&parent, "p2_send").await
    );
    assert_eq!(change(&all, "host_only.txt").anchor, None);
    assert!(all.changes.iter().all(|item| item.outcome
        == Some(ChangeOutcome {
            is_error: false,
            exit: None
        })));
    // Grouping one Session result by anchor and squashing each group equals the Run scopes.
    for (prefix, run) in [("p1_", run1), ("p2_", run2)] {
        let group: Vec<_> = all
            .changes
            .iter()
            .filter(|item| {
                item.anchor
                    .as_ref()
                    .and_then(|anchor| anchor.call_id.as_deref())
                    .is_some_and(|call| call.starts_with(prefix))
            })
            .cloned()
            .collect();
        let scoped = parent
            .collect_changes(ChangeScope::Run {
                run_id: run.clone(),
            })
            .await
            .unwrap();
        assert_eq!(host.axo.squash_tree_changes(&group).await, scoped.squashed);
    }

    // Whole session: shared.txt, b.txt, extra.txt, and host_only.txt, and works on closed Axo too.
    let path = parent.path().to_path_buf();
    parent.shutdown().await;
    drop(parent);
    let closed = host
        .axo
        .collect_changes(&path, ChangeScope::Session)
        .await
        .unwrap();
    assert_eq!(
        names(&closed),
        ["b.txt", "extra.txt", "host_only.txt", "shared.txt"]
    );
}

#[tokio::test]
async fn grandchild_of_excluded_child_segment_stays_out_of_run() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"},{"id":"grand"}]),
        json!({"subagents": {"maxDepth": 2}}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "p1_spawn",
                "spawn",
                json!({ "task": "write c1", "model": "test/child" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("p1_wait", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("run 1 done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "p2_send",
                "send",
                json!({ "to": "agent_1", "message": "spawn a grandchild" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("p2_wait", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("run 2 done")),
        ],
    )
    .await;
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c1_w",
                "write",
                json!({ "path": "c1.txt", "content": "one\n" }),
            )])),
            ScriptedTurn::Reply(reply_text("child segment 1 done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c2_spawn",
                "spawn",
                json!({ "task": "write g", "model": "test/grand" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("c2_wait", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("child segment 2 done")),
        ],
    );
    host.api.lane(
        "grand",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "g_w",
                "write",
                json!({ "path": "g.txt", "content": "grand\n" }),
            )])),
            ScriptedTurn::Reply(reply_text("grandchild done")),
        ],
    );

    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    within(parent.prompt("run 1")).await.unwrap();
    within(parent.prompt("run 2")).await.unwrap();
    let runs = run_ids(&parent);

    let run = |run_id: &String| {
        parent.collect_changes(ChangeScope::Run {
            run_id: run_id.clone(),
        })
    };
    assert_eq!(names(&run(&runs[0]).await.unwrap()), ["c1.txt"]);
    let r2 = run(&runs[1]).await.unwrap();
    assert_eq!(names(&r2), ["g.txt"]);
    assert_eq!(r2.changes[0].job_path, ["agent_1", "agent_1"]);
    let all = parent.collect_changes(ChangeScope::Session).await.unwrap();
    assert_eq!(names(&all), ["c1.txt", "g.txt"]);
    assert_eq!(
        change(&all, "c1.txt").anchor,
        call_anchor(&parent, "p1_spawn").await
    );
    assert_eq!(
        change(&all, "g.txt").anchor,
        call_anchor(&parent, "p2_send").await
    );
    parent.shutdown().await;
}

#[tokio::test]
async fn codemode_nested_spawns_and_send_follow_their_runs() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "cm1",
                "codemode",
                json!({
                    // Wait for both children, so neither result wakes the parent after run 1.
                    "code": "await tools.spawn({ task: 'write', model: 'test/child' }); await tools.spawn({ task: 'write', model: 'test/child' }); while ((await tools.wait({})).running?.length) {} return 'ok';"
                }),
            )])),
            ScriptedTurn::Reply(reply_text("run 1 done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "cm2",
                "codemode",
                json!({
                    "code": "await tools.send({ to: 'agent_1', message: 'write c' }); await tools.wait({}); return 'ok';"
                }),
            )])),
            ScriptedTurn::Reply(reply_text("run 2 done")),
        ],
    )
    .await;
    // Both children share the lane, so which child writes which file is not fixed.
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "w_a",
                "write",
                json!({ "path": "a.txt", "content": "a\n" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "w_b",
                "write",
                json!({ "path": "b.txt", "content": "b\n" }),
            )])),
            ScriptedTurn::Reply(reply_text("child done")),
            ScriptedTurn::Reply(reply_text("child done")),
        ],
    );

    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    within(parent.prompt("run 1")).await.unwrap();
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "w_c",
                "write",
                json!({ "path": "c.txt", "content": "c\n" }),
            )])),
            ScriptedTurn::Reply(reply_text("child done")),
        ],
    );
    within(parent.prompt("run 2")).await.unwrap();
    let runs = run_ids(&parent);

    let run = |run_id: &String| {
        parent.collect_changes(ChangeScope::Run {
            run_id: run_id.clone(),
        })
    };
    assert_eq!(names(&run(&runs[0]).await.unwrap()), ["a.txt", "b.txt"]);
    assert_eq!(names(&run(&runs[1]).await.unwrap()), ["c.txt"]);
    // Nested spawns and sends anchor to the top-level script call, never its nested ids.
    let all = parent.collect_changes(ChangeScope::Session).await.unwrap();
    let cm1 = call_anchor(&parent, "cm1").await;
    assert_eq!(change(&all, "a.txt").anchor, cm1);
    assert_eq!(change(&all, "b.txt").anchor, cm1);
    assert_eq!(
        change(&all, "c.txt").anchor,
        call_anchor(&parent, "cm2").await
    );
    parent.shutdown().await;
}

#[tokio::test]
async fn restore_files_reverts_detects_conflicts_preserves_guard_and_blocks_while_busy() {
    let dir = tempfile::tempdir().unwrap();
    let opts = options(dir.path());
    let cwd = opts.cwd.clone();
    std::fs::write(cwd.join("keep.txt"), "orig\n").unwrap();

    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    "w1",
                    "edit",
                    json!({ "path": "keep.txt", "edits": [{ "oldText": "orig", "newText": "edited" }] }),
                ),
                (
                    "w2",
                    "write",
                    json!({ "path": "fresh.txt", "content": "brand new\n" }),
                ),
            ])),
            ScriptedTurn::Reply(reply_text("done")),
            // Turn 2: blind `write` after revert must fail freshness guard.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "w3",
                "write",
                json!({ "path": "keep.txt", "content": "clobber\n" }),
            )])),
            ScriptedTurn::Reply(reply_text("tried")),
            // Turn 3: hanging turn to verify Error::Busy while running.
            ScriptedTurn::HangUntilCancel,
        ],
    )
    .await;

    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("make edits")).await.unwrap();

    let run1 = run_ids(&session)[0].clone();
    let r1 = session
        .collect_changes(ChangeScope::Run { run_id: run1 })
        .await
        .unwrap();
    assert_eq!(r1.squashed.len(), 2);

    // Manually drift keep.txt on disk; restore without force must report conflict and touch nothing.
    std::fs::write(cwd.join("keep.txt"), "user edit\n").unwrap();
    let revert_files: Vec<RestoreFile> = r1
        .squashed
        .iter()
        .map(|s| RestoreFile::revert(s).unwrap())
        .collect();
    let blocked = session
        .restore_files(RestoreRequest {
            files: revert_files.clone(),
            force: false,
        })
        .await
        .unwrap();
    let RestoreResult::Conflicts { conflicts } = blocked else {
        panic!("expected conflicts: {blocked:?}")
    };
    assert_eq!(conflicts.len(), 1);
    assert!(conflicts[0].path.ends_with("keep.txt"));
    assert_eq!(
        conflicts[0].actual_sha256,
        Some(FileLedger::hash(b"user edit\n"))
    );
    // All-or-nothing: fresh.txt was not deleted either.
    assert!(cwd.join("fresh.txt").exists());

    // Restore expected disk state and revert cleanly without force.
    std::fs::write(cwd.join("keep.txt"), "edited\n").unwrap();
    let reverted = session
        .restore_files(RestoreRequest {
            files: revert_files,
            force: false,
        })
        .await
        .unwrap();
    let reverted = applied(reverted);
    assert_eq!(reverted.len(), 2);
    assert!(reverted.iter().all(|c| c.source == ChangeSource::Restore));
    assert_eq!(
        std::fs::read_to_string(cwd.join("keep.txt")).unwrap(),
        "orig\n"
    );
    assert!(!cwd.join("fresh.txt").exists());

    // Whole-session net squash now cancels to empty because edits + restores net to zero.
    let net = session.collect_changes(ChangeScope::Session).await.unwrap();
    assert!(net.squashed.is_empty());
    // A restore has no producing call: it is anchored at its own entry, with no outcome.
    let restore_id = session
        .attach(None)
        .await
        .missed
        .iter()
        .find_map(|seq| {
            matches!(*seq.entry, Entry::FileRestore { .. })
                .then(|| EntryId(seq.entry.id().unwrap().to_owned()))
        })
        .unwrap();
    let restored: Vec<_> = net
        .changes
        .iter()
        .filter(|item| item.change.source == ChangeSource::Restore)
        .collect();
    assert_eq!(restored.len(), 2);
    for item in restored {
        assert_eq!(item.outcome, None);
        assert_eq!(
            item.anchor,
            Some(ChangeAnchor {
                entry_id: restore_id.clone(),
                call_id: None
            })
        );
    }

    // Blind `write` on keep.txt must fail because FileLedger still expects "edited\n", not "orig\n".
    within(session.prompt("try blind write")).await.unwrap();
    assert_eq!(
        std::fs::read_to_string(cwd.join("keep.txt")).unwrap(),
        "orig\n"
    );

    // Undo-of-revert: restore keep.txt back to "edited\n" using the `before` snapshot saved by restore_files.
    let keep_restore = reverted
        .iter()
        .find(|c| c.path.ends_with("keep.txt"))
        .unwrap();
    let redone = session
        .restore_files(RestoreRequest {
            files: vec![RestoreFile {
                path: keep_restore.path.clone(),
                target: RestoreTarget::Snapshot {
                    session_path: session.path().to_path_buf(),
                    sha256: keep_restore.before.as_ref().unwrap().sha256.clone(),
                },
                expected: ExpectedDisk::Hash {
                    sha256: FileLedger::hash(b"orig\n"),
                },
            }],
            force: false,
        })
        .await
        .unwrap();
    assert_eq!(applied(redone).len(), 1);
    assert_eq!(
        std::fs::read_to_string(cwd.join("keep.txt")).unwrap(),
        "edited\n"
    );

    // Calling restore_files while a run is active must return Error::Busy.
    let before_calls = host.api.requests().len();
    common::start_hanging(session.prompt("hang"), || {
        host.api.requests().len() > before_calls
    })
    .await;
    let busy = session
        .restore_files(RestoreRequest {
            files: vec![],
            force: false,
        })
        .await;
    assert!(matches!(busy, Err(Error::Busy)));
    session.abort();
    session.shutdown().await;
}

#[tokio::test]
async fn promoted_and_codemode_file_changes_are_collected_once() {
    let dir = tempfile::tempdir().unwrap();
    let opts = bash_options(dir.path());
    let cwd = opts.cwd.clone();
    std::fs::write(cwd.join("bg.txt"), "before\n").unwrap();
    std::fs::write(cwd.join("nested_bg.txt"), "before_nested\n").unwrap();
    std::fs::write(cwd.join("code.txt"), "before\n").unwrap();

    let host = common::host(
        dir.path(),
        vec![
            // Run 1: promoted async bash + wait must record bg.txt exactly once (not double-counted by wait).
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "b1",
                "bash",
                json!({ "command": "printf 'after\\n' > bg.txt", "async": true }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("w1", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("run 1 done")),
            // Run 2: a nested edit and a nested async bash inside codemode are each recorded once
            // (nested entry vs the script's rolled-up `files`) and attributed to Run 2.
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "cm1",
                "codemode",
                json!({
                    "code": "await tools.edit({ path: 'code.txt', edits: [{ oldText: 'before', newText: 'after' }] }); await tools.bash({ command: \"printf 'after_nested\\\\n' > nested_bg.txt\", async: true }); await tools.wait({}); return 'ok';"
                }),
            )])),
            ScriptedTurn::Reply(reply_text("run 2 done")),
        ],
    )
    .await;

    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("run 1")).await.unwrap();
    within(session.prompt("run 2")).await.unwrap();

    let runs = run_ids(&session);
    assert_eq!(runs.len(), 2);

    let r1 = session
        .collect_changes(ChangeScope::Run {
            run_id: runs[0].clone(),
        })
        .await
        .unwrap();
    assert_eq!(r1.changes.len(), 1);
    let [bg] = r1.squashed.try_into().unwrap();
    assert!(bg.path.ends_with("bg.txt"));
    assert_eq!(bg.mutations, 1);
    assert!(!bg.discontinuous);

    let r2 = session
        .collect_changes(ChangeScope::Run {
            run_id: runs[1].clone(),
        })
        .await
        .unwrap();
    assert_eq!(r2.changes.len(), 2);
    assert_eq!(names(&r2), ["code.txt", "nested_bg.txt"]);
    assert!(
        r2.squashed
            .iter()
            .all(|file| file.mutations == 1 && !file.discontinuous)
    );

    let all = session.collect_changes(ChangeScope::Session).await.unwrap();
    assert_eq!(all.changes.len(), 3);
    assert_eq!(all.squashed.len(), 3);
}

#[tokio::test]
async fn aborted_foreground_bash_preserves_observed_file_changes() {
    let dir = tempfile::tempdir().unwrap();
    let opts = bash_options(dir.path());
    let cwd = opts.cwd.clone();
    let marker = cwd.join("aborted.txt");

    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "b_abort",
                "bash",
                json!({ "command": "printf 'mutated\\n' > aborted.txt && sleep 30" }),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;

    let session = host.axo.create_session(opts).await.unwrap();
    let _ = within(async {
        tokio::join!(session.prompt("mutate then abort"), async {
            common::until(|| {
                marker.exists()
                    && std::fs::read_to_string(&marker).ok().as_deref() == Some("mutated\n")
            })
            .await;
            session.abort();
        })
    })
    .await;

    let collected = session.collect_changes(ChangeScope::Session).await.unwrap();
    assert_eq!(collected.squashed.len(), 1);
    assert!(collected.squashed[0].path.ends_with("aborted.txt"));
    assert!(collected.squashed[0].created);
    assert_eq!(collected.changes[0].change.source, ChangeSource::Observed);
    assert_eq!(
        collected.changes[0].outcome,
        Some(ChangeOutcome {
            is_error: true,
            exit: Some(CommandExit::Aborted)
        })
    );
    assert_eq!(
        collected.changes[0].anchor,
        call_anchor(&session, "b_abort").await
    );
}

#[tokio::test]
async fn outcome_reports_a_failing_command() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "b_fail",
                "bash",
                json!({ "command": "printf 'x\\n' > failed.txt; exit 3" }),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;
    let session = host
        .axo
        .create_session(bash_options(dir.path()))
        .await
        .unwrap();
    within(session.prompt("fail")).await.unwrap();

    let collected = session.collect_changes(ChangeScope::Session).await.unwrap();
    assert_eq!(
        change(&collected, "failed.txt").outcome,
        Some(ChangeOutcome {
            is_error: true,
            exit: Some(CommandExit::Exited { code: 3 })
        })
    );
    session.shutdown().await;
}

#[tokio::test]
async fn late_script_work_in_a_child_keeps_its_starting_anchor() {
    let dir = tempfile::tempdir().unwrap();
    let gate = tempfile::tempdir().unwrap();
    let go = gate.path().join("go");
    let spare = || ScriptedTurn::Reply(reply_text("noted"));
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "p1_spawn",
                "spawn",
                json!({ "task": "start", "model": "test/child" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("p1_wait", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("run 1 done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "p2_send",
                "send",
                json!({ "to": "agent_1", "message": "ack" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[("p2_wait", "wait", json!({}))])),
            ScriptedTurn::Reply(reply_text("run 2 done")),
            spare(),
            spare(),
            spare(),
        ],
    )
    .await;
    // The child's script outlives its run: it writes only after the parent's second run
    // has messaged the child, so its edit is journaled in that later submission.
    let code = format!(
        "await tools.bash({{ command: \"while [ ! -e '{}' ]; do sleep 0.05; done\" }}); await tools.write({{ path: 'late.txt', content: 'late\\n' }}); return 'ok';",
        go.display()
    );
    host.api.lane(
        "child",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "cm1",
                "codemode",
                json!({ "code": code, "async": true }),
            )])),
            ScriptedTurn::Reply(reply_text("started")),
            ScriptedTurn::Reply(reply_text("ack")),
            spare(),
            spare(),
        ],
    );
    let parent = host
        .axo
        .create_session(bash_options(dir.path()))
        .await
        .unwrap();
    within(parent.prompt("run 1")).await.unwrap();
    within(parent.prompt("run 2")).await.unwrap();
    std::fs::write(&go, "").unwrap();
    let all = within(async {
        loop {
            let all = parent.collect_changes(ChangeScope::Session).await.unwrap();
            if names(&all).contains(&"late.txt") {
                break all;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;

    let p1_spawn = call_anchor(&parent, "p1_spawn").await;
    assert_eq!(change(&all, "late.txt").anchor, p1_spawn);
    let runs = run_ids(&parent);
    let run = |at: usize| {
        parent.collect_changes(ChangeScope::Run {
            run_id: runs[at].clone(),
        })
    };
    let run1 = run(0).await.unwrap();
    assert_eq!(change(&run1, "late.txt").anchor, p1_spawn);
    assert!(!names(&run(1).await.unwrap()).contains(&"late.txt"));
    parent.shutdown().await;
}

#[tokio::test]
async fn background_command_files_follow_the_starting_call() {
    let dir = tempfile::tempdir().unwrap();
    let gate = tempfile::tempdir().unwrap();
    let go = gate.path().join("go");
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("run 0 done")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "b1",
                "bash",
                json!({
                    "command": format!(
                        "while [ ! -e '{}' ]; do sleep 0.05; done; printf 'late\\n' > late.txt",
                        go.display()
                    ),
                    "async": true
                }),
            )])),
            ScriptedTurn::Reply(reply_text("run 1 done")),
            // Spare replies for the wake-ups the command's result delivery may cause.
            ScriptedTurn::Reply(reply_text("noted")),
            ScriptedTurn::Reply(reply_text("noted")),
        ],
    )
    .await;
    let session = host
        .axo
        .create_session(bash_options(dir.path()))
        .await
        .unwrap();
    within(session.prompt("run 0")).await.unwrap();
    let run0_end = last_run_end(&session);
    within(session.prompt("run 1")).await.unwrap();
    let run1_end = last_run_end(&session);

    // Move off the branch that started the command, then let it finish: its end is
    // journaled after `run1_end` and on the other branch.
    session
        .navigate(Some(run0_end.clone()), NavigateOptions::default())
        .await
        .unwrap();
    std::fs::write(&go, "").unwrap();
    entry(
        &session,
        |e| matches!(e, Entry::JobEnd { job_id, .. } if job_id == "bg_1"),
    )
    .await;

    let turn = session
        .collect_changes(ChangeScope::Range {
            from: Some(run0_end),
            to: Some(run1_end),
        })
        .await
        .unwrap();
    assert_eq!(names(&turn), ["late.txt"]);
    let late = change(&turn, "late.txt");
    assert_eq!(late.call_id.as_deref(), Some("b1"));
    assert_eq!(late.anchor, call_anchor(&session, "b1").await);
    assert_eq!(
        late.outcome,
        Some(ChangeOutcome {
            is_error: false,
            exit: Some(CommandExit::Exited { code: 0 })
        })
    );

    // The current branch never started the command, so it owns none of its files.
    let here = session.collect_changes(ChangeScope::Session).await.unwrap();
    assert!(here.changes.is_empty(), "{here:?}");
    session.shutdown().await;
}

#[tokio::test]
async fn observed_patches_share_one_budget_while_keeping_snapshots_and_counts() {
    let dir = tempfile::tempdir().unwrap();
    let opts = bash_options(dir.path());
    let cwd = opts.cwd.clone();

    let run_git = |args: &[&str]| {
        let status = Command::new("git")
            .args(args)
            .current_dir(&cwd)
            .env("GIT_AUTHOR_NAME", "test")
            .env("GIT_AUTHOR_EMAIL", "test@example.com")
            .env("GIT_COMMITTER_NAME", "test")
            .env("GIT_COMMITTER_EMAIL", "test@example.com")
            .status()
            .unwrap();
        assert!(status.success());
    };
    run_git(&["init", "-q"]);
    for i in 0..6 {
        std::fs::write(cwd.join(format!("f_{i}.txt")), "old\n").unwrap();
    }
    run_git(&["add", "."]);
    run_git(&["commit", "-q", "-m", "init"]);

    // Each file gains 1,150 lines of 51 bytes: a ~60 KiB patch, under the 64 KiB per-patch
    // cap, so four fit the 256 KiB batch budget and the last two do not.
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "bulk",
                "bash",
                json!({ "command": "for f in f_*.txt; do seq -f '%050g' 1150 > \"$f\"; done" }),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;

    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("bulk edit")).await.unwrap();

    let collected = session.collect_changes(ChangeScope::Session).await.unwrap();
    assert_eq!(collected.squashed.len(), 6);
    for (at, file) in collected.squashed.iter().enumerate() {
        assert!(file.path.ends_with(&format!("f_{at}.txt")));
        assert!(file.before.is_some() && file.after.is_some());
        let diff = file.diff.as_ref().expect("line counts retained");
        assert_eq!((diff.additions, diff.deletions), (1150, 1));
        assert_eq!(diff.patch.is_some(), at < 4, "{at}");
        assert_eq!(diff.patch_truncated, at >= 4, "{at}");
    }
}

#[tokio::test]
async fn range_navigate_and_fork_in_tree_collect() {
    let dir = tempfile::tempdir().unwrap();
    let host = two_run_tree(dir.path()).await;
    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    within(parent.prompt("run 1")).await.unwrap();

    // Capture the Run 1 end entry id to fork from (and navigate back to later).
    let run1_end_id: EntryId = common::journal(&parent)
        .iter()
        .rev()
        .find_map(|line| {
            (line["type"] == "run_end").then(|| EntryId(line["id"].as_str().unwrap().into()))
        })
        .unwrap();
    let run1_id = run_ids(&parent)[0].clone();

    // Fork at Run 1 end, then run Run 2 on the original parent.
    let forked = parent.fork(&run1_end_id).await.unwrap().session;
    within(parent.prompt("run 2")).await.unwrap();

    // On the fork, Run 1 and Session keep the pre-fork parent and child work and never see
    // the parent's post-fork Run 2.
    for scope in [
        ChangeScope::Run {
            run_id: run1_id.clone(),
        },
        ChangeScope::Session,
    ] {
        let collected = forked.collect_changes(scope).await.unwrap();
        assert_eq!(names(&collected), ["shared.txt"]);
        assert_eq!(contributors(&collected).len(), 2);
    }
    forked.shutdown().await;

    // On the parent, a range after Run 1 holds only Run 2.
    let range_r2 = parent
        .collect_changes(ChangeScope::Range {
            from: Some(run1_end_id.clone()),
            to: None,
        })
        .await
        .unwrap();
    assert_eq!(names(&range_r2), ["b.txt", "extra.txt"]);

    // Navigating back abandons Run 2: b.txt and the child work it caused (extra.txt) leave
    // Session scope; both Run 1 contributions stay.
    parent
        .navigate(Some(run1_end_id), NavigateOptions::default())
        .await
        .unwrap();
    let after_nav = parent.collect_changes(ChangeScope::Session).await.unwrap();
    assert_eq!(names(&after_nav), ["shared.txt"]);
    let ids = contributors(&after_nav);
    assert!(ids.len() == 2 && ids[0] == parent.id(), "{ids:?}");
    assert_eq!(after_nav.changes.len(), 2);
    parent.shutdown().await;
}

#[tokio::test]
async fn restore_files_guards_shutdown_symlinks_absent_force_rollback_and_lazy_jsonl() {
    let dir = tempfile::tempdir().unwrap();
    let opts = options(dir.path());
    let cwd = opts.cwd.clone();

    // 1. Fresh unopened session (lazy JSONL): restore_files with Delete must create and persist Entry::FileRestore.
    let host = common::host(dir.path(), vec![]).await;
    let fresh = host.axo.create_session(opts).await.unwrap();
    let fresh_path = fresh.path().to_path_buf();
    let doomed = cwd.join("doomed.txt");
    std::fs::write(&doomed, "temp\n").unwrap();
    assert!(!fresh_path.exists());

    let res = fresh
        .restore_files(RestoreRequest {
            files: vec![RestoreFile {
                path: doomed.to_string_lossy().into_owned(),
                target: RestoreTarget::Delete,
                expected: ExpectedDisk::Hash {
                    sha256: FileLedger::hash(b"temp\n"),
                },
            }],
            force: false,
        })
        .await
        .unwrap();
    let res = applied(res);
    assert_eq!(res.len(), 1);
    assert!(!doomed.exists());
    assert!(
        fresh_path.exists(),
        "lazy JSONL must be created on FileRestore"
    );

    // Re-read from disk after shutdown/drop to confirm durability and replay.
    let saved_sha = res[0].before.as_ref().unwrap().sha256.clone();
    fresh.shutdown().await;

    // 2. Calling restore_files after shutdown() must return Error::MaintenanceAborted and touch nothing.
    let after_shutdown = fresh
        .restore_files(RestoreRequest {
            files: vec![RestoreFile {
                path: doomed.to_string_lossy().into_owned(),
                target: RestoreTarget::Snapshot {
                    session_path: fresh_path.clone(),
                    sha256: saved_sha.clone(),
                },
                expected: ExpectedDisk::Absent,
            }],
            force: false,
        })
        .await;
    assert!(matches!(after_shutdown, Err(Error::MaintenanceAborted)));
    assert!(!doomed.exists());
    drop(fresh);

    let (_, entries) = host.axo.open_session_read(&fresh_path).await.unwrap();
    assert!(
        entries
            .iter()
            .any(|seq| matches!(&*seq.entry, Entry::FileRestore { changes, .. } if changes.len() == 1 && changes[0].deleted))
    );

    // 3. Reopen: ExpectedDisk::Absent reverts deletion; force: true overwrites drift; symlinks rejected; mid-batch error rolls back.
    let reopened = host
        .axo
        .open_session(&fresh_path, options(dir.path()))
        .await
        .unwrap();

    // ExpectedDisk::Absent succeeds while doomed.txt is absent.
    let restored = reopened
        .restore_files(RestoreRequest {
            files: vec![RestoreFile {
                path: doomed.to_string_lossy().into_owned(),
                target: RestoreTarget::Snapshot {
                    session_path: fresh_path.clone(),
                    sha256: saved_sha.clone(),
                },
                expected: ExpectedDisk::Absent,
            }],
            force: false,
        })
        .await
        .unwrap();
    assert_eq!(applied(restored).len(), 1);
    assert_eq!(std::fs::read_to_string(&doomed).unwrap(), "temp\n");

    // ExpectedDisk::Absent conflicts when file exists; force: true bypasses conflict.
    std::fs::write(&doomed, "drifted\n").unwrap();
    let conflict = reopened
        .restore_files(RestoreRequest {
            files: vec![RestoreFile {
                path: doomed.to_string_lossy().into_owned(),
                target: RestoreTarget::Snapshot {
                    session_path: fresh_path.clone(),
                    sha256: saved_sha.clone(),
                },
                expected: ExpectedDisk::Absent,
            }],
            force: false,
        })
        .await
        .unwrap();
    assert!(
        matches!(&conflict, RestoreResult::Conflicts { conflicts } if conflicts.len() == 1),
        "{conflict:?}"
    );

    let forced = reopened
        .restore_files(RestoreRequest {
            files: vec![RestoreFile {
                path: doomed.to_string_lossy().into_owned(),
                target: RestoreTarget::Snapshot {
                    session_path: fresh_path.clone(),
                    sha256: saved_sha.clone(),
                },
                expected: ExpectedDisk::Absent,
            }],
            force: true,
        })
        .await
        .unwrap();
    assert_eq!(applied(forced).len(), 1);
    assert_eq!(std::fs::read_to_string(&doomed).unwrap(), "temp\n");

    // Symlink target must be rejected with Error::InvalidInput without touching target.
    let link = cwd.join("sym.txt");
    std::os::unix::fs::symlink(&doomed, &link).unwrap();
    let sym_err = reopened
        .restore_files(RestoreRequest {
            files: vec![RestoreFile {
                path: link.to_string_lossy().into_owned(),
                target: RestoreTarget::Delete,
                expected: ExpectedDisk::Absent,
            }],
            force: true,
        })
        .await;
    assert!(matches!(sym_err, Err(Error::InvalidInput(_))));
    assert!(link.symlink_metadata().is_ok());
    assert!(doomed.exists());

    // A mid-batch I/O failure keeps and journals the applied prefix: `x` is created, then
    // `x/nested` fails because `x` is a file.
    let x = cwd.join("x");
    let nested = x.join("nested");
    let snapshot = |path: &std::path::Path| RestoreFile {
        path: path.to_string_lossy().into_owned(),
        target: RestoreTarget::Snapshot {
            session_path: fresh_path.clone(),
            sha256: saved_sha.clone(),
        },
        expected: ExpectedDisk::Absent,
    };
    let failed = reopened
        .restore_files(RestoreRequest {
            files: vec![snapshot(&x), snapshot(&nested)],
            force: false,
        })
        .await
        .unwrap();
    let RestoreResult::Failed {
        changes,
        apply_error: Some(apply_error),
        journal_error: None,
    } = failed
    else {
        panic!("expected an apply failure: {failed:?}")
    };
    assert_eq!(apply_error.path, nested.to_string_lossy());
    assert_eq!(changes.len(), 1);
    assert!(changes[0].created && changes[0].path == x.to_string_lossy());
    assert_eq!(std::fs::read_to_string(&x).unwrap(), "temp\n");
    let lines = common::journal(&reopened);
    let restores: Vec<_> = lines
        .iter()
        .filter(|line| line["type"] == "file_restore")
        .collect();
    assert_eq!(restores.last().unwrap()["changes"][0]["path"], json!(x));
    reopened.shutdown().await;
}

#[tokio::test]
async fn restore_reports_a_failed_journal_append_with_the_applied_change() {
    let dir = tempfile::tempdir().unwrap();
    let gate = common::WriteGate::new(|entry| matches!(entry, Entry::FileRestore { .. }));
    let host = common::gated_host(
        dir.path(),
        json!([{"id":"m"}]),
        &gate,
        vec![ScriptedTurn::Reply(reply_text("hi"))],
    )
    .await;
    let opts = options(dir.path());
    let doomed = opts.cwd.join("doomed.txt");
    std::fs::write(&doomed, "temp\n").unwrap();
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("hello")).await.unwrap();

    let restore = session.restore_files(RestoreRequest {
        files: vec![RestoreFile {
            path: doomed.to_string_lossy().into_owned(),
            target: RestoreTarget::Delete,
            expected: ExpectedDisk::Hash {
                sha256: FileLedger::hash(b"temp\n"),
            },
        }],
        force: false,
    });
    let check = async {
        gate.entered.notified().await;
        assert!(!doomed.exists());
        gate.fail.store(true, std::sync::atomic::Ordering::Release);
        gate.release.notify_one();
    };
    let (result, ()) = within(async { tokio::join!(restore, check) }).await;
    let RestoreResult::Failed {
        changes,
        apply_error: None,
        journal_error: Some(_),
    } = result.unwrap()
    else {
        panic!("expected a journal failure")
    };
    assert!(changes.len() == 1 && changes[0].deleted);
    assert!(
        !common::journal(&session)
            .iter()
            .any(|line| line["type"] == "file_restore")
    );
    session.shutdown().await;
}

#[tokio::test]
async fn sandboxed_bash_with_a_writable_cwd_reports_created_files() {
    // The system temp dir: the read-only sandbox grants /tmp, so the cwd stays writable.
    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "make",
                "bash",
                json!({ "command": "printf made > made.txt" }),
            )])),
            ScriptedTurn::Reply(reply_text("made")),
        ],
    )
    .await;
    let opts = axo::SessionOptions {
        host: axo::Registrations {
            definitions: axo::Definitions {
                modes: vec![axo::ModeSpec {
                    name: "inspect".into(),
                    description: "Inspect.".into(),
                    body: "Inspect.".into(),
                    bash: axo::BashAccess::ReadOnly,
                    ..Default::default()
                }],
                ..Default::default()
            },
            ..Default::default()
        },
        ..bash_options(dir.path())
    };
    let made = opts.cwd.join("made.txt");
    let session = host.axo.create_session(opts).await.unwrap();
    session.set_mode(Some("inspect")).await.unwrap();
    within(session.prompt("make a file")).await.unwrap();
    if !made.exists() {
        // No Landlock on this kernel: read-only bash fails closed and writes nothing.
        session.shutdown().await;
        return;
    }
    let collected = session.collect_changes(ChangeScope::Session).await.unwrap();
    let [file] = collected.squashed.try_into().unwrap();
    assert!(file.created && file.path.ends_with("made.txt"));
    session.shutdown().await;
}
