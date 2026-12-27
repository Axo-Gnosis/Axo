//! Session URLs survive reopening and forks without sharing writable scratch files.

use crate::common;

use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use axo::EntryId;
use axo::tools::Located;
use axo::{ProjectAccess, SchemeUrl, SessionOptions, SessionTools, Target, ToolFactory};
use axo_agent::{RunOutcome, Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{ScriptedTurn, UserBlock};
use common::{options, tool_text, within};
use serde_json::{Value, json};

struct Where(Arc<SessionTools>);

#[async_trait]
impl Tool for Where {
    fn name(&self) -> &str {
        "where"
    }

    fn description(&self) -> &str {
        "Shows where local:// resolves."
    }

    fn parameters(&self) -> &Value {
        static PARAMETERS: LazyLock<Value> =
            LazyLock::new(|| json!({"type": "object", "properties": {}}));
        &PARAMETERS
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        if cx.cancel.is_cancelled() {
            return Err(ToolError("Operation aborted".into()));
        }
        match self.0.locate("local://").await? {
            Located::File { path, .. } => Ok(ToolOutput {
                content: vec![UserBlock::Text {
                    text: path.display().to_string(),
                }],
                ..ToolOutput::default()
            }),
            _ => Err(ToolError("not a file".into())),
        }
    }
}

fn bash_options(dir: &Path) -> SessionOptions {
    let mut options = common::bash_options(dir);
    let factory: ToolFactory =
        Arc::new(|tools: &Arc<SessionTools>| -> Arc<dyn Tool> { Arc::new(Where(tools.clone())) });
    options.host.tools = vec![axo::HostTool::direct(factory)];
    options
}

fn artifact_id(text: &str) -> u64 {
    artifact_after(text, "Full output: artifact://")
}

fn artifact_after(text: &str, marker: &str) -> u64 {
    let (_, suffix) = text
        .split_once(marker)
        .unwrap_or_else(|| panic!("bash must report {marker}: {text}"));
    let end = suffix
        .find(|ch: char| !ch.is_ascii_digit())
        .unwrap_or(suffix.len());
    suffix[..end].parse().expect("numeric artifact ID")
}

#[tokio::test]
async fn session_urls_preserve_artifacts_and_isolate_fork_scratch_files() {
    let dir = tempfile::tempdir().unwrap();
    let (path, artifact) = {
        let host = common::host(
            dir.path(),
            vec![
                ScriptedTurn::Reply(reply_tool_calls(&[
                    (
                        "c1",
                        "bash",
                        json!({"command": "printf v1 > local://plan.md"}),
                    ),
                    ("w1", "where", json!({})),
                ])),
                ScriptedTurn::Reply(reply_tool_calls(&[(
                    "c2",
                    "bash",
                    json!({"command": "seq 1 5000; cat local://plan.md"}),
                )])),
                ScriptedTurn::Reply(reply_text("saved")),
            ],
        )
        .await
        .axo;
        let session = host.create_session(bash_options(dir.path())).await.unwrap();
        assert_eq!(
            within(session.prompt("Save a plan and print it after a long sequence."))
                .await
                .unwrap(),
            RunOutcome::Done
        );
        let entries = session.attach(None).await.missed;
        tool_text(&entries, "c1");
        let output = tool_text(&entries, "c2");
        assert!(output.contains("v1"), "{output}");
        let artifact = artifact_id(&output);
        let path = session.path().to_path_buf();
        let session_dir = path.with_extension("");
        assert_eq!(
            tool_text(&entries, "w1"),
            session_dir.join("local").display().to_string()
        );
        assert!(
            session_dir
                .join("artifacts")
                .join(format!("{artifact}.bash.c2.log"))
                .is_file()
        );
        assert_eq!(
            std::fs::read_to_string(session_dir.join("local/plan.md")).unwrap(),
            "v1"
        );
        session.shutdown().await;
        (path, artifact)
    };

    // Script the dependent read only after parsing the URL returned by real bash.
    let artifact_url = format!("artifact://{artifact}");
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c3",
                "read",
                json!({"path": format!("{artifact_url}:4999+3")}),
            )])),
            ScriptedTurn::Reply(reply_text("read the full output")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c4",
                "read",
                json!({"path": format!("{artifact_url}:4999+3")}),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("c5", "read", json!({"path": "local://plan.md"})),
                ("w2", "where", json!({})),
            ])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c6",
                "write",
                json!({"path": "local://plan.md", "content": "v2"}),
            )])),
            ScriptedTurn::Reply(reply_text("updated the fork")),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "c7",
                "bash",
                json!({"command": "seq 1 5000"}),
            )])),
            ScriptedTurn::Reply(reply_text("printed another sequence")),
        ],
    )
    .await
    .axo;
    let session = host
        .open_session(&path, bash_options(dir.path()))
        .await
        .unwrap();
    assert_eq!(
        within(session.prompt("Read the end of the saved output."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let entries = session.attach(None).await.missed;
    let output = tool_text(&entries, "c3");
    assert!(output.contains("4999"), "{output}");
    assert!(output.contains("v1"), "{output}");
    let last_entry = EntryId(entries.last().unwrap().entry.id().unwrap().to_owned());
    let fork = within(session.fork(&last_entry)).await.unwrap().session;

    // Read the copied scratch file before replacing it: freshness is per host path.
    assert_eq!(
        within(fork.prompt("Read the saved output and plan, then replace the plan."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let entries = fork.attach(None).await.missed;
    assert!(tool_text(&entries, "c4").contains("4999"));
    assert!(tool_text(&entries, "c5").contains("v1"));
    tool_text(&entries, "c6");
    let parent_dir = path.with_extension("");
    let fork_dir = fork.path().with_extension("");
    let fork_location = tool_text(&entries, "w2");
    assert_eq!(fork_location, fork_dir.join("local").display().to_string());
    assert_ne!(tool_text(&entries, "w1"), fork_location);
    assert_eq!(
        std::fs::read_to_string(parent_dir.join("local/plan.md")).unwrap(),
        "v1"
    );
    assert_eq!(
        std::fs::read_to_string(fork_dir.join("local/plan.md")).unwrap(),
        "v2"
    );
    let artifact_file = format!("artifacts/{artifact}.bash.c2.log");
    let parent_metadata = std::fs::metadata(parent_dir.join(&artifact_file)).unwrap();
    let fork_metadata = std::fs::metadata(fork_dir.join(&artifact_file)).unwrap();
    assert_eq!(parent_metadata.dev(), fork_metadata.dev());
    assert_eq!(parent_metadata.ino(), fork_metadata.ino());
    assert!(parent_metadata.permissions().readonly());
    // Hosts resolve through each session's registry: one URL, one file per session.
    let url = fork
        .schemes()
        .exact(&artifact_url)
        .expect("artifact:// is registered");
    assert_eq!(
        fork.schemes().resolve(&url).await.unwrap(),
        Target::File {
            path: fork_dir.join(&artifact_file),
            writable: false
        }
    );
    assert_eq!(
        session.schemes().resolve(&url).await.unwrap(),
        Target::File {
            path: parent_dir.join(&artifact_file),
            writable: false
        }
    );
    // A saved session resolves alike without opening it, even while another handle has it open.
    let closed = host
        .schemes(fork.path(), Some(ProjectAccess::Ignore), &[])
        .await
        .unwrap();
    assert_eq!(
        closed.resolve(&url).await.unwrap(),
        fork.schemes().resolve(&url).await.unwrap()
    );
    let closed = host
        .schemes(&path, Some(ProjectAccess::Ignore), &[])
        .await
        .unwrap();
    let plan = closed
        .exact("local://plan.md")
        .expect("local:// is registered");
    assert_eq!(
        closed.resolve(&plan).await.unwrap(),
        session.schemes().resolve(&plan).await.unwrap()
    );
    // Unregistered schemes fall through for links, and resolve errors instead of panicking.
    assert!(fork.schemes().exact("omp://x").is_none());
    let unknown = SchemeUrl {
        scheme: "nope".into(),
        path: String::new(),
    };
    let error = fork.schemes().resolve(&unknown).await.unwrap_err();
    assert!(
        error.0.starts_with("Unknown scheme: nope://"),
        "{}",
        error.0
    );

    assert_eq!(
        within(fork.prompt("Print another long sequence."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let entries = fork.attach(None).await.missed;
    let next_artifact = artifact_id(&tool_text(&entries, "c7"));
    assert!(next_artifact > artifact);
    assert!(
        fork_dir
            .join("artifacts")
            .join(format!("{next_artifact}.bash.c7.log"))
            .is_file()
    );
    fork.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn forks_snapshot_live_spools_and_share_finished_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("c1", "bash", json!({"command": "seq 1 5000"})),
                (
                    "c2",
                    "bash",
                    json!({"command": "sh -c 'while :; do echo tick; sleep 0.1; done' & echo started"}),
                ),
            ])),
            ScriptedTurn::Reply(reply_text("left a helper ticking")),
        ],
    )
    .await.axo;
    let session = host.create_session(bash_options(dir.path())).await.unwrap();
    assert_eq!(
        within(session.prompt("Print a long sequence and start a ticking helper."))
            .await
            .unwrap(),
        RunOutcome::Done
    );
    let entries = session.attach(None).await.missed;
    let finished = format!(
        "artifacts/{}.bash.c1.log",
        artifact_id(&tool_text(&entries, "c1"))
    );
    let live = format!(
        "artifacts/{}.bash.c2.log",
        artifact_after(&tool_text(&entries, "c2"), "continues in artifact://")
    );

    let last_entry = EntryId(entries.last().unwrap().entry.id().unwrap().to_owned());
    let fork = within(session.fork(&last_entry)).await.unwrap().session;
    let parent_dir = session.path().with_extension("");
    let fork_dir = fork.path().with_extension("");

    // The helper still writes the parent's spool: the child gets a private, frozen copy.
    let parent_live = std::fs::metadata(parent_dir.join(&live)).unwrap();
    let fork_live = std::fs::metadata(fork_dir.join(&live)).unwrap();
    assert_ne!(
        (parent_live.dev(), parent_live.ino()),
        (fork_live.dev(), fork_live.ino())
    );
    assert!(!parent_live.permissions().readonly());
    assert!(fork_live.permissions().readonly());
    let snapshot = std::fs::read(fork_dir.join(&live)).unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
    while std::fs::metadata(parent_dir.join(&live)).unwrap().len() <= snapshot.len() as u64 {
        assert!(
            std::time::Instant::now() < deadline,
            "the helper stopped writing the parent's spool"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert_eq!(std::fs::read(fork_dir.join(&live)).unwrap(), snapshot);

    // Finished artifacts are immutable, so they stay hard-linked.
    let parent_finished = std::fs::metadata(parent_dir.join(&finished)).unwrap();
    let fork_finished = std::fs::metadata(fork_dir.join(&finished)).unwrap();
    assert_eq!(
        (parent_finished.dev(), parent_finished.ino()),
        (fork_finished.dev(), fork_finished.ino())
    );
    fork.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn shared_local_dir_across_parent_and_child() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("parent ready")); 4],
    )
    .await;
    host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("r1", "read", json!({"path": "local://seed.txt"})),
                (
                    "w1",
                    "write",
                    json!({"path": "local://from-child.txt", "content": "hello from child"}),
                ),
            ])),
            ScriptedTurn::Reply(reply_text("child wrote local")),
        ],
    );

    let parent = host
        .axo
        .create_session(common::team_options(dir.path()))
        .await
        .unwrap();
    common::within(parent.prompt("hello")).await.unwrap();

    let seed_url = parent.schemes().exact("local://seed.txt").unwrap();
    let axo::Target::File {
        path: seed_path, ..
    } = parent.schemes().resolve(&seed_url).await.unwrap()
    else {
        panic!("expected local:// file target");
    };
    std::fs::write(&seed_path, "seed from parent").unwrap();

    let child = common::within(parent.spawn(axo::SpawnRequest {
        agent: Some("alpha".into()),
        task: "read and write local://".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    common::wait_job_end(&parent, &child.job).await;

    let child_lines = common::journal(&child.session);
    let read_res = common::tool_result(&child_lines, "r1");
    assert!(
        common::message_text(read_res).contains("seed from parent"),
        "{}",
        common::message_text(read_res)
    );

    let child_file_text = common::read_scheme(parent.schemes(), "local://from-child.txt")
        .await
        .unwrap();
    assert_eq!(child_file_text, "hello from child");

    // Closed-session scheme resolution for the child also resolves to the shared root local:// dir.
    let child_path = child.session.path().to_path_buf();
    let offline_schemes = host
        .axo
        .schemes(&child_path, Some(axo::ProjectAccess::Ignore), &[])
        .await
        .unwrap();
    assert_eq!(
        common::read_scheme(&offline_schemes, "local://from-child.txt")
            .await
            .unwrap(),
        "hello from child"
    );

    parent.shutdown().await;
}

#[tokio::test]
async fn read_line_bytes_pages_local_file_without_authorizing_write() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[
                (
                    "r1",
                    "read",
                    json!({"path": "local://poster.svg", "lineBytes": {"line": 1, "offset": 0}}),
                ),
                (
                    "w1",
                    "write",
                    json!({"path": "local://poster.svg", "content": "overwritten"}),
                ),
            ])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;

    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    let local_url = session.schemes().exact("local://poster.svg").unwrap();
    let axo::Target::File { path, .. } = session.schemes().resolve(&local_url).await.unwrap()
    else {
        panic!("expected local:// to resolve to file");
    };
    let big_line = format!("<svg>{}</svg>", "a".repeat(60_000));
    std::fs::write(&path, &big_line).unwrap();

    common::within(session.prompt("page poster.svg"))
        .await
        .unwrap();
    common::runs_ended(&session, 1).await;

    let lines = common::journal(&session);
    let r1 = common::tool_result(&lines, "r1");
    assert_eq!(
        r1["message"]["isError"],
        false,
        "lineBytes on local:// must succeed: {}",
        common::message_text(r1)
    );
    let r1_text = common::message_text(r1);
    assert!(
        r1_text.contains("local://poster.svg (line 1, bytes [0,") && r1_text.contains("1\t<svg>"),
        "expected paged line output: {r1_text}"
    );
    let next_offset = r1["message"]["details"]["reads"][0]["nextOffset"]
        .as_u64()
        .expect("60KB line must return nextOffset");
    assert!(next_offset > 0 && (next_offset as usize) < big_line.len());

    // Partial byte-paging must NOT authorize replacing the whole file via `write`.
    let w1 = common::tool_result(&lines, "w1");
    assert_eq!(
        w1["message"]["isError"],
        true,
        "lineBytes must not authorize full-file write: {}",
        common::message_text(w1)
    );

    session.shutdown().await;
}
