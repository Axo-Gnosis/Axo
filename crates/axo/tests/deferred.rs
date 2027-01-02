//! Deferred tools preserve the cached prompt and promote only on capable models.

use crate::common;

use std::sync::{Arc, LazyLock};

use async_trait::async_trait;
use axo::{Exposure, HostTool, Session, SessionTools, ToolFactory};
use axo_agent::{Tool, ToolContext, ToolError, ToolOutput};
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::transcript::{current_system_message, current_system_prompt};
use axo_ai::{Message, RecordedRequest, ScriptedTurn, UserBlock};
use common::{options, within};
use serde_json::{Value, json};

struct Probe(&'static str);

#[async_trait]
impl Tool for Probe {
    fn name(&self) -> &str {
        self.0
    }

    fn description(&self) -> &str {
        "Returns the supplied value."
    }

    fn parameters(&self) -> &Value {
        static PARAMETERS: LazyLock<Value> = LazyLock::new(
            || json!({"type":"object", "properties":{"value":{"type":"string"}}, "required":["value"]}),
        );
        &PARAMETERS
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: format!(
                    "{} executed: {}",
                    self.0,
                    cx.call.arguments["value"].as_str().unwrap()
                ),
            }],
            ..ToolOutput::default()
        })
    }
}

fn deferred(name: &'static str) -> HostTool {
    let factory: ToolFactory =
        Arc::new(move |_: &Arc<SessionTools>| -> Arc<dyn Tool> { Arc::new(Probe(name)) });
    HostTool::deferred(factory)
}

fn declared(request: &RecordedRequest) -> Vec<String> {
    current_system_message(request.transcript.messages())
        .unwrap()
        .tools_added
        .into_iter()
        .map(|tool| tool.name)
        .collect()
}

/// The `Session::tools` entry named `name`.
fn tool_info(session: &Session, name: &str) -> axo::SessionToolInfo {
    session
        .tools()
        .into_iter()
        .find(|tool| tool.name == name)
        .unwrap_or_else(|| panic!("{name} is listed"))
}

fn user_text(message: &Message) -> String {
    match message {
        Message::User(user) => user
            .content
            .iter()
            .filter_map(UserBlock::as_text)
            .collect::<Vec<_>>()
            .join("\n"),
        _ => String::new(),
    }
}

fn successful_result(request: &RecordedRequest, id: &str) -> String {
    let result = request
        .transcript
        .iter()
        .find_map(|message| match message {
            Message::ToolResult(result) if result.tool_call_id == id => Some(result),
            _ => None,
        })
        .expect("tool result");
    assert!(!result.is_error, "{result:?}");
    result
        .content
        .iter()
        .filter_map(UserBlock::as_text)
        .collect::<Vec<_>>()
        .join("\n")
}

#[tokio::test]
async fn deferred_call_preserves_declarations_and_system_prompt() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "invoke",
                "call",
                json!({"tool":"probe", "args":{"value":"cedar"}}),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;
    let mut opts = options(dir.path());
    opts.host.tools = vec![deferred("probe")];
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("Run probe.")).await.unwrap();

    let requests = host.api.requests();
    assert_eq!(requests.len(), 2);
    let names = declared(&requests[0]);
    assert!(names.iter().any(|name| name == "call"));
    assert!(!names.iter().any(|name| name == "probe"));
    for request in &requests {
        assert_eq!(declared(request), names);
        assert_eq!(
            current_system_prompt(request.transcript.messages()),
            current_system_prompt(requests[0].transcript.messages())
        );
    }
    assert!(
        requests[0]
            .transcript
            .iter()
            .any(|message| user_text(message).contains("- probe:"))
    );
    assert!(successful_result(&requests[1], "invoke").contains("probe executed: cedar"));
    session.shutdown().await;
}

#[tokio::test]
async fn changing_deferred_tools_announces_only_the_catalog_delta() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("first")),
            ScriptedTurn::Reply(reply_text("second")),
        ],
    )
    .await;
    let mut opts = options(dir.path());
    opts.host.tools = vec![deferred("a")];
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("First.")).await.unwrap();
    session
        .set_tools(vec![deferred("a"), deferred("b")])
        .await
        .unwrap();
    within(session.prompt("Second.")).await.unwrap();

    let requests = host.api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(declared(&requests[0]), declared(&requests[1]));
    assert_eq!(
        current_system_prompt(requests[0].transcript.messages()),
        current_system_prompt(requests[1].transcript.messages())
    );
    assert!(
        requests[0]
            .transcript
            .iter()
            .any(|message| user_text(message).contains("- a:"))
    );
    let delta = requests[1]
        .transcript
        .iter()
        .map(user_text)
        .find(|text| text.contains("Added:\n- b:"))
        .expect("catalog addition");
    assert!(!delta.contains("- a:"), "{delta}");
    session.shutdown().await;
}

#[tokio::test]
async fn compaction_reannounces_the_catalog_after_the_summary() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m", "contextWindow":100_000, "maxTokens":4096}]),
        json!({"compaction":{
            "enabled":false, "reserveTokens":1024, "keepRecentTokens":50, "summaryRequest":"live"
        }}),
        vec![
            ScriptedTurn::Reply(reply_text(&"first answer ".repeat(400))),
            ScriptedTurn::Reply(reply_text(&"second answer ".repeat(400))),
            ScriptedTurn::Reply(reply_text("ok")),
            ScriptedTurn::Reply(reply_text("SUMMARY_SENTINEL: remember cedar.")),
            ScriptedTurn::Reply(reply_text("after compaction")),
        ],
    )
    .await;
    let mut opts = options(dir.path());
    opts.host.tools = vec![deferred("probe")];
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("Remember cedar.")).await.unwrap();
    within(session.prompt("Keep remembering.")).await.unwrap();
    // Keep a complete final turn: its user exceeds the tail budget, while its
    // short answer does not. Only the two large completed turns are summarized.
    within(session.prompt("latest question ".repeat(25)))
        .await
        .unwrap();
    within(session.compact(None)).await.unwrap();
    within(session.prompt("Continue.")).await.unwrap();

    let requests = host.api.requests();
    assert_eq!(
        requests.len(),
        5,
        "one history summary, no split-turn request"
    );
    let messages = requests[4].transcript.messages();
    let summary = messages
        .iter()
        .position(|message| {
            serde_json::to_string(message)
                .unwrap()
                .contains("SUMMARY_SENTINEL")
        })
        .expect("compacted summary");
    let catalogs: Vec<_> = messages
        .iter()
        .enumerate()
        .filter_map(|(index, message)| user_text(message).contains("- probe:").then_some(index))
        .collect();
    assert_eq!(catalogs.len(), 1, "catalog is reannounced exactly once");
    assert!(catalogs[0] > summary, "catalog follows compacted summary");
    assert_eq!(declared(&requests[0]), declared(&requests[4]));
    assert_eq!(
        current_system_prompt(requests[0].transcript.messages()),
        current_system_prompt(messages)
    );
    session.shutdown().await;
}

#[tokio::test]
async fn a_retained_catalog_delta_does_not_hide_compacted_tools() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m", "contextWindow":100_000, "maxTokens":4096}]),
        json!({"compaction":{
            "enabled":false, "reserveTokens":1024, "keepRecentTokens":150, "summaryRequest":"live"
        }}),
        vec![
            ScriptedTurn::Reply(reply_text(&"first answer ".repeat(400))),
            ScriptedTurn::Reply(reply_text(&"second answer ".repeat(400))),
            ScriptedTurn::Reply(reply_text("ok")),
            ScriptedTurn::Reply(reply_text("SUMMARY_SENTINEL: earlier turns answered.")),
            ScriptedTurn::Reply(reply_text("after compaction")),
        ],
    )
    .await;
    let mut opts = options(dir.path());
    opts.host.tools = vec![deferred("a")];
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("First.")).await.unwrap();
    within(session.prompt("Second.")).await.unwrap();
    session
        .set_tools(vec![deferred("a"), deferred("b")])
        .await
        .unwrap();
    // The answer and delta fit the tail budget; this user crosses it, so the
    // whole final turn (including only the b announcement) remains verbatim.
    within(session.prompt("latest question ".repeat(100)))
        .await
        .unwrap();
    within(session.compact(None)).await.unwrap();
    within(session.prompt("Continue.")).await.unwrap();

    let requests = host.api.requests();
    assert_eq!(
        requests.len(),
        5,
        "one history summary, no split-turn request"
    );
    let messages = requests[4].transcript.messages();
    let summary = messages
        .iter()
        .position(|message| user_text(message).contains("SUMMARY_SENTINEL"))
        .expect("compacted summary");
    let a: Vec<_> = messages
        .iter()
        .enumerate()
        .filter_map(|(index, message)| user_text(message).contains("Added:\n- a:").then_some(index))
        .collect();
    let b: Vec<_> = messages
        .iter()
        .enumerate()
        .filter_map(|(index, message)| user_text(message).contains("Added:\n- b:").then_some(index))
        .collect();
    assert_eq!(a.len(), 1, "the compacted tool is reannounced");
    assert_eq!(b.len(), 1, "the retained delta is not repeated");
    assert!(
        summary < b[0] && b[0] < a[0],
        "retained delta precedes reconciliation"
    );
    assert_eq!(declared(&requests[0]), declared(&requests[4]));
    assert_eq!(
        current_system_prompt(requests[0].transcript.messages()),
        current_system_prompt(messages)
    );
    session.shutdown().await;
}

#[tokio::test]
async fn reading_tool_docs_promotes_only_on_native_tool_change_models() {
    for native in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let model = if native {
            json!({"id":"m", "api":"anthropic-messages", "compat":{
                "supportsMidConvoSystemMessages":true, "supportsMidConvoToolChanges":true
            }})
        } else {
            json!({"id":"m"})
        };
        let host = common::host_with(
            dir.path(),
            json!([model]),
            json!({}),
            vec![
                ScriptedTurn::Reply(reply_tool_calls(&[(
                    "docs",
                    "read",
                    json!({"path":"tool://probe"}),
                )])),
                ScriptedTurn::Reply(reply_tool_calls(&[(
                    "invoke",
                    "probe",
                    json!({"value":"birch"}),
                )])),
                ScriptedTurn::Reply(reply_text("done")),
            ],
        )
        .await;
        let mut opts = options(dir.path());
        opts.host.tools = vec![deferred("probe")];
        let session = host.axo.create_session(opts).await.unwrap();
        // Host inspection reads the same docs without promoting the tool.
        let docs = session.schemes().exact("tool://probe").unwrap();
        assert!(
            session
                .schemes()
                .read_text(&docs)
                .await
                .unwrap()
                .contains("Returns the supplied value.")
        );
        let read = tool_info(&session, "read");
        assert_eq!(read.exposure, Exposure::Direct);
        assert!(!read.promoted && read.allowed_in_mode);
        let probe = tool_info(&session, "probe");
        assert_eq!(probe.exposure, Exposure::Deferred);
        assert!(!probe.promoted && probe.allowed_in_mode);
        assert_eq!(probe.summary, "Returns the supplied value.");
        within(session.prompt("Read probe documentation and run it."))
            .await
            .unwrap();

        let requests = host.api.requests();
        assert_eq!(requests.len(), 3);
        assert!(!declared(&requests[0]).iter().any(|name| name == "probe"));
        assert!(successful_result(&requests[1], "docs").contains("Returns the supplied value."));
        let updates: Vec<_> = requests[1]
            .transcript
            .iter()
            .skip(1)
            .filter_map(|message| match message {
                Message::System(system) => Some(system),
                _ => None,
            })
            .collect();
        if native {
            assert!(
                updates
                    .iter()
                    .any(|system| system.tools_added.iter().any(|tool| tool.name == "probe"))
            );
            assert!(declared(&requests[1]).iter().any(|name| name == "probe"));
        } else {
            assert!(
                updates.is_empty(),
                "default model must not receive a promotion system message"
            );
            for request in &requests {
                assert_eq!(declared(request), declared(&requests[0]));
                assert_eq!(
                    current_system_prompt(request.transcript.messages()),
                    current_system_prompt(requests[0].transcript.messages())
                );
            }
        }
        assert!(successful_result(&requests[2], "invoke").contains("probe executed: birch"));
        let probe = tool_info(&session, "probe");
        assert_eq!(probe.exposure, Exposure::Deferred);
        assert_eq!(
            probe.promoted, native,
            "only the model's read promotes, and only on native tool-change models"
        );
        session.shutdown().await;
    }
}

#[tokio::test]
async fn hidden_tools_stay_unannounced_grouped_unpromoted_and_wildcard_gated() {
    let dir = tempfile::tempdir().unwrap();
    let model = json!({"id":"m", "api":"anthropic-messages", "compat":{
        "supportsMidConvoSystemMessages":true, "supportsMidConvoToolChanges":true
    }});
    let host = common::host_with(
        dir.path(),
        json!([model]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "list_group",
                "read",
                json!({ "path": "tool://github/" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "read_doc",
                "read",
                json!({ "path": "tool://mcp__github__list_issues" }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "run_hidden",
                "call",
                json!({
                    "tool": "mcp__github__list_issues",
                    "args": { "value": "open" }
                }),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;
    let factory: ToolFactory = Arc::new(|_: &Arc<SessionTools>| -> Arc<dyn Tool> {
        Arc::new(Probe("mcp__github__list_issues"))
    });
    let mut opts = options(dir.path());
    opts.host.tools = vec![
        HostTool::hidden(factory)
            .with_group("github")
            .with_origin("mcp:github"),
        deferred("visible_deferred"),
    ];
    let session = host.axo.create_session(opts).await.unwrap();

    let info = tool_info(&session, "mcp__github__list_issues");
    assert_eq!(info.exposure, Exposure::Hidden);
    assert_eq!(info.group.as_deref(), Some("github"));
    assert!(!info.promoted);

    // `tool://` lists group summary rather than individual hidden tools.
    let index = session
        .schemes()
        .read_text(&axo::SchemeUrl {
            scheme: "tool".into(),
            path: String::new(),
        })
        .await
        .unwrap();
    assert!(index.contains("group github/ (1 tools)"));
    assert!(!index.contains("mcp__github__list_issues"));
    assert!(index.contains("visible_deferred"));

    within(session.prompt("Inspect and call the github tool."))
        .await
        .unwrap();

    let requests = host.api.requests();
    assert_eq!(requests.len(), 4);
    // Hidden tools never appear in TOOL_CATALOG notices or declared tools, even after read.
    for req in &requests {
        assert!(
            !declared(req)
                .iter()
                .any(|n| n == "mcp__github__list_issues")
        );
        let has_hidden_announcement = req.transcript.iter().any(|m| match m {
            Message::User(u) => u.content.iter().any(|b| match b {
                UserBlock::Text { text } => {
                    text.contains("Deferred tools changed")
                        && text.contains("mcp__github__list_issues")
                }
                _ => false,
            }),
            _ => false,
        });
        assert!(!has_hidden_announcement);
    }
    assert!(successful_result(&requests[1], "list_group").contains("mcp__github__list_issues"));
    assert!(successful_result(&requests[2], "read_doc").contains("Returns the supplied value."));
    assert!(
        successful_result(&requests[3], "run_hidden")
            .contains("mcp__github__list_issues executed: open")
    );
    assert!(!tool_info(&session, "mcp__github__list_issues").promoted);

    session.shutdown().await;
}

#[tokio::test]
async fn set_layer_syncs_direct_tools_fingerprints_deferred_and_emits_closed() {
    struct VersionedProbe(&'static str, &'static str);
    #[async_trait]
    impl Tool for VersionedProbe {
        fn name(&self) -> &str {
            self.0
        }
        fn description(&self) -> &str {
            self.1
        }
        fn parameters(&self) -> &Value {
            static P: LazyLock<Value> = LazyLock::new(|| json!({"type": "object"}));
            &P
        }
        async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
            Ok(ToolOutput::default())
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let model = json!({"id":"m", "api":"anthropic-messages", "compat":{
        "supportsMidConvoSystemMessages":true, "supportsMidConvoToolChanges":true
    }});
    let host = common::host_with(
        dir.path(),
        json!([model]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_text("turn 1")),
            ScriptedTurn::Reply(reply_text("turn 2")),
            ScriptedTurn::Reply(reply_text("turn 3")),
        ],
    )
    .await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    assert_eq!(session.cwd(), dir.path().join("work"));

    let mut rx = session.subscribe();
    let layer_v1 = axo::Registrations {
        tools: vec![
            HostTool::direct(Arc::new(|_| Arc::new(VersionedProbe("dyn_direct", "v1")))),
            HostTool::deferred(Arc::new(|_| Arc::new(VersionedProbe("dyn_def", "v1 desc")))),
        ],
        ..Default::default()
    };
    session.set_layer("test", layer_v1.clone()).await.unwrap();
    within(session.prompt("first")).await.unwrap();

    // No-op re-apply of identical layer must not emit ToolsChanged.
    while rx.try_recv().is_ok() {}
    session.set_layer("test", layer_v1).await.unwrap();
    let mut saw_tools_changed = false;
    while let Ok(ev) = rx.try_recv() {
        if matches!(*ev, axo::SessionEvent::ToolsChanged) {
            saw_tools_changed = true;
        }
    }
    assert!(
        !saw_tools_changed,
        "identical layer update must not emit spurious ToolsChanged"
    );

    // Update deferred description (fingerprint changes) and remove dyn_direct.
    let layer_v2 = axo::Registrations {
        tools: vec![HostTool::deferred(Arc::new(|_| {
            Arc::new(VersionedProbe("dyn_def", "v2 desc"))
        }))],
        ..Default::default()
    };
    session.set_layer("test", layer_v2).await.unwrap();
    within(session.prompt("second")).await.unwrap();

    let requests = host.api.requests();
    assert!(declared(&requests[0]).iter().any(|n| n == "dyn_direct"));
    assert!(!declared(&requests[1]).iter().any(|n| n == "dyn_direct"));
    // Verify Updated notice appeared in turn 2.
    let saw_updated = requests[1].transcript.iter().any(|m| match m {
        Message::User(u) => u.content.iter().any(|b| match b {
            UserBlock::Text { text } => {
                text.contains("Updated (re-read tool://<name> before calling):")
                    && text.contains("dyn_def: v2 desc")
            }
            _ => false,
        }),
        _ => false,
    });
    assert!(
        saw_updated,
        "expected Updated notice for fingerprint change"
    );

    // Verify SessionEvent::Closed fires on shutdown.
    while rx.try_recv().is_ok() {}
    session.shutdown().await;
    let mut saw_closed = false;
    while let Ok(ev) = rx.try_recv() {
        if matches!(*ev, axo::SessionEvent::Closed) {
            saw_closed = true;
        }
    }
    assert!(
        saw_closed,
        "Session::shutdown must emit SessionEvent::Closed"
    );
}

#[tokio::test]
async fn layer_update_emits_tools_changed_for_output_schema_and_execution_mode() {
    struct MetaProbe {
        output_schema: Option<Value>,
        execution_mode: axo_agent::ExecutionMode,
    }
    #[async_trait]
    impl Tool for MetaProbe {
        fn name(&self) -> &str {
            "meta_probe"
        }
        fn description(&self) -> &str {
            "Probes tool surface change detection."
        }
        fn parameters(&self) -> &Value {
            static P: LazyLock<Value> = LazyLock::new(|| json!({"type": "object"}));
            &P
        }
        fn top_level_output_schema(&self) -> Option<&Value> {
            self.output_schema.as_ref()
        }
        fn execution_mode(&self) -> axo_agent::ExecutionMode {
            self.execution_mode
        }
        async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
            Ok(ToolOutput::default())
        }
    }

    fn layer(
        output_schema: Option<Value>,
        execution_mode: axo_agent::ExecutionMode,
    ) -> axo::Registrations {
        axo::Registrations {
            tools: vec![HostTool::deferred(Arc::new(move |_| {
                Arc::new(MetaProbe {
                    output_schema: output_schema.clone(),
                    execution_mode,
                })
            }))],
            ..Default::default()
        }
    }

    fn drain_tools_changed(
        rx: &mut tokio::sync::broadcast::Receiver<Arc<axo::SessionEvent>>,
    ) -> bool {
        let mut saw = false;
        while let Ok(ev) = rx.try_recv() {
            if matches!(*ev, axo::SessionEvent::ToolsChanged) {
                saw = true;
            }
        }
        saw
    }

    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ready"))],
    )
    .await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    let mut rx = session.subscribe();

    let v1 = layer(None, axo_agent::ExecutionMode::Parallel);
    session.set_layer("meta", v1.clone()).await.unwrap();
    within(session.prompt("init")).await.unwrap();

    // Identical re-apply must not emit ToolsChanged.
    drain_tools_changed(&mut rx);
    session.set_layer("meta", v1).await.unwrap();
    assert!(
        !drain_tools_changed(&mut rx),
        "identical layer update must not emit ToolsChanged"
    );

    // Updating top_level_output_schema must emit ToolsChanged.
    let v2 = layer(
        Some(json!({"type": "object", "properties": {"ok": {"type": "boolean"}}})),
        axo_agent::ExecutionMode::Parallel,
    );
    session.set_layer("meta", v2.clone()).await.unwrap();
    assert!(
        drain_tools_changed(&mut rx),
        "updating top_level_output_schema must emit ToolsChanged"
    );

    // Identical re-apply of v2 must not emit ToolsChanged.
    session.set_layer("meta", v2).await.unwrap();
    assert!(
        !drain_tools_changed(&mut rx),
        "identical v2 re-apply must not emit ToolsChanged"
    );

    // Updating execution_mode must emit ToolsChanged.
    let v3 = layer(
        Some(json!({"type": "object", "properties": {"ok": {"type": "boolean"}}})),
        axo_agent::ExecutionMode::Sequential,
    );
    session.set_layer("meta", v3).await.unwrap();
    assert!(
        drain_tools_changed(&mut rx),
        "updating execution_mode must emit ToolsChanged"
    );

    session.shutdown().await;
}
