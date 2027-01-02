//! End-to-end offline tests for `crates/axo-acp` against a self-contained pure-Rust fake ACP
//! stdio server (re-executed via `--fake-acp-server`) that speaks ACP v1 JSON-RPC over stdio
//! AND makes real Streamable HTTP `POST /mcp` tool calls back into `LoopbackMcpServer`.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axo::{
    Answer, AnswerValue, Axo, ChangeScope, CompactionReason, ConfigLayer, ConfigSource,
    DriverAnswer, DriverCompleteRequest, DriverInitContext, DriverModel, Entry, EntryId,
    Error as AxoError, ForkOutcome, GuidanceOptions, HostTool, JsonlStore, ModeSpec,
    PendingMidTurn, ProjectAccess, RecoveryPolicy, SessionBackend, SessionDriver,
    SessionDriverFactory, SessionEvent, SessionOptions, SessionTools, SideRequest, SideUpdate,
    StaticEnv, UserConfig,
};
use axo_acp::{
    AcpAdapter, AcpDriverFactory, AcpLaunchSpec, AcpMcpEndpoint, AcpRunBridge, AgentVersionInfo,
    BuiltinToolPolicy, ConversationRole, GenericAcpAdapter, HookBridge,
};
use axo_agent::{
    AgentEvent, AgentMessage, CancelReason, RunOutcome, Tool, ToolContext, ToolError, ToolOutput,
};
use axo_ai::{
    FileCredentialStore, JsonMap, Message, Models, ModelsConfig, ModelsOptions, StopReason,
    ThinkingLevel, UserBlock,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

const FAKE_SERVER_ARG: &str = "--fake-acp-server";
const TEST_TIMEOUT: Duration = Duration::from_secs(20);

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|arg| arg == FAKE_SERVER_ARG) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("fake ACP runtime");
        return runtime.block_on(run_fake_acp_server());
    }
    if args.iter().any(|arg| arg == "--list") {
        if !args.iter().any(|arg| arg == "--ignored") {
            println!("acp_e2e: test");
        }
        return ExitCode::SUCCESS;
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("test runtime");

    runtime.block_on(async {
        test_multi_round_mcp_tools_ledger_changes_and_usage().await;
        println!("acp_e2e: multi_round_mcp_tools_ledger_changes_and_usage ... ok");

        test_permission_policy_fs_and_terminal_callbacks().await;
        println!("acp_e2e: permission_policy_fs_and_terminal_callbacks ... ok");

        test_model_and_thinking_config_switching().await;
        println!("acp_e2e: model_and_thinking_config_switching ... ok");

        test_fork_side_and_resume_with_new_mcp_port().await;
        println!("acp_e2e: fork_side_and_resume_with_new_mcp_port ... ok");

        test_abort_cancel_and_strict_shutdown_order().await;
        println!("acp_e2e: abort_cancel_and_strict_shutdown_order ... ok");

        test_hook_bridge_and_session_cwd_isolation().await;
        println!("acp_e2e: hook_bridge_and_session_cwd_isolation ... ok");

        test_side_model_override_and_error_close().await;
        println!("acp_e2e: side_model_override_and_error_close ... ok");

        test_late_axo_mcp_flip_and_drop_thought_option().await;
        println!("acp_e2e: late_axo_mcp_flip_and_drop_thought_option ... ok");

        test_compaction_seed_retire_and_delete().await;
        println!("acp_e2e: compaction_seed_retire_and_delete ... ok");

        test_mid_transcript_native_fork_and_32602_fallback().await;
        println!("acp_e2e: mid_transcript_native_fork_and_32602_fallback ... ok");

        test_fork_lineage_invalidation_after_compaction().await;
        println!("acp_e2e: fork_lineage_invalidation_after_compaction ... ok");

        test_generic_acp_without_fork_capability_falls_back_to_seeded().await;
        println!("acp_e2e: generic_acp_without_fork_capability_falls_back_to_seeded ... ok");

        test_switch_native_to_acp_writes_single_driver_state_after_compaction().await;
        println!(
            "acp_e2e: switch_native_to_acp_writes_single_driver_state_after_compaction ... ok"
        );

        test_navigate_edit_turns_branch_switch_and_detach().await;
        println!("acp_e2e: navigate_edit_turns_branch_switch_and_detach ... ok");

        test_navigate_fork_32603_fallback_and_fatal_errors().await;
        println!("acp_e2e: navigate_fork_32603_fallback_and_fatal_errors ... ok");

        test_navigate_missing_session_resume_fallback().await;
        println!("acp_e2e: navigate_missing_session_resume_fallback ... ok");

        test_navigate_stop_before_reply_turn1_and_turn2().await;
        println!("acp_e2e: navigate_stop_before_reply_turn1_and_turn2 ... ok");

        test_navigate_resume_preserves_needs_seed().await;
        println!("acp_e2e: navigate_resume_preserves_needs_seed ... ok");

        test_navigate_cross_branch_fork_uses_target_state().await;
        println!("acp_e2e: navigate_cross_branch_fork_uses_target_state ... ok");

        test_navigate_adopt_failure_and_unsettled_cancel_do_not_detach_old_id().await;
        println!(
            "acp_e2e: navigate_adopt_failure_and_unsettled_cancel_do_not_detach_old_id ... ok"
        );

        test_detach_and_continue_ask_and_cancel().await;
        println!("acp_e2e: detach_and_continue_ask_and_cancel ... ok");
    });

    ExitCode::SUCCESS
}

async fn within<F: std::future::Future>(fut: F) -> F::Output {
    tokio::time::timeout(TEST_TIMEOUT, fut)
        .await
        .expect("test operation timed out")
}

struct MinimalConfig {
    user: UserConfig,
}

impl ConfigSource for MinimalConfig {
    fn user(&self) -> Result<UserConfig, AxoError> {
        Ok(self.user.clone())
    }

    fn project(&self, _cwd: &Path) -> Result<ConfigLayer, AxoError> {
        Ok(ConfigLayer::default())
    }
}

fn fake_models() -> Vec<DriverModel> {
    vec![
        DriverModel {
            driver: "fake-acp".into(),
            id: "alpha".into(),
            name: "Alpha Model".into(),
            context_window: Some(128_000),
            thinking_levels: vec![
                ThinkingLevel::Off,
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
            ],
        },
        DriverModel {
            driver: "fake-acp".into(),
            id: "beta".into(),
            name: "Beta Model".into(),
            context_window: Some(256_000),
            thinking_levels: vec![
                ThinkingLevel::Off,
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
            ],
        },
    ]
}

async fn build_test_host_with_adapter(
    dir: &Path,
    adapter: Arc<dyn AcpAdapter>,
) -> (Arc<Axo>, PathBuf) {
    build_test_host_with_factory(dir, Arc::new(AcpDriverFactory::new(adapter)), json!({})).await
}

async fn build_test_host_with_factory(
    dir: &Path,
    factory: Arc<dyn SessionDriverFactory>,
    settings: Value,
) -> (Arc<Axo>, PathBuf) {
    let work = dir.join("work");
    std::fs::create_dir_all(&work).unwrap();

    let models_config = ModelsConfig::parse_jsonc(
        &json!({
            "providers": {
                "test": {
                    "api": "openai-completions",
                    "baseUrl": "http://127.0.0.1:9/v1",
                    "models": [{ "id": "m" }]
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    let models = Arc::new(
        Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            config: models_config,
            extended_context: false,
            credentials: Arc::new(FileCredentialStore::new(dir.join("auth.json"))),
        })
        .await
        .unwrap(),
    );
    let config = Arc::new(MinimalConfig {
        user: UserConfig {
            layer: ConfigLayer {
                origin: "user".into(),
                settings: Some(settings),
                ..Default::default()
            },
            context_files: vec![],
        },
    });

    let axo = Axo::builder(models, Arc::new(JsonlStore::new(dir.join("sessions"))))
        .config(config)
        .cache_dir(dir.join("cache"))
        .driver(factory)
        .unwrap()
        .build();

    (Arc::new(axo), work)
}

fn fake_generic_adapter(state_dir: &Path, extra_env: &[(&str, &str)]) -> GenericAcpAdapter {
    std::fs::create_dir_all(state_dir).unwrap();
    let exe = std::env::current_exe().expect("test exe path");
    let mut env = BTreeMap::from([(
        "FAKE_ACP_STATE_DIR".to_owned(),
        state_dir.to_string_lossy().into_owned(),
    )]);
    for (k, v) in extra_env {
        env.insert((*k).to_owned(), (*v).to_owned());
    }
    GenericAcpAdapter::new("fake-acp", "Fake ACP", exe)
        .with_args(vec![FAKE_SERVER_ARG.to_owned()])
        .with_env(env)
        .with_models(fake_models())
}

async fn assert_seeded_fork(fork: &axo::Fork) {
    assert!(
        matches!(
            fork.outcome,
            ForkOutcome::SeededExcerpt | ForkOutcome::SeededSummarized
        ),
        "expected seeded fallback fork, got {:?}",
        fork.outcome
    );
    let entries = fork.session.attach(None).await.missed;
    assert!(
        entries.iter().any(|seq| matches!(
            &*seq.entry,
            Entry::Compaction {
                reason: Some(CompactionReason::Fork),
                ..
            }
        )),
        "expected CompactionReason::Fork entry in seeded fork journal"
    );
    let history_file = fork
        .session
        .path()
        .with_extension("")
        .join("local")
        .join("fork-history.md");
    assert!(
        history_file.is_file(),
        "expected local/fork-history.md at {}",
        history_file.display()
    );
}

async fn build_test_host(
    dir: &Path,
    state_dir: &Path,
    policy: BuiltinToolPolicy,
) -> (Arc<Axo>, PathBuf) {
    let adapter = fake_generic_adapter(state_dir, &[]).with_builtin_policy(policy);
    build_test_host_with_adapter(dir, Arc::new(adapter)).await
}

fn last_assistant_reply(entries: &[axo::SeqEntry]) -> String {
    axo::project(entries, None)
        .messages
        .iter()
        .rev()
        .find_map(|m| match m {
            AgentMessage::Llm(Message::Assistant(a)) => Some(a.text()),
            _ => None,
        })
        .expect("assistant reply")
}

fn session_opts(work: &Path, model: Option<&str>) -> SessionOptions {
    SessionOptions {
        cwd: work.to_path_buf(),
        backend: None,
        model: model.map(str::to_owned),
        project_access: Some(ProjectAccess::Trust),
        exec_env: Some(Arc::new(StaticEnv::host())),
        ..Default::default()
    }
}

// ============================================================================
// End-to-End Tests
// ============================================================================

async fn test_multi_round_mcp_tools_ledger_changes_and_usage() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let (axo, work) = build_test_host(dir.path(), &state_dir, BuiltinToolPolicy::BlockAll).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    assert_eq!(
        session.backend(),
        SessionBackend::Driver {
            driver: "fake-acp".into()
        }
    );

    let mut events = session.subscribe();
    let outcome = within(session.prompt("scenario:multi_round"))
        .await
        .unwrap();
    assert_eq!(outcome, RunOutcome::Done);

    // Check file was written via real MCP `write` tool.
    let target = work.join("hello.txt");
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "from-mcp\n");

    // Verify incremental per-round commits, zero duplicate ToolExecutionStart events, and
    // exact 1-to-1 call_id correlation across ToolExecutionStart, Assistant ToolCall,
    // ToolResult, and JobReceipt (whether ACP stdout or loopback HTTP arrived first).
    let mut tool_starts = Vec::new();
    while let Ok(ev) = events.try_recv() {
        if let SessionEvent::Agent(AgentEvent::ToolExecutionStart { call_id, name, .. }) = &*ev {
            tool_starts.push((call_id.clone(), name.clone()));
        }
    }
    let tool_names: Vec<&str> = tool_starts.iter().map(|(_, n)| n.as_str()).collect();
    assert_eq!(
        tool_names,
        vec!["write", "read", "bash", "wait"],
        "axo-mcp calls must emit ToolExecutionStart exactly once per call: {tool_starts:?}"
    );

    let attached = session.attach(None).await;
    let msgs = axo::project(&attached.missed, None).messages;

    // Verify all 4 rounds committed incrementally with strict Assistant -> ToolResult adjacency
    // using the exact correlated call_ids emitted in ToolExecutionStart.
    for (id, name) in &tool_starts {
        let pos = msgs
            .iter()
            .position(|m| {
                matches!(
                    m,
                    AgentMessage::Llm(Message::Assistant(a))
                        if a.tool_calls().any(|c| c.id == *id && c.name == *name)
                )
            })
            .unwrap_or_else(|| panic!("missing Assistant ToolCall {id}/{name}"));
        match &msgs[pos + 1] {
            AgentMessage::Llm(Message::ToolResult(r)) => {
                assert_eq!(r.tool_call_id, *id);
                assert_eq!(r.tool_name, *name);
                assert!(!r.is_error, "tool {name} errored: {:?}", r.content);
                if name == "write" || name == "read" || name == "bash" {
                    assert!(
                        r.details.is_some(),
                        "commit_round must preserve tool details for {name}"
                    );
                }
            }
            other => panic!("expected ToolResult right after {id}, got {other:?}"),
        }
    }

    // Verify final reply text contains the background job output from `wait`!
    let last_text = msgs
        .iter()
        .rev()
        .find_map(|m| match m {
            AgentMessage::Llm(Message::Assistant(a)) if a.stop_reason == StopReason::Stop => {
                Some(a.text())
            }
            _ => None,
        })
        .expect("final assistant message");
    assert!(
        last_text.contains("bg-done"),
        "final reply must include wait output: {last_text}"
    );

    // Verify JobReceipt was settled with the exact correlated call_id for bash(async) -> bg_1.
    let bash_call_id = &tool_starts[2].0;
    assert!(attached.missed.iter().any(|seq| matches!(
        &*seq.entry,
        Entry::JobReceipt { call_id, admitted_jobs, .. }
            if call_id == bash_call_id && admitted_jobs.iter().any(|j| j == "bg_1")
    )));

    // Verify collect_changes sees the MCP-written file through FileRecord/details.files!
    let changes = within(session.collect_changes(ChangeScope::Session))
        .await
        .unwrap();
    assert!(
        changes
            .changes
            .iter()
            .any(|f| f.change.path.ends_with("hello.txt")),
        "collect_changes missed MCP-written hello.txt: {:?}",
        changes.changes
    );

    // Verify FileLedger freshness: another write replacing hello.txt via call_tool works cleanly.
    let replace = within(
        session.call_tool(
            "write",
            json!({"path": target.to_string_lossy(), "content": "replaced\n"})
                .as_object()
                .cloned()
                .unwrap(),
            CancellationToken::new(),
        ),
    )
    .await
    .unwrap();
    assert!(
        !replace.is_error,
        "FileLedger should know hello.txt: {replace:?}"
    );

    // Verify Usage and ContextUsage and SessionInfo title.
    let ctx = attached.live.context.expect("context usage reported");
    assert_eq!(ctx.tokens, 4200);
    assert_eq!(ctx.window, 128_000);
    assert!(attached.missed.iter().any(|seq| matches!(
        &*seq.entry,
        Entry::SessionInfo { name: Some(name), .. } if name == "Multi-round Demo"
    )));
    let usage = axo::project(&attached.missed, None)
        .messages
        .iter()
        .filter_map(|m| match m {
            AgentMessage::Llm(Message::Assistant(a)) => Some(&a.usage),
            _ => None,
        })
        .fold(axo_ai::Usage::default(), |mut acc, u| {
            acc += u;
            acc
        });
    assert_eq!(usage.input, 100);
    assert_eq!(usage.output, 50);
    assert_eq!(usage.total_tokens, 150);

    within(session.shutdown()).await;
}

async fn test_permission_policy_fs_and_terminal_callbacks() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let (axo, work) = build_test_host(dir.path(), &state_dir, BuiltinToolPolicy::BlockAll).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();

    let outcome = within(session.prompt("scenario:permissions_and_fs"))
        .await
        .unwrap();
    assert_eq!(outcome, RunOutcome::Done);

    let attached = session.attach(None).await;
    let reply = last_assistant_reply(&attached.missed);

    assert!(reply.contains("mcp_perm=allow_once"), "reply: {reply}");
    assert!(reply.contains("builtin_perm=reject_once"), "reply: {reply}");
    assert!(reply.contains("fs_line2=second-line\n"), "reply: {reply}");
    assert!(reply.contains("term_exit=0"), "reply: {reply}");
    assert!(reply.contains("term_out=term-hello"), "reply: {reply}");
    assert_eq!(
        std::fs::read_to_string(work.join("cb.txt")).unwrap(),
        "first-line\nsecond-line\nthird-line\n"
    );

    within(session.shutdown()).await;
}

async fn test_model_and_thinking_config_switching() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let (axo, work) = build_test_host(dir.path(), &state_dir, BuiltinToolPolicy::BlockAll).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    assert_eq!(session.model().unwrap().id(), "alpha");

    within(session.select_model("fake-acp/beta:high"))
        .await
        .unwrap();
    assert_eq!(session.model().unwrap().id(), "beta");
    assert_eq!(session.thinking(), Some(ThinkingLevel::High));

    within(session.set_thinking(ThinkingLevel::Medium))
        .await
        .unwrap();
    assert_eq!(session.thinking(), Some(ThinkingLevel::Medium));

    let outcome = within(session.prompt("scenario:echo_config"))
        .await
        .unwrap();
    assert_eq!(outcome, RunOutcome::Done);

    let attached = session.attach(None).await;
    let reply = last_assistant_reply(&attached.missed);
    assert!(reply.contains("model=beta"), "reply: {reply}");
    assert!(reply.contains("thought=medium"), "reply: {reply}");

    within(session.shutdown()).await;
}

async fn test_fork_side_and_resume_with_new_mcp_port() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let (axo, work) = build_test_host(dir.path(), &state_dir, BuiltinToolPolicy::BlockAll).await;

    std::fs::write(work.join("seed.txt"), "seed-content\n").unwrap();

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/beta:high"))))
        .await
        .unwrap();
    assert_eq!(session.model().unwrap().id(), "beta");
    assert_eq!(session.thinking(), Some(ThinkingLevel::High));

    let outcome = within(session.prompt("scenario:echo_config"))
        .await
        .unwrap();
    assert_eq!(outcome, RunOutcome::Done);

    // 1. side() streams chunks via session/fork -> prompt -> close and ignores SessionInfoUpdate.
    let mut events = session.subscribe();
    let side = within(session.side(SideRequest {
        prompt: "scenario:side".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(side.text, "side-chunk-1 side-chunk-2");
    let mut deltas = Vec::new();
    while let Ok(ev) = events.try_recv() {
        if let SessionEvent::Side {
            update: SideUpdate::Delta { text },
            ..
        } = &*ev
        {
            deltas.push(text.clone());
        }
    }
    assert_eq!(deltas, vec!["side-chunk-1 ", "side-chunk-2"]);
    let after_side = session.attach(None).await.missed;
    assert!(
        !after_side.iter().any(|seq| matches!(
            &*seq.entry,
            Entry::SessionInfo { name: Some(n), .. } if n.contains("SHOULD NOT OVERWRITE")
        )),
        "side() must ignore SessionInfoUpdate from side fork"
    );

    // 2. fork_leaf calls session/fork and produces a live forked Session with its own ACP session id.
    let leaf_id = EntryId(after_side.last().unwrap().entry.id().unwrap().to_owned());
    let forked = within(session.fork(&leaf_id)).await.unwrap().session;
    let fork_outcome = within(forked.prompt("scenario:echo_config")).await.unwrap();
    assert_eq!(fork_outcome, RunOutcome::Done);
    let fork_entries = forked.attach(None).await.missed;
    let fork_reply = last_assistant_reply(&fork_entries);
    assert!(
        fork_reply.contains("session=fork_"),
        "fork reply: {fork_reply}"
    );
    assert!(
        fork_reply.contains("seed-content"),
        "fork MCP failed: {fork_reply}"
    );
    within(forked.shutdown()).await;

    // 3. Shutdown main session, then reopen -> exercises session/resume with a brand-new loopback
    //    MCP port AND re-applying model=beta + thought_level=high!
    let saved_path = session.path().to_path_buf();
    within(session.shutdown()).await;
    drop(session);

    let reopened = within(axo.open_session(
        &saved_path,
        SessionOptions {
            model: None,
            recovery: RecoveryPolicy::Resume,
            ..session_opts(&work, None)
        },
    ))
    .await
    .unwrap();
    let resume_outcome = within(reopened.prompt("scenario:echo_config"))
        .await
        .unwrap();
    assert_eq!(resume_outcome, RunOutcome::Done);
    let resumed_entries = reopened.attach(None).await.missed;
    let resumed_reply = last_assistant_reply(&resumed_entries);
    assert!(
        resumed_reply.contains("resumed=true"),
        "expected session/resume to succeed: {resumed_reply}"
    );
    assert!(
        resumed_reply.contains("model=beta"),
        "resume must re-apply saved model: {resumed_reply}"
    );
    assert!(
        resumed_reply.contains("thought=high"),
        "resume must re-apply saved thinking: {resumed_reply}"
    );
    assert!(
        resumed_reply.contains("seed-content"),
        "resumed session must work with new loopback MCP port: {resumed_reply}"
    );
    within(reopened.shutdown()).await;
    drop(reopened);

    // 4. Delete fake ACP server's remote session store, reopen again -> verifies clean fallback
    //    from failed session/resume to fresh session/new!
    std::fs::remove_dir_all(&state_dir).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();
    let fallback = within(axo.open_session(
        &saved_path,
        SessionOptions {
            model: None,
            recovery: RecoveryPolicy::Resume,
            ..session_opts(&work, None)
        },
    ))
    .await
    .unwrap();
    let fb_outcome = within(fallback.prompt("scenario:echo_config"))
        .await
        .unwrap();
    assert_eq!(fb_outcome, RunOutcome::Done);
    let fb_entries = fallback.attach(None).await.missed;
    let fb_reply = last_assistant_reply(&fb_entries);
    assert!(
        fb_reply.contains("resumed=false"),
        "missing remote session must fall back to fresh session/new: {fb_reply}"
    );
    within(fallback.shutdown()).await;
}

async fn test_abort_cancel_and_strict_shutdown_order() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let (axo, work) = build_test_host(dir.path(), &state_dir, BuiltinToolPolicy::BlockAll).await;

    let session = Arc::new(
        within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
            .await
            .unwrap(),
    );

    let mut events = session.subscribe();
    let prompt_task = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.prompt("scenario:hang_cancel").await }
    });

    // Wait until partial assistant delta arrives before calling abort().
    within(async {
        loop {
            match events.recv().await {
                Ok(ev)
                    if matches!(
                        &*ev,
                        SessionEvent::Agent(AgentEvent::MessageUpdate {
                            event: axo_ai::AssistantEvent::TextDelta { delta, .. }
                        }) if delta.contains("partial before abort")
                    ) =>
                {
                    break;
                }
                Ok(_) => continue,
                Err(_) => panic!("event stream closed before partial delta"),
            }
        }
    })
    .await;

    session.abort();
    let outcome = within(prompt_task).await.unwrap().unwrap();
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));

    let attached = session.attach(None).await;
    let aborted = axo::project(&attached.missed, None)
        .messages
        .into_iter()
        .rev()
        .find_map(|m| match m {
            AgentMessage::Llm(Message::Assistant(a)) => Some(a),
            _ => None,
        })
        .expect("aborted partial assistant message");
    assert_eq!(aborted.stop_reason, StopReason::Aborted);
    assert!(
        aborted.text().contains("partial before abort"),
        "partial text should be flushed: {}",
        aborted.text()
    );

    // Shutdown cleanly: fake ACP server probes loopback MCP right before exiting to prove
    // LoopbackMcpServer stays alive until after the ACP child exits!
    within(session.shutdown()).await;

    let probe = std::fs::read_to_string(state_dir.join("shutdown_probe.txt"))
        .expect("fake ACP server should write shutdown_probe.txt before exit");
    assert_eq!(
        probe.trim(),
        "mcp_alive=200",
        "LoopbackMcpServer must stay alive until ACP subprocess exits (got {probe:?})"
    );
}

struct RecordingHookBridge {
    events: Arc<Mutex<Vec<String>>>,
    main_bridge: Arc<Mutex<Option<Arc<AcpRunBridge>>>>,
}

#[async_trait]
impl HookBridge for RecordingHookBridge {
    fn env(&self) -> BTreeMap<String, String> {
        BTreeMap::from([("FAKE_HOOK_BRIDGE_TOKEN".into(), "bridge-secret".into())])
    }

    fn register_conversation(&self, conversation_id: String, role: ConversationRole) {
        match role {
            ConversationRole::Main(bridge) => {
                *self.main_bridge.lock().unwrap() = Some(bridge);
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("reg_main:{conversation_id}"));
            }
            ConversationRole::Side(side_id) => {
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("reg_side:{conversation_id}:{side_id}"));
            }
        }
    }

    fn unregister_conversation(&self, conversation_id: &str) {
        self.events
            .lock()
            .unwrap()
            .push(format!("unreg:{conversation_id}"));
    }

    async fn shutdown(&self) {
        self.events.lock().unwrap().push("shutdown".into());
    }
}

struct IsolatedCwdAdapter {
    inner: GenericAcpAdapter,
    isolated_cwd: PathBuf,
    bridge: Arc<RecordingHookBridge>,
}

#[async_trait]
impl AcpAdapter for IsolatedCwdAdapter {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn display_name(&self) -> &str {
        self.inner.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.inner.models()
    }

    async fn start_hook_bridge(
        &self,
        _cx: &DriverInitContext,
    ) -> Result<Option<Arc<dyn HookBridge>>, AxoError> {
        Ok(Some(Arc::clone(&self.bridge) as Arc<dyn HookBridge>))
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, AxoError> {
        let mut spec = self.inner.prepare_launch(cx, mcp, hook_env).await?;
        spec.session_cwd = Some(self.isolated_cwd.clone());
        Ok(spec)
    }
}

struct DetachingAdapter {
    inner: GenericAcpAdapter,
    bridge: Arc<RecordingHookBridge>,
    mcp_timeout: Duration,
}

#[async_trait]
impl AcpAdapter for DetachingAdapter {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn display_name(&self) -> &str {
        self.inner.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.inner.models()
    }

    fn mcp_tool_call_timeout(&self) -> Option<Duration> {
        Some(self.mcp_timeout)
    }

    async fn start_hook_bridge(
        &self,
        _cx: &DriverInitContext,
    ) -> Result<Option<Arc<dyn HookBridge>>, AxoError> {
        Ok(Some(Arc::clone(&self.bridge) as Arc<dyn HookBridge>))
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, AxoError> {
        self.inner.prepare_launch(cx, mcp, hook_env).await
    }
}

struct SlowStructuredTool(Value);

#[async_trait]
impl Tool for SlowStructuredTool {
    fn name(&self) -> &str {
        "slow_structured"
    }

    fn description(&self) -> &str {
        "Sleeps past detach_after and returns structured_content with empty content."
    }

    fn parameters(&self) -> &Value {
        &self.0
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        tokio::select! {
            () = tokio::time::sleep(Duration::from_millis(240)) => Ok(ToolOutput {
                content: vec![],
                details: Some(json!({ "source": "real_structured_outcome" })),
                structured_content: Some(json!({ "ok": 42 })),
                is_error: false,
                terminate: false,
                end_run: false,
            }),
            () = cx.cancel.cancelled() => Err(ToolError("cancelled".into())),
        }
    }
}

async fn test_detach_and_continue_ask_and_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    std::fs::create_dir_all(&state_dir).unwrap();

    let events = Arc::new(Mutex::new(Vec::new()));
    let main_bridge = Arc::new(Mutex::new(None));
    let hook_bridge = Arc::new(RecordingHookBridge {
        events: Arc::clone(&events),
        main_bridge: Arc::clone(&main_bridge),
    });

    let exe = std::env::current_exe().expect("test exe path");
    let inner = GenericAcpAdapter::new("detach-acp", "Detaching ACP", exe)
        .with_args(vec![FAKE_SERVER_ARG.to_owned()])
        .with_env(BTreeMap::from([(
            "FAKE_ACP_STATE_DIR".into(),
            state_dir.to_string_lossy().into_owned(),
        )]))
        .with_models(vec![DriverModel {
            driver: "detach-acp".into(),
            id: "alpha".into(),
            name: "Alpha".into(),
            context_window: Some(128_000),
            thinking_levels: vec![ThinkingLevel::Off, ThinkingLevel::Low],
        }]);
    let adapter = Arc::new(DetachingAdapter {
        inner,
        bridge: Arc::clone(&hook_bridge),
        mcp_timeout: Duration::from_millis(120),
    });

    let (axo, work) = build_test_host_with_adapter(dir.path(), adapter).await;
    let mut opts = session_opts(&work, Some("detach-acp/alpha"));
    opts.ask_enabled = true;
    opts.host
        .tools
        .push(HostTool::direct(Arc::new(|_: &Arc<SessionTools>| {
            Arc::new(SlowStructuredTool(
                json!({ "type": "object", "properties": {} }),
            ))
        })));
    let session = Arc::new(within(axo.create_session(opts)).await.unwrap());
    let mut rx = session.attach(None).await.events;
    let bridge = main_bridge
        .lock()
        .unwrap()
        .clone()
        .expect("main AcpRunBridge registered");

    // 1. Slow `ask` detaches at ~90ms (before fake ACP's 200ms MCP timeout), stays pending past
    //    250ms, triggers `request_continuation`, then resumes Wave 1 once answered and commits the
    //    real answer to the journal.
    let run_answer = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.prompt("scenario:detach_ask").await }
    });
    let call_id = within(async {
        loop {
            if let SessionEvent::QuestionPending { call_id, blocks } = &*rx.recv().await.unwrap() {
                let axo::AskBlock::Choice(choice) = &blocks[0] else {
                    panic!("expected choice block");
                };
                assert_eq!(choice.options[0].value, "Alpha");
                assert_eq!(choice.options[1].value, "Beta");
                break call_id.clone();
            }
        }
    })
    .await;

    // Wait until the fake ACP server has received the detach placeholder (simulating the
    // PreInvocation hook boundary before Wave 0 returns), then verify `request_continuation`
    // latches true while `ask` is detached before releasing Wave 0.
    let detached_flag = state_dir.join("ask_detached");
    let release_flag = state_dir.join("release_wave_0");
    within(async {
        while !detached_flag.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(
        bridge.request_continuation(&PendingMidTurn::default()),
        "request_continuation must return true when detached"
    );
    std::fs::write(&release_flag, "").unwrap();

    // Wait past the fake harness's 200ms MCP timeout: card must still be pending and no
    // QuestionResolved / ToolExecutionEnd should have fired prematurely.
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(session.attach(None).await.live.pending_questions.len(), 1);
    while let Ok(ev) = rx.try_recv() {
        assert!(
            !matches!(&*ev, SessionEvent::QuestionResolved { .. }),
            "ask resolved prematurely while detached"
        );
        assert!(
            !matches!(
                &*ev,
                SessionEvent::Agent(AgentEvent::ToolExecutionEnd { name, .. })
                if name == "ask"
            ),
            "ask ToolExecutionEnd emitted prematurely while detached"
        );
    }

    session
        .answer(
            &call_id,
            vec![Answer {
                id: "pick".into(),
                value: Some(AnswerValue::Text("Beta".into())),
                other: None,
                note: None,
            }],
        )
        .unwrap();

    within(async {
        loop {
            if let SessionEvent::QuestionResolved { call_id: resolved } = &*rx.recv().await.unwrap()
                && *resolved == call_id
            {
                break;
            }
        }
    })
    .await;
    assert_eq!(within(run_answer).await.unwrap().unwrap(), RunOutcome::Done);

    let snapshot = session.attach(None).await;
    let ask_result = snapshot
        .missed
        .iter()
        .find_map(|entry| match &*entry.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(res)),
                ..
            } if res.tool_name == "ask" => Some(res),
            _ => None,
        })
        .expect("ask ToolResult committed to journal");
    let ask_result_text: String = ask_result
        .content
        .iter()
        .filter_map(UserBlock::as_text)
        .collect();
    assert!(
        ask_result_text.contains("\"Beta\""),
        "expected real ask answer in journal, got: {ask_result_text}"
    );
    assert!(
        !ask_result_text.contains("is still in progress"),
        "detach placeholder leaked into journal: {ask_result_text}"
    );
    assert!(!ask_result.is_error);

    let final_reply = snapshot
        .missed
        .iter()
        .rev()
        .find_map(|entry| match &*entry.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::Assistant(msg)),
                ..
            } => Some(msg.text()),
            _ => None,
        })
        .expect("final assistant reply");
    assert!(
        final_reply.contains("continued:Beta"),
        "expected continuation reply with Beta, got: {final_reply}"
    );

    // 2. Late-correlated detached tool returning structured-only output preserves late correlation
    //    into the journal (real details, no placeholder) and delivers structured_content JSON in
    //    the Wave 1 continuation.
    let run_structured = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.prompt("scenario:detach_late_structured").await }
    });
    within(async {
        loop {
            if matches!(
                &*rx.recv().await.unwrap(),
                SessionEvent::Agent(AgentEvent::ToolExecutionStart { name, .. })
                if name == "slow_structured"
            ) {
                break;
            }
        }
    })
    .await;
    // Enqueue PreToolUse *after* MCP resolve has already placed a minted call_<uuid> into
    // `unmatched_mcp`, forcing `try_late_correlate` on `complete_tool_call_locked`.
    bridge.enqueue_pre_tool_use(
        "tc_late_detach".into(),
        "slow_structured".into(),
        JsonMap::new(),
    );
    assert_eq!(
        within(run_structured).await.unwrap().unwrap(),
        RunOutcome::Done
    );

    let snapshot = session.attach(None).await;
    let structured_result = snapshot
        .missed
        .iter()
        .find_map(|entry| match &*entry.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(res)),
                ..
            } if res.tool_name == "slow_structured" => Some(res),
            _ => None,
        })
        .expect("slow_structured ToolResult committed to journal");
    assert_eq!(
        structured_result.details,
        Some(json!({ "source": "real_structured_outcome" })),
        "late-correlated detached tool must commit real DriverToolOutcome, not placeholder"
    );
    let structured_reply = snapshot
        .missed
        .iter()
        .rev()
        .find_map(|entry| match &*entry.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::Assistant(msg)),
                ..
            } => Some(msg.text()),
            _ => None,
        })
        .expect("structured continuation reply");
    assert!(
        structured_reply.contains("continued:ok42"),
        "expected structured_content JSON in continuation, got: {structured_reply}"
    );

    // 3. Cancelling while a detached `ask` is waiting cleanly resolves the pending question and
    //    aborts the run without hanging.
    let _ = std::fs::remove_file(&detached_flag);
    let _ = std::fs::remove_file(&release_flag);
    let run_cancel = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.prompt("scenario:detach_ask").await }
    });
    let cancel_call_id = within(async {
        loop {
            if let SessionEvent::QuestionPending { call_id, .. } = &*rx.recv().await.unwrap() {
                break call_id.clone();
            }
        }
    })
    .await;
    within(async {
        while !detached_flag.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(bridge.request_continuation(&PendingMidTurn::default()));
    std::fs::write(&release_flag, "").unwrap();
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(session.attach(None).await.live.pending_questions.len(), 1);

    session.abort();
    within(async {
        loop {
            if let SessionEvent::QuestionResolved { call_id: resolved } = &*rx.recv().await.unwrap()
                && *resolved == cancel_call_id
            {
                break;
            }
        }
    })
    .await;
    assert_eq!(
        within(run_cancel).await.unwrap().unwrap(),
        RunOutcome::Aborted(CancelReason::User)
    );
    assert!(session.attach(None).await.live.pending_questions.is_empty());

    within(session.shutdown()).await;
}

async fn test_hook_bridge_and_session_cwd_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let isolated = dir.path().join("isolated-empty");
    std::fs::create_dir_all(&isolated).unwrap();
    std::fs::create_dir_all(&state_dir).unwrap();

    let events = Arc::new(Mutex::new(Vec::new()));
    let main_bridge = Arc::new(Mutex::new(None));
    let hook_bridge = Arc::new(RecordingHookBridge {
        events: Arc::clone(&events),
        main_bridge: Arc::clone(&main_bridge),
    });

    let exe = std::env::current_exe().expect("test exe path");
    let inner = GenericAcpAdapter::new("iso-acp", "Isolated ACP", exe)
        .with_args(vec![FAKE_SERVER_ARG.to_owned()])
        .with_env(BTreeMap::from([(
            "FAKE_ACP_STATE_DIR".to_owned(),
            state_dir.to_string_lossy().into_owned(),
        )]))
        .with_models(vec![DriverModel {
            driver: "iso-acp".into(),
            id: "alpha".into(),
            name: "Alpha".into(),
            context_window: Some(128_000),
            thinking_levels: vec![ThinkingLevel::Off, ThinkingLevel::Low],
        }]);
    let adapter = Arc::new(IsolatedCwdAdapter {
        inner,
        isolated_cwd: isolated.clone(),
        bridge: Arc::clone(&hook_bridge),
    });

    let (axo, work) = build_test_host_with_adapter(dir.path(), adapter).await;

    let mut opts = session_opts(&work, Some("iso-acp/alpha"));
    opts.host.definitions.modes.push(ModeSpec {
        name: "plan".into(),
        description: "Plan".into(),
        body: "Plan carefully.".into(),
        ..Default::default()
    });
    let session = within(axo.create_session(opts)).await.unwrap();
    assert!(
        session.capabilities().can_steer_mid_turn,
        "hook bridge enables mid-turn steering capability"
    );

    let bridge = main_bridge
        .lock()
        .unwrap()
        .clone()
        .expect("main conversation registered on HookBridge");
    assert!(!bridge.tool_catalog().is_empty());
    assert!(
        bridge
            .guidance(GuidanceOptions::default())
            .render()
            .contains(&*work.to_string_lossy())
    );

    // Mode switch marks setup dirty via SessionDriver::notify_setup_changed.
    assert!(!bridge.take_setup_dirty());
    within(session.set_mode(Some("plan"))).await.unwrap();
    assert!(bridge.take_setup_dirty());
    assert!(!bridge.take_setup_dirty());

    // PreToolUse FIFO CallIdResolver returns exact enqueued toolCallId deterministically.
    let expected_args = json!({ "path": "demo.txt" }).as_object().cloned().unwrap();
    bridge.enqueue_pre_tool_use(
        "pre_hook_tc_99".into(),
        "read".into(),
        expected_args.clone(),
    );
    assert_eq!(
        bridge.call_id_resolver().resolve("read", &expected_args),
        Some("pre_hook_tc_99".to_owned())
    );

    // Verify ACP session received `isolated_cwd` and `FAKE_HOOK_BRIDGE_TOKEN` env var.
    let outcome = within(session.prompt("scenario:echo_env_cwd"))
        .await
        .unwrap();
    assert_eq!(outcome, RunOutcome::Done);
    let entries = session.attach(None).await.missed;
    let reply = last_assistant_reply(&entries);
    assert!(
        reply.contains(&format!("cwd={}", isolated.display())),
        "expected isolated session_cwd, got: {reply}"
    );
    assert!(
        reply.contains("hook_token=bridge-secret"),
        "expected hook bridge env var, got: {reply}"
    );

    // Side fork registers as ConversationRole::Side and unregisters cleanly.
    let side = within(session.side(SideRequest {
        prompt: "scenario:side".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(side.text, "side-chunk-1 side-chunk-2");

    within(session.shutdown()).await;

    let log = events.lock().unwrap().clone();
    assert!(log.iter().any(|e| e.starts_with("reg_main:")), "{log:?}");
    assert!(
        log.iter().any(|e| e.starts_with("reg_side:fork_")),
        "{log:?}"
    );
    assert!(log.iter().any(|e| e.starts_with("unreg:fork_")), "{log:?}");
    assert!(log.iter().any(|e| e.starts_with("unreg:sess_")), "{log:?}");
    assert_eq!(log.last().map(String::as_str), Some("shutdown"), "{log:?}");
}

async fn test_side_model_override_and_error_close() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let (axo, work) = build_test_host(dir.path(), &state_dir, BuiltinToolPolicy::BlockAll).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/beta:high"))))
        .await
        .unwrap();
    assert_eq!(session.model().unwrap().id(), "beta");
    assert_eq!(session.thinking(), Some(ThinkingLevel::High));

    // 1. Side question overrides both model and thinking on the forked session without mutating
    //    the parent session's active selection or config snapshot.
    let side = within(session.side(SideRequest {
        prompt: "scenario:side_echo_config".into(),
        model: Some("fake-acp/alpha:low".into()),
        ..Default::default()
    }))
    .await
    .unwrap();
    assert!(
        side.text.contains("model=alpha thought=low"),
        "expected side fork to switch to alpha/low, got: {}",
        side.text
    );
    assert_eq!(session.model().unwrap().id(), "beta");
    assert_eq!(session.thinking(), Some(ThinkingLevel::High));

    let entries = session.attach(None).await.missed;
    let recorded_side_model = entries.iter().rev().find_map(|seq| match &*seq.entry {
        Entry::Side { model, .. } => Some(model.clone()),
        _ => None,
    });
    assert_eq!(
        recorded_side_model.as_deref(),
        Some("alpha"),
        "Entry::Side.model should record the answering driver model id"
    );

    // 2. Confirm parent ACP session still reports beta/high.
    let outcome = within(session.prompt("scenario:echo_config"))
        .await
        .unwrap();
    assert_eq!(outcome, RunOutcome::Done);
    let reply = last_assistant_reply(&session.attach(None).await.missed);
    assert!(reply.contains("model=beta"), "reply: {reply}");
    assert!(reply.contains("thought=high"), "reply: {reply}");

    // 3. Error on side prompt still closes the forked session via session/close.
    let err = within(session.side(SideRequest {
        prompt: "scenario:side_error".into(),
        ..Default::default()
    }))
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("synthetic side failure"),
        "unexpected error: {err}"
    );
    let closed_log = std::fs::read_to_string(state_dir.join("closed_sessions.log")).unwrap();
    let closed_count = closed_log
        .lines()
        .filter(|l| l.starts_with("fork_"))
        .count();
    assert_eq!(
        closed_count, 2,
        "expected both succeeded and errored side forks to call session/close: {closed_log:?}"
    );

    within(session.shutdown()).await;
}

async fn test_late_axo_mcp_flip_and_drop_thought_option() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let (axo, work) = build_test_host(dir.path(), &state_dir, BuiltinToolPolicy::BlockAll).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha:low"))))
        .await
        .unwrap();
    assert!(!session.available_thinking().is_empty());

    let mut events = session.subscribe();
    let outcome = within(session.prompt("scenario:late_axo_flip"))
        .await
        .unwrap();
    assert_eq!(outcome, RunOutcome::Done);
    assert_eq!(
        std::fs::read_to_string(work.join("late.txt")).unwrap(),
        "late-ok\n"
    );

    // Ensure the write call emitted ToolExecutionStart exactly once (no duplicate after flip).
    let mut write_starts = 0usize;
    while let Ok(ev) = events.try_recv() {
        if let SessionEvent::Agent(AgentEvent::ToolExecutionStart { name, .. }) = &*ev
            && name == "write"
        {
            write_starts += 1;
        }
    }
    assert_eq!(
        write_starts, 1,
        "late is_axo_mcp flip must not duplicate ToolExecutionStart for write"
    );

    // Verify ConfigOptionUpdate omitting thought_level clears available_thinking().
    let outcome = within(session.prompt("scenario:drop_thought_option"))
        .await
        .unwrap();
    assert_eq!(outcome, RunOutcome::Done);
    assert!(
        session.available_thinking().is_empty(),
        "omitting thought_level in ConfigOptionUpdate must clear available_thinking"
    );

    within(session.shutdown()).await;
}

const SEED_MARKER: &str = "SEED-SUMMARY-MARKER";

/// `GenericAcpAdapter` plus manual compaction and a record of discarded conversations.
struct CompactingAdapter {
    inner: GenericAcpAdapter,
    discarded: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl AcpAdapter for CompactingAdapter {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn display_name(&self) -> &str {
        self.inner.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.inner.models()
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, AxoError> {
        self.inner.prepare_launch(cx, mcp, hook_env).await
    }

    fn supports_compaction(&self) -> bool {
        true
    }

    async fn discard_session(&self, external_session_id: &str) -> Result<(), AxoError> {
        self.discarded
            .lock()
            .unwrap()
            .push(external_session_id.to_owned());
        Ok(())
    }
}

/// `AcpDriverFactory` whose one-shot completion (the compaction summariser) is canned.
struct SummarizingFactory {
    inner: AcpDriverFactory,
}

#[async_trait]
impl SessionDriverFactory for SummarizingFactory {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn display_name(&self) -> &str {
        self.inner.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.inner.models()
    }

    async fn create(&self, cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, AxoError> {
        self.inner.create(cx).await
    }

    async fn resume(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, AxoError> {
        self.inner.resume(cx, saved_state).await
    }

    async fn complete(
        &self,
        _req: DriverCompleteRequest,
        _on_delta: Arc<dyn Fn(String) + Send + Sync>,
        _cancel: CancellationToken,
    ) -> Result<DriverAnswer, AxoError> {
        Ok(DriverAnswer {
            text: SEED_MARKER.into(),
            usage: Default::default(),
            model_id: None,
        })
    }

    async fn delete_session(&self, saved_state: Value) -> Result<(), AxoError> {
        self.inner.delete_session(saved_state).await
    }
}

/// `(session, text)` of every `session/prompt` the fake agent received, in order.
fn prompt_log(state_dir: &Path) -> Vec<(String, String)> {
    std::fs::read_to_string(state_dir.join("prompts.log"))
        .unwrap_or_default()
        .lines()
        .map(|line| {
            let v: Value = serde_json::from_str(line).unwrap();
            (
                v["session"].as_str().unwrap().to_owned(),
                v["text"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn closed_log(state_dir: &Path) -> Vec<String> {
    std::fs::read_to_string(state_dir.join("closed_sessions.log"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn journaled_user_text(entries: &[axo::SeqEntry]) -> String {
    entries
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::User(user)),
                ..
            } => Some(user.content.iter().filter_map(|b| match b {
                UserBlock::Text { text } => Some(text.clone()),
                UserBlock::Image { .. } => None,
            })),
            _ => None,
        })
        .flatten()
        .collect::<Vec<_>>()
        .join("\n")
}

/// Compaction retires the old conversation and seeds the new one exactly once; a rejected
/// `session/set_config_option` on the replacement retires the replacement; `delete_session`
/// reaches `discard_session`; a plain `GenericAcpAdapter` reopening a compacted journal into a
/// fresh conversation seeds its first prompt.
async fn test_compaction_seed_retire_and_delete() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let generic = fake_generic_adapter(&state_dir, &[]);
    let discarded = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(CompactingAdapter {
        inner: generic.clone(),
        discarded: Arc::clone(&discarded),
    });
    let factory = Arc::new(SummarizingFactory {
        inner: AcpDriverFactory::new(Arc::clone(&adapter) as Arc<dyn AcpAdapter>),
    });
    let (axo, work) = build_test_host_with_factory(
        dir.path(),
        factory,
        json!({ "compaction": { "keepRecentTokens": 1 } }),
    )
    .await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    let filler = "filler ".repeat(2000);
    within(session.prompt(filler.as_str())).await.unwrap();
    within(session.prompt("second")).await.unwrap();

    // 1. Compaction swaps sess_1 for sess_2 and retires sess_1 through close + discard.
    within(session.compact(None)).await.unwrap();
    assert_eq!(discarded.lock().unwrap().as_slice(), ["sess_1"]);
    assert!(closed_log(&state_dir).contains(&"sess_1".to_owned()));

    // 2. The first prompt of sess_2 carries the compacted context, the next does not, and the
    //    seed never becomes journaled user text.
    within(session.prompt("after-one")).await.unwrap();
    within(session.prompt("after-two")).await.unwrap();
    let log = prompt_log(&state_dir);
    let sess_2: Vec<&String> = log
        .iter()
        .filter(|(sid, _)| sid == "sess_2")
        .map(|(_, text)| text)
        .collect();
    assert_eq!(sess_2.len(), 2, "{log:?}");
    assert!(sess_2[0].contains(SEED_MARKER) && sess_2[0].contains("after-one"));
    assert!(!sess_2[1].contains(SEED_MARKER), "seed sent twice: {log:?}");
    let user_text = journaled_user_text(&session.attach(None).await.missed);
    assert!(user_text.contains("after-one"));
    assert!(
        !user_text.contains(SEED_MARKER),
        "seed journaled: {user_text}"
    );

    // 3. A replacement whose `session/set_config_option` fails is retired; sess_2 stays live.
    within(session.prompt(filler.as_str())).await.unwrap();
    within(session.prompt("third")).await.unwrap();
    std::fs::write(state_dir.join("reject_config"), "").unwrap();
    let err = within(session.compact(None)).await.unwrap_err();
    assert!(
        err.to_string().contains("synthetic config rejection"),
        "{err}"
    );
    assert_eq!(discarded.lock().unwrap().as_slice(), ["sess_1", "sess_3"]);
    assert!(closed_log(&state_dir).contains(&"sess_3".to_owned()));
    std::fs::remove_file(state_dir.join("reject_config")).unwrap();
    within(session.prompt("still-here")).await.unwrap();
    let (last_sid, _) = prompt_log(&state_dir).pop().unwrap();
    assert_eq!(last_sid, "sess_2");

    // 4. Deleting an axo session discards its external conversation by saved id.
    let plain_factory = AcpDriverFactory::new(Arc::clone(&adapter) as Arc<dyn AcpAdapter>);
    within(plain_factory.delete_session(json!({ "acpSessionId": "sess_gone" })))
        .await
        .unwrap();
    assert_eq!(discarded.lock().unwrap().last().unwrap(), "sess_gone");

    // 5. A plain GenericAcpAdapter reopening the compacted journal into a fresh conversation
    //    (resume fails: the agent lost sess_2) seeds that conversation's first prompt once.
    let path = session.path().to_path_buf();
    within(session.shutdown()).await;
    drop(session);
    drop(axo);
    std::fs::remove_file(state_dir.join("sess_sess_2.txt")).unwrap();
    let (generic_axo, _) = build_test_host_with_adapter(dir.path(), Arc::new(generic)).await;
    let reopened = within(generic_axo.open_session(&path, session_opts(&work, None)))
        .await
        .unwrap();
    within(reopened.prompt("reopened-one")).await.unwrap();
    within(reopened.prompt("reopened-two")).await.unwrap();
    let log = prompt_log(&state_dir);
    let tail = &log[log.len() - 2..];
    assert_eq!(tail[0].0, tail[1].0);
    assert_ne!(tail[0].0, "sess_2");
    assert!(tail[0].1.contains(SEED_MARKER) && tail[0].1.contains("reopened-one"));
    assert!(!tail[1].1.contains(SEED_MARKER), "{log:?}");
    within(reopened.shutdown()).await;
}

/// Adapter that supports per-turn native `session/fork` (`step-<n>` message ids) and optional
/// compaction.
struct TurnForkAdapter {
    inner: GenericAcpAdapter,
    compaction: bool,
}

#[async_trait]
impl AcpAdapter for TurnForkAdapter {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn display_name(&self) -> &str {
        self.inner.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.inner.models()
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, AxoError> {
        self.inner.prepare_launch(cx, mcp, hook_env).await
    }

    fn supports_compaction(&self) -> bool {
        self.compaction
    }

    fn fork_message_id(&self, message_id: &str) -> Option<String> {
        let rest = message_id.strip_prefix("step-")?;
        (!rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
            .then(|| message_id.to_owned())
    }

    fn session_fork_meta(&self, message_id: &str, _agent_info: &AgentVersionInfo) -> Option<Value> {
        Some(json!({
            "testFork": {
                "messageId": message_id
            }
        }))
    }
}

fn fork_meta_log(state_dir: &Path) -> Vec<Value> {
    let Ok(text) = std::fs::read_to_string(state_dir.join("fork_meta.log")) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect()
}

fn assistant_entry_ids(entries: &[axo::SeqEntry]) -> Vec<EntryId> {
    entries
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::Assistant(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .collect()
}

async fn test_mid_transcript_native_fork_and_32602_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let generic = fake_generic_adapter(&state_dir, &[]);
    let adapter = Arc::new(TurnForkAdapter {
        inner: generic,
        compaction: false,
    });
    let factory = Arc::new(SummarizingFactory {
        inner: AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>),
    });
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    assert!(session.capabilities().can_fork_leaf);
    assert!(session.capabilities().can_fork_at_entry);
    assert!(!session.capabilities().can_fork_while_running);

    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    within(session.prompt("scenario:step:step-2"))
        .await
        .unwrap();

    let entries = session.attach(None).await.missed;
    let assistant_ids = assistant_entry_ids(&entries);
    assert_eq!(assistant_ids.len(), 2);
    let turn1_id = &assistant_ids[0];

    // 1. Native mid-transcript fork at Turn 1 passes `_meta.testFork.messageId = "step-1"`.
    let native_fork = within(session.fork(turn1_id)).await.unwrap();
    assert_eq!(native_fork.outcome, ForkOutcome::Native);
    let fork_calls = fork_meta_log(&state_dir);
    assert_eq!(fork_calls.len(), 1, "{fork_calls:?}");
    assert_eq!(fork_calls[0]["meta"]["testFork"]["messageId"], "step-1");
    within(native_fork.session.prompt("scenario:echo_config"))
        .await
        .unwrap();
    let reply = last_assistant_reply(&native_fork.session.attach(None).await.missed);
    assert!(reply.contains("session=fork_"), "unexpected reply: {reply}");

    // Forking the native fork at the inherited Turn 1 entry succeeds natively.
    let nested_fork = within(native_fork.session.fork(turn1_id)).await.unwrap();
    assert_eq!(nested_fork.outcome, ForkOutcome::Native);
    let fork_calls = fork_meta_log(&state_dir);
    assert_eq!(fork_calls.len(), 2, "{fork_calls:?}");
    assert_eq!(fork_calls[1]["meta"]["testFork"]["messageId"], "step-1");
    within(nested_fork.session.shutdown()).await;
    within(native_fork.session.shutdown()).await;

    // 2. JSON-RPC -32602 on `session/fork` triggers seeded fallback (`CompactionReason::Fork`
    //    and `local://fork-history.md`).
    std::fs::write(state_dir.join("reject_fork_meta"), "").unwrap();
    let seeded_fork = within(session.fork(turn1_id)).await.unwrap();
    assert_seeded_fork(&seeded_fork).await;
    within(seeded_fork.session.shutdown()).await;
    within(session.shutdown()).await;
}

/// `TurnForkAdapter` that also tracks `discard_session` calls and records `cx.history_seed()`
/// into `_meta.testSeed` during `session/new` (like `AgyAdapter`).
struct SeedingTurnForkAdapter {
    inner: GenericAcpAdapter,
    discarded: Arc<Mutex<Vec<String>>>,
    new_seeds: Arc<Mutex<Vec<Option<String>>>>,
}

#[async_trait]
impl AcpAdapter for SeedingTurnForkAdapter {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn display_name(&self) -> &str {
        self.inner.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.inner.models()
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, AxoError> {
        self.inner.prepare_launch(cx, mcp, hook_env).await
    }

    fn fork_message_id(&self, message_id: &str) -> Option<String> {
        let rest = message_id.strip_prefix("step-")?;
        (!rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()))
            .then(|| message_id.to_owned())
    }

    fn session_fork_meta(&self, message_id: &str, _agent_info: &AgentVersionInfo) -> Option<Value> {
        Some(json!({ "testFork": { "messageId": message_id } }))
    }

    fn session_new_meta(
        &self,
        cx: &DriverInitContext,
        _agent_info: &AgentVersionInfo,
    ) -> Option<Value> {
        let seed = cx.history_seed();
        self.new_seeds.lock().unwrap().push(seed.clone());
        seed.map(|s| json!({ "testSeed": s }))
    }

    fn seeds_context_in_session_meta(&self) -> bool {
        true
    }

    async fn discard_session(&self, external_session_id: &str) -> Result<(), AxoError> {
        self.discarded
            .lock()
            .unwrap()
            .push(external_session_id.to_owned());
        Ok(())
    }
}

fn closed_sessions_log(state_dir: &Path) -> Vec<String> {
    std::fs::read_to_string(state_dir.join("closed_sessions.log"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn latest_driver_state(entries: &[axo::SeqEntry]) -> Value {
    entries
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::DriverState { state, .. } => Some(state.clone()),
            _ => None,
        })
        .expect("DriverState entry present")
}

fn has_resume_fallback_notice(entries: &[axo::SeqEntry]) -> bool {
    entries.iter().any(|seq| {
        matches!(
            &*seq.entry,
            Entry::CustomMessage { custom_type, .. } if custom_type == "driver_resume_fallback"
        )
    })
}

async fn test_navigate_edit_turns_branch_switch_and_detach() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let discarded = Arc::new(Mutex::new(Vec::new()));
    let new_seeds = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(SeedingTurnForkAdapter {
        inner: fake_generic_adapter(&state_dir, &[]),
        discarded: Arc::clone(&discarded),
        new_seeds: Arc::clone(&new_seeds),
    });
    let factory = Arc::new(AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>));
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    assert!(session.capabilities().can_navigate);
    let path = session.path().to_path_buf();

    // 1. Edit Turn 1 -> Fresh, needs_seed == false, history_seed == None, S1 detached NOT discarded.
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    let s1 = latest_driver_state(&session.attach(None).await.missed)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    new_seeds.lock().unwrap().clear();
    within(session.navigate(None)).await.unwrap();
    assert_eq!(*new_seeds.lock().unwrap(), vec![None]);
    let after_edit_t1 = latest_driver_state(&session.attach(None).await.missed);
    assert_ne!(after_edit_t1["acpSessionId"], s1);
    assert!(after_edit_t1.get("needsSeed").is_none());
    assert!(
        discarded.lock().unwrap().is_empty(),
        "S1 must not be discarded"
    );
    assert!(closed_sessions_log(&state_dir).contains(&s1));
    assert!(
        state_dir.join(format!("sess_{s1}.txt")).exists(),
        "S1 marker must remain on disk"
    );

    // 2. Fresh Turn 1 + Turn 2 -> Edit Turn 2 -> ForkAt(step-1) preserves lineageId, detaches S1.
    let s_b1 = after_edit_t1["acpSessionId"].as_str().unwrap().to_owned();
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    within(session.prompt("scenario:step:step-2"))
        .await
        .unwrap();
    let a_ids = assistant_entry_ids(&session.attach(None).await.missed);
    let (a1, a2) = (&a_ids[a_ids.len() - 2], &a_ids[a_ids.len() - 1]);

    within(session.navigate(Some(a1.clone()))).await.unwrap();
    let fork_calls = fork_meta_log(&state_dir);
    assert_eq!(fork_calls.len(), 1);
    assert_eq!(fork_calls[0]["meta"]["testFork"]["messageId"], "step-1");
    let b2_state = latest_driver_state(&session.attach(None).await.missed);
    let s_b2 = b2_state["acpSessionId"].as_str().unwrap().to_owned();
    assert!(s_b2.starts_with("fork_"), "expected fork id, got {s_b2}");
    assert_eq!(b2_state["lineageId"], s_b1);
    assert!(b2_state.get("needsSeed").is_none());
    assert!(discarded.lock().unwrap().is_empty());

    // Continue Branch 2, then switch < 1/2 > back to Branch 1 tip (a2) -> Resume(s_b1).
    within(session.prompt("scenario:step:step-3"))
        .await
        .unwrap();
    let forks_before_switch = fork_meta_log(&state_dir).len();
    let seeds_before_switch = new_seeds.lock().unwrap().len();
    within(session.navigate(Some(a2.clone()))).await.unwrap();
    assert_eq!(fork_meta_log(&state_dir).len(), forks_before_switch);
    assert_eq!(new_seeds.lock().unwrap().len(), seeds_before_switch);
    let resumed_state = latest_driver_state(&session.attach(None).await.missed);
    assert_eq!(resumed_state["acpSessionId"], s_b1);
    assert_eq!(resumed_state["lineageId"], s_b1);
    assert!(discarded.lock().unwrap().is_empty());
    assert!(closed_sessions_log(&state_dir).contains(&s_b2));

    within(session.shutdown()).await;
    let (_, entries) = axo.open_session_read(&path).await.unwrap();
    let proj = axo::project(&entries, None);
    assert!(proj.driver_state.unwrap().fresh);
}

async fn test_navigate_fork_32603_fallback_and_fatal_errors() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let discarded = Arc::new(Mutex::new(Vec::new()));
    let new_seeds = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(SeedingTurnForkAdapter {
        inner: fake_generic_adapter(&state_dir, &[]),
        discarded: Arc::clone(&discarded),
        new_seeds: Arc::clone(&new_seeds),
    });
    let factory = Arc::new(AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>));
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    within(session.prompt("scenario:step:step-2"))
        .await
        .unwrap();
    let turn1_id = assistant_entry_ids(&session.attach(None).await.missed)[0].clone();

    // 1. -32600 invalid request must stay fatal and leave journal untouched.
    let len_before = session.attach(None).await.missed.len();
    std::fs::write(state_dir.join("reject_fork_invalid_request"), "").unwrap();
    let err = within(session.navigate(Some(turn1_id.clone())))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("-32600"), "unexpected err: {err}");
    assert_eq!(session.attach(None).await.missed.len(), len_before);
    std::fs::remove_file(state_dir.join("reject_fork_invalid_request")).unwrap();

    // 2. -32601 method not found and -32000 auth error must stay fatal and leave journal untouched.
    for (flag, code) in [
        ("reject_fork_method_not_found", "-32601"),
        ("reject_fork_auth", "-32000"),
    ] {
        let len_before = session.attach(None).await.missed.len();
        std::fs::write(state_dir.join(flag), "").unwrap();
        let err = within(session.navigate(Some(turn1_id.clone())))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains(code),
            "expected {code}, got err: {err}"
        );
        assert_eq!(session.attach(None).await.missed.len(), len_before);
        std::fs::remove_file(state_dir.join(flag)).unwrap();
    }

    // 3. -32603 ("read 0 of its 960 steps") falls back to seeded Fresh with notice.
    new_seeds.lock().unwrap().clear();
    std::fs::write(state_dir.join("reject_fork_internal"), "").unwrap();
    within(session.navigate(Some(turn1_id.clone())))
        .await
        .unwrap();
    let entries = session.attach(None).await.missed;
    assert!(has_resume_fallback_notice(&entries));
    let seeds = new_seeds.lock().unwrap().clone();
    assert_eq!(seeds.len(), 1);
    assert!(seeds[0].as_deref().is_some_and(|s| s.contains("step-1")));
    assert!(discarded.lock().unwrap().is_empty());
    std::fs::remove_file(state_dir.join("reject_fork_internal")).unwrap();
    within(session.shutdown()).await;

    // 3. Transport close during session/fork must fail hard and leave journal untouched.
    let state_dir2 = dir.path().join("acp-state-close");
    let adapter2 = Arc::new(SeedingTurnForkAdapter {
        inner: fake_generic_adapter(&state_dir2, &[]),
        discarded: Arc::new(Mutex::new(Vec::new())),
        new_seeds: Arc::new(Mutex::new(Vec::new())),
    });
    let factory2 = Arc::new(AcpDriverFactory::new(adapter2 as Arc<dyn AcpAdapter>));
    let (axo2, work2) = build_test_host_with_factory(dir.path(), factory2, json!({})).await;
    let s2 = within(axo2.create_session(session_opts(&work2, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    within(s2.prompt("scenario:step:step-1")).await.unwrap();
    within(s2.prompt("scenario:step:step-2")).await.unwrap();
    let t1 = assistant_entry_ids(&s2.attach(None).await.missed)[0].clone();
    let before = s2.attach(None).await.missed.len();
    std::fs::write(state_dir2.join("close_on_fork"), "").unwrap();
    let err = within(s2.navigate(Some(t1))).await.unwrap_err();
    assert!(
        err.to_string().to_ascii_lowercase().contains("closed"),
        "expected closed error, got: {err}"
    );
    assert_eq!(s2.attach(None).await.missed.len(), before);
    within(s2.shutdown()).await;
}

async fn test_navigate_missing_session_resume_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let new_seeds = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(SeedingTurnForkAdapter {
        inner: fake_generic_adapter(&state_dir, &[]),
        discarded: Arc::new(Mutex::new(Vec::new())),
        new_seeds: Arc::clone(&new_seeds),
    });
    let factory = Arc::new(AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>));
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    let path = session.path().to_path_buf();
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    let s1 = latest_driver_state(&session.attach(None).await.missed)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    within(session.prompt("scenario:step:step-2"))
        .await
        .unwrap();
    let ids = assistant_entry_ids(&session.attach(None).await.missed);
    let (a1, a2) = (ids[0].clone(), ids[1].clone());

    // Fork into Branch 2 so S1 stays unprogressed outside Branch 1.
    within(session.navigate(Some(a1))).await.unwrap();
    // Delete S1's marker on disk, then switch back to Branch 1 tip (a2).
    std::fs::remove_file(state_dir.join(format!("sess_{s1}.txt"))).unwrap();

    new_seeds.lock().unwrap().clear();
    within(session.navigate(Some(a2))).await.unwrap();
    let entries = session.attach(None).await.missed;
    assert!(has_resume_fallback_notice(&entries));
    let seeds = new_seeds.lock().unwrap().clone();
    assert_eq!(seeds.len(), 1);
    assert!(seeds[0].as_deref().is_some_and(|s| s.contains("step-2")));

    within(session.shutdown()).await;
    let (_, loaded) = axo.open_session_read(&path).await.unwrap();
    assert!(axo::project(&loaded, None).driver_state.unwrap().fresh);
}

async fn test_navigate_stop_before_reply_turn1_and_turn2() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let discarded = Arc::new(Mutex::new(Vec::new()));
    let new_seeds = Arc::new(Mutex::new(Vec::new()));
    let adapter = Arc::new(SeedingTurnForkAdapter {
        inner: fake_generic_adapter(&state_dir, &[]),
        discarded: Arc::clone(&discarded),
        new_seeds: Arc::clone(&new_seeds),
    });
    let factory = Arc::new(AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>));
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = Arc::new(
        within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
            .await
            .unwrap(),
    );
    let s1 = latest_driver_state(&session.attach(None).await.missed)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Stop-before-reply on Turn 1 (hang_no_reply triggers cancel_unsettled grace expiry).
    let s = Arc::clone(&session);
    let mut events = session.attach(None).await.events;
    let task = tokio::spawn(async move { s.prompt("scenario:hang_no_reply").await });
    // Wait until the user entry is committed.
    loop {
        let ev = within(events.recv()).await.unwrap();
        if matches!(&*ev, SessionEvent::Entry(seq) if matches!(&*seq.entry, Entry::Message { .. }))
        {
            break;
        }
    }
    session.abort();
    let outcome = within(task).await.unwrap().unwrap();
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));

    // Edit Turn 1 -> Fresh, needs_seed == false, S1 detached NOT discarded.
    new_seeds.lock().unwrap().clear();
    within(session.navigate(None)).await.unwrap();
    assert_eq!(*new_seeds.lock().unwrap(), vec![None]);
    assert!(discarded.lock().unwrap().is_empty());
    assert!(closed_sessions_log(&state_dir).contains(&s1));

    // Turn 1 completes normally; Turn 2 stops before reply -> ForkAt(step-1)!
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    let s_b1 = latest_driver_state(&session.attach(None).await.missed)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let a1 = assistant_entry_ids(&session.attach(None).await.missed)
        .pop()
        .unwrap();
    let s = Arc::clone(&session);
    let mut events = session.attach(None).await.events;
    let task = tokio::spawn(async move { s.prompt("scenario:hang_no_reply").await });
    loop {
        let ev = within(events.recv()).await.unwrap();
        if matches!(&*ev, SessionEvent::Entry(seq) if matches!(&*seq.entry, Entry::Message { .. }))
        {
            break;
        }
    }
    session.abort();
    let outcome = within(task).await.unwrap().unwrap();
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));

    within(session.navigate(Some(a1))).await.unwrap();
    let b2_state = latest_driver_state(&session.attach(None).await.missed);
    assert!(
        b2_state["acpSessionId"]
            .as_str()
            .unwrap()
            .starts_with("fork_")
    );
    assert_eq!(b2_state["lineageId"], s_b1);
    assert!(discarded.lock().unwrap().is_empty());
    assert!(closed_sessions_log(&state_dir).contains(&s_b1));
    within(session.shutdown()).await;
}

/// Wrapper around `SeedingTurnForkAdapter` that reports `seeds_context_in_session_meta() == false`
/// so fresh navigated branches persist `needsSeed: true` until prompted.
struct PromptSeedingTurnForkAdapter(SeedingTurnForkAdapter);

#[async_trait]
impl AcpAdapter for PromptSeedingTurnForkAdapter {
    fn id(&self) -> &str {
        self.0.id()
    }

    fn display_name(&self) -> &str {
        self.0.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.0.models()
    }

    async fn prepare_launch(
        &self,
        cx: &DriverInitContext,
        mcp: &AcpMcpEndpoint,
        hook_env: &BTreeMap<String, String>,
    ) -> Result<AcpLaunchSpec, AxoError> {
        self.0.prepare_launch(cx, mcp, hook_env).await
    }

    fn fork_message_id(&self, message_id: &str) -> Option<String> {
        self.0.fork_message_id(message_id)
    }

    fn session_fork_meta(&self, message_id: &str, agent_info: &AgentVersionInfo) -> Option<Value> {
        self.0.session_fork_meta(message_id, agent_info)
    }

    fn seeds_context_in_session_meta(&self) -> bool {
        false
    }

    async fn discard_session(&self, external_session_id: &str) -> Result<(), AxoError> {
        self.0.discard_session(external_session_id).await
    }
}

async fn test_navigate_resume_preserves_needs_seed() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let adapter = Arc::new(PromptSeedingTurnForkAdapter(SeedingTurnForkAdapter {
        inner: fake_generic_adapter(&state_dir, &[]),
        discarded: Arc::new(Mutex::new(Vec::new())),
        new_seeds: Arc::new(Mutex::new(Vec::new())),
    }));
    let factory = Arc::new(AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>));
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    within(session.prompt("scenario:step:step-2"))
        .await
        .unwrap();
    let ids = assistant_entry_ids(&session.attach(None).await.missed);
    let (a1, a2) = (ids[0].clone(), ids[1].clone());

    // Force Fresh fallback at a1 so the unprompted branch persists needsSeed: true.
    std::fs::write(state_dir.join("reject_fork_internal"), "").unwrap();
    within(session.navigate(Some(a1))).await.unwrap();
    std::fs::remove_file(state_dir.join("reject_fork_internal")).unwrap();

    let entries = session.attach(None).await.missed;
    let unprompted_conv_id = latest_driver_state(&entries)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(latest_driver_state(&entries)["needsSeed"], true);
    let unprompted_tip_id = entries
        .iter()
        .rev()
        .find_map(|seq| seq.entry.id().map(|id| EntryId(id.to_owned())))
        .expect("unprompted branch tip id");

    // Navigate away to Branch 1 tip (a2, needsSeed absent), then back to unprompted branch tip.
    within(session.navigate(Some(a2))).await.unwrap();
    let away = latest_driver_state(&session.attach(None).await.missed);
    assert!(away.get("needsSeed").is_none());

    within(session.navigate(Some(unprompted_tip_id)))
        .await
        .unwrap();
    let back = latest_driver_state(&session.attach(None).await.missed);
    assert_eq!(back["acpSessionId"], unprompted_conv_id);
    assert_eq!(
        back["needsSeed"], true,
        "resuming an unprompted branch must preserve needsSeed: true"
    );
    within(session.shutdown()).await;
}

async fn test_navigate_cross_branch_fork_uses_target_state() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let adapter = Arc::new(SeedingTurnForkAdapter {
        inner: fake_generic_adapter(&state_dir, &[]),
        discarded: Arc::new(Mutex::new(Vec::new())),
        new_seeds: Arc::new(Mutex::new(Vec::new())),
    });
    let factory = Arc::new(AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>));
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    let s1 = latest_driver_state(&session.attach(None).await.missed)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    within(session.prompt("scenario:step:step-2"))
        .await
        .unwrap();
    let a1 = assistant_entry_ids(&session.attach(None).await.missed)[0].clone();

    // Fork at a1 -> S2 (now live session is S2).
    within(session.navigate(Some(a1.clone()))).await.unwrap();
    let s2 = latest_driver_state(&session.attach(None).await.missed)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(s2, s1);
    within(session.prompt("scenario:step:step-3"))
        .await
        .unwrap();

    // Navigate to a1 from S2 -> must fork S1, NOT S2.
    within(session.navigate(Some(a1.clone()))).await.unwrap();
    let logs = fork_meta_log(&state_dir);
    assert_eq!(logs.last().unwrap()["sourceId"], s1);

    // Navigate to None -> Fresh S3 (now live session is S3).
    within(session.navigate(None)).await.unwrap();
    let s3 = latest_driver_state(&session.attach(None).await.missed)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(s3, s1);

    // Navigate to a1 from Fresh branch S3 -> must still fork S1, NOT S3.
    within(session.navigate(Some(a1))).await.unwrap();
    let logs = fork_meta_log(&state_dir);
    assert_eq!(logs.last().unwrap()["sourceId"], s1);
    within(session.shutdown()).await;
}

async fn test_navigate_adopt_failure_and_unsettled_cancel_do_not_detach_old_id() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let adapter = Arc::new(SeedingTurnForkAdapter {
        inner: fake_generic_adapter(&state_dir, &[]),
        discarded: Arc::new(Mutex::new(Vec::new())),
        new_seeds: Arc::new(Mutex::new(Vec::new())),
    });
    let factory = Arc::new(AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>));
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = Arc::new(
        within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
            .await
            .unwrap(),
    );
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    let s1 = latest_driver_state(&session.attach(None).await.missed)["acpSessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let ds1_id = session
        .attach(None)
        .await
        .missed
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::DriverState { base, .. } => Some(base.id.clone()),
            _ => None,
        })
        .unwrap();

    // Case A: Failed adopt_session during same-id Resume must NOT detach S1.
    session
        .append_custom("marker", Some(json!({ "n": 1 })))
        .await
        .unwrap();
    std::fs::write(state_dir.join("reject_config"), "").unwrap();
    let err = within(session.navigate(Some(ds1_id))).await.unwrap_err();
    assert!(
        err.to_string().contains("synthetic config rejection"),
        "unexpected err: {err}"
    );
    assert!(
        !closed_sessions_log(&state_dir).contains(&s1),
        "failed same-id Resume must not detach live S1"
    );
    std::fs::remove_file(state_dir.join("reject_config")).unwrap();

    // Case B: Unsettled cancel during same-id Resume whose replacement fails adopt_session
    // must NOT detach S1.
    let s = Arc::clone(&session);
    let mut events = session.attach(None).await.events;
    let task = tokio::spawn(async move { s.prompt("scenario:hang_no_reply").await });
    loop {
        let ev = within(events.recv()).await.unwrap();
        if matches!(&*ev, SessionEvent::Entry(seq) if matches!(&*seq.entry, Entry::Message { .. }))
        {
            break;
        }
    }
    session.abort();
    let outcome = within(task).await.unwrap().unwrap();
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));

    let ds_after_abort = session
        .attach(None)
        .await
        .missed
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::DriverState { base, .. } => Some(base.id.clone()),
            _ => None,
        })
        .unwrap();
    session
        .append_custom("marker", Some(json!({ "n": 2 })))
        .await
        .unwrap();
    std::fs::write(state_dir.join("reject_config"), "").unwrap();
    let err = within(session.navigate(Some(ds_after_abort)))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("synthetic config rejection"),
        "unexpected err: {err}"
    );
    assert!(
        !closed_sessions_log(&state_dir).contains(&s1),
        "unsettled-cancel fallback failure must not detach live S1"
    );
    std::fs::remove_file(state_dir.join("reject_config")).unwrap();
    within(session.shutdown()).await;
}

async fn test_fork_lineage_invalidation_after_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let generic = fake_generic_adapter(&state_dir, &[]);
    let adapter = Arc::new(TurnForkAdapter {
        inner: generic,
        compaction: true,
    });
    let factory = Arc::new(SummarizingFactory {
        inner: AcpDriverFactory::new(adapter as Arc<dyn AcpAdapter>),
    });
    let (axo, work) = build_test_host_with_factory(
        dir.path(),
        factory,
        json!({ "compaction": { "keepRecentTokens": 1 } }),
    )
    .await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    within(session.prompt("scenario:step:step-1"))
        .await
        .unwrap();
    let turn1_id = assistant_entry_ids(&session.attach(None).await.missed)
        .pop()
        .expect("Turn 1 assistant entry");

    let filler = "filler ".repeat(2000);
    within(session.prompt(filler.as_str())).await.unwrap();
    within(session.compact(None)).await.unwrap();
    within(session.prompt("scenario:step:step-2"))
        .await
        .unwrap();

    // Turn 1's checkpoint belongs to the pre-compaction lineage (`sess_1`), while the live
    // driver is now on `sess_2`. Forking at Turn 1 must NOT send a stale `session/fork` RPC
    // and must fall back cleanly to a seeded fork.
    let fork = within(session.fork(&turn1_id)).await.unwrap();
    assert_seeded_fork(&fork).await;
    assert!(
        fork_meta_log(&state_dir).is_empty(),
        "stale checkpoint must never be sent to session/fork after compaction: {:?}",
        fork_meta_log(&state_dir)
    );
    within(fork.session.shutdown()).await;
    within(session.shutdown()).await;
}

async fn test_generic_acp_without_fork_capability_falls_back_to_seeded() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let generic = fake_generic_adapter(&state_dir, &[("FAKE_ACP_NO_FORK", "1")]);
    let factory = Arc::new(SummarizingFactory {
        inner: AcpDriverFactory::new(Arc::new(generic)),
    });
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;

    let session = within(axo.create_session(session_opts(&work, Some("fake-acp/alpha"))))
        .await
        .unwrap();
    assert!(session.capabilities().can_fork_leaf);
    assert!(session.capabilities().can_fork_at_entry);
    assert!(!session.capabilities().can_side);

    within(session.prompt("turn-one")).await.unwrap();
    within(session.prompt("turn-two")).await.unwrap();

    let assistant_ids = assistant_entry_ids(&session.attach(None).await.missed);
    assert_eq!(assistant_ids.len(), 2);

    // Both leaf fork and mid-transcript fork fall back to seeded fork when the agent lacks
    // `sessionCapabilities.fork`.
    for entry_id in [&assistant_ids[1], &assistant_ids[0]] {
        let fork = within(session.fork(entry_id)).await.unwrap();
        assert_seeded_fork(&fork).await;
        within(fork.session.shutdown()).await;
    }
    within(session.shutdown()).await;
}

/// WP-1 acceptance: switching `Native -> fake-acp` in place must write zero
/// `Entry::DriverState { driver: "native", .. }` entries and exactly one
/// `Entry::DriverState { driver: "fake-acp", .. }` strictly after `Entry::Compaction` and
/// `Entry::BackendChange`.
async fn test_switch_native_to_acp_writes_single_driver_state_after_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let state_dir = dir.path().join("acp-state");
    let generic = fake_generic_adapter(&state_dir, &[]);
    let factory = Arc::new(SummarizingFactory {
        inner: AcpDriverFactory::new(Arc::new(generic)),
    });
    let (axo, work) = build_test_host_with_factory(dir.path(), factory, json!({})).await;
    axo_ai::testing::serve_scripted(
        axo.models(),
        Arc::new(axo_ai::testing::ScriptedApi::new(vec![
            axo_ai::testing::ScriptedTurn::Reply(axo_ai::testing::reply_text("native-answer")),
        ])),
    );

    let session = within(axo.create_session(session_opts(&work, Some("test/m"))))
        .await
        .unwrap();
    assert_eq!(session.backend(), SessionBackend::Native);
    within(session.prompt("hello from native")).await.unwrap();

    within(session.select_model("fake-acp/alpha"))
        .await
        .unwrap();
    assert_eq!(
        session.backend(),
        SessionBackend::Driver {
            driver: "fake-acp".into()
        }
    );

    let entries = session.attach(None).await.missed;
    let native_states = entries
        .iter()
        .filter(
            |seq| matches!(&*seq.entry, Entry::DriverState { driver, .. } if driver == "native"),
        )
        .count();
    assert_eq!(
        native_states, 0,
        "unexpected native DriverState entries on Native -> fake-acp switch"
    );

    let compaction_indices: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter_map(|(i, seq)| matches!(&*seq.entry, Entry::Compaction { .. }).then_some(i))
        .collect();
    let backend_change_indices: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter_map(|(i, seq)| matches!(&*seq.entry, Entry::BackendChange { .. }).then_some(i))
        .collect();
    let acp_state_indices: Vec<usize> = entries
        .iter()
        .enumerate()
        .filter_map(|(i, seq)| {
            matches!(&*seq.entry, Entry::DriverState { driver, .. } if driver == "fake-acp")
                .then_some(i)
        })
        .collect();

    assert_eq!(
        compaction_indices.len(),
        1,
        "expected one Entry::Compaction on seeded switch, got {compaction_indices:?}"
    );
    assert_eq!(
        backend_change_indices.len(),
        1,
        "expected one Entry::BackendChange on switch, got {backend_change_indices:?}"
    );
    assert_eq!(
        acp_state_indices.len(),
        1,
        "expected exactly one fake-acp DriverState on switch, got {acp_state_indices:?}"
    );
    assert!(
        acp_state_indices[0] > compaction_indices[0]
            && acp_state_indices[0] > backend_change_indices[0],
        "expected fake-acp DriverState ({acp_state_indices:?}) strictly after Compaction ({compaction_indices:?}) and BackendChange ({backend_change_indices:?})"
    );
    within(session.shutdown()).await;
}

// ============================================================================
// Pure-Rust Fake ACP v1 Stdio Server (`--fake-acp-server`)
// ============================================================================

#[derive(Clone)]
struct McpConn {
    client: reqwest::Client,
    url: String,
    token: String,
    mcp_session_id: Option<String>,
    next_id: i64,
}

impl McpConn {
    async fn connect(url: String, token: String) -> Result<Self, String> {
        let mut conn = Self {
            client: reqwest::Client::new(),
            url,
            token,
            mcp_session_id: None,
            next_id: 1,
        };
        let init_id = conn.next_id;
        conn.next_id += 1;
        let (status, sid, _msgs) = conn
            .post(json!({
                "jsonrpc": "2.0",
                "id": init_id,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": { "name": "fake-acp", "version": "1.0.0" }
                }
            }))
            .await?;
        if !status.is_success() {
            return Err(format!("MCP initialize HTTP {status}"));
        }
        conn.mcp_session_id = sid;
        let _ = conn
            .post(json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            }))
            .await?;
        Ok(conn)
    }

    async fn post(
        &self,
        payload: Value,
    ) -> Result<(reqwest::StatusCode, Option<String>, Vec<Value>), String> {
        let mut req = self
            .client
            .post(&self.url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("authorization", format!("Bearer {}", self.token));
        if let Some(sid) = &self.mcp_session_id {
            req = req.header("mcp-session-id", sid);
        }
        let resp = req
            .json(&payload)
            .send()
            .await
            .map_err(|err| format!("MCP POST error: {err}"))?;
        let status = resp.status();
        let sid = resp
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let content_type = resp
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_owned();
        let text = resp
            .text()
            .await
            .map_err(|err| format!("MCP body error: {err}"))?;
        let messages = if text.trim().is_empty() {
            Vec::new()
        } else if content_type.contains("text/event-stream") {
            text.lines()
                .filter_map(|line| line.strip_prefix("data:"))
                .map(str::trim)
                .filter(|line| !line.is_empty())
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .collect()
        } else {
            serde_json::from_str::<Value>(&text)
                .ok()
                .into_iter()
                .collect()
        };
        Ok((status, sid, messages))
    }

    async fn call_tool(&mut self, name: &str, arguments: Value) -> Result<String, String> {
        let id = self.next_id;
        self.next_id += 1;
        let (status, _, msgs) = self
            .post(json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": name,
                    "arguments": arguments
                }
            }))
            .await?;
        if !status.is_success() {
            return Err(format!("MCP tools/call HTTP {status}"));
        }
        let result = msgs
            .into_iter()
            .find_map(|msg| msg.get("result").cloned())
            .ok_or_else(|| "missing MCP tools/call result".to_owned())?;
        let text = result
            .get("content")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| item.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n")
            })
            .unwrap_or_default();
        Ok(text)
    }

    async fn probe_tools_list(&mut self) -> Result<u16, String> {
        let id = self.next_id;
        self.next_id += 1;
        let (status, _, _) = self
            .post(json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/list",
                "params": {}
            }))
            .await?;
        Ok(status.as_u16())
    }
}

struct FakeSession {
    cwd: PathBuf,
    model: String,
    thought: String,
    resumed: bool,
    mcp: Option<McpConn>,
}

struct FakeServerState {
    state_dir: PathBuf,
    sessions: HashMap<String, FakeSession>,
    next_session_num: u64,
    next_cb_id: i64,
    pending_callbacks: HashMap<i64, oneshot::Sender<Value>>,
    active_cancels: HashMap<String, CancellationToken>,
    last_mcp: Option<McpConn>,
}

impl FakeServerState {
    fn session_marker(&self, id: &str) -> PathBuf {
        self.state_dir.join(format!("sess_{id}.txt"))
    }

    fn config_options(model: &str, thought: &str) -> Value {
        json!([
            {
                "id": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": model,
                "options": [
                    { "value": "alpha", "name": "Alpha Model" },
                    { "value": "beta", "name": "Beta Model" }
                ]
            },
            {
                "id": "thought_level",
                "name": "Thinking",
                "category": "thought_level",
                "type": "select",
                "currentValue": thought,
                "options": [
                    { "value": "off", "name": "Off" },
                    { "value": "low", "name": "Low" },
                    { "value": "medium", "name": "Medium" },
                    { "value": "high", "name": "High" }
                ]
            }
        ])
    }
}

fn parse_http_mcp(params: &Value) -> Option<(String, String)> {
    let servers = params.get("mcpServers")?.as_array()?;
    for server in servers {
        if server.get("type").and_then(Value::as_str) == Some("http") {
            let url = server.get("url")?.as_str()?.to_owned();
            let token = server
                .get("headers")
                .and_then(Value::as_array)
                .and_then(|headers| {
                    headers.iter().find_map(|h| {
                        let name = h.get("name")?.as_str()?;
                        if name.eq_ignore_ascii_case("authorization") {
                            let val = h.get("value")?.as_str()?;
                            val.strip_prefix("Bearer ").map(str::to_owned)
                        } else {
                            None
                        }
                    })
                })
                .unwrap_or_default();
            return Some((url, token));
        }
    }
    None
}

async fn call_client(
    state: &Arc<Mutex<FakeServerState>>,
    out_tx: &mpsc::UnboundedSender<Value>,
    method: &str,
    params: Value,
) -> Value {
    let (id, rx) = {
        let mut guard = state.lock().unwrap();
        let id = guard.next_cb_id;
        guard.next_cb_id += 1;
        let (tx, rx) = oneshot::channel();
        guard.pending_callbacks.insert(id, tx);
        (id, rx)
    };
    let _ = out_tx.send(json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": method,
        "params": params
    }));
    rx.await.unwrap_or(Value::Null)
}

fn send_update(out_tx: &mpsc::UnboundedSender<Value>, session_id: &str, update: Value) {
    let _ = out_tx.send(json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": update
        }
    }));
}

async fn run_fake_acp_server() -> ExitCode {
    let state_dir =
        PathBuf::from(std::env::var("FAKE_ACP_STATE_DIR").unwrap_or_else(|_| "/tmp".to_owned()));
    let state = Arc::new(Mutex::new(FakeServerState {
        state_dir: state_dir.clone(),
        sessions: HashMap::new(),
        next_session_num: 1,
        next_cb_id: 1000,
        pending_callbacks: HashMap::new(),
        active_cancels: HashMap::new(),
        last_mcp: None,
    }));

    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Value>();
    let writer = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        while let Some(msg) = out_rx.recv().await {
            let mut line = serde_json::to_string(&msg).unwrap();
            line.push('\n');
            if stdout.write_all(line.as_bytes()).await.is_err() || stdout.flush().await.is_err() {
                break;
            }
        }
    });

    let mut reader = BufReader::new(tokio::io::stdin());
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let Some(obj) = msg.as_object() else {
            continue;
        };

        // Inbound response to one of our agent->client requests.
        if obj.contains_key("id") && !obj.contains_key("method") {
            if let Some(id) = obj.get("id").and_then(Value::as_i64) {
                let tx = state.lock().unwrap().pending_callbacks.remove(&id);
                if let Some(tx) = tx {
                    let _ = tx.send(msg);
                }
            }
            continue;
        }

        let Some(method) = obj.get("method").and_then(Value::as_str) else {
            continue;
        };
        let id = obj.get("id").cloned();
        let params = obj.get("params").cloned().unwrap_or(Value::Null);

        if method == "session/cancel" {
            if let Some(sid) = params.get("sessionId").and_then(Value::as_str)
                && let Some(token) = state.lock().unwrap().active_cancels.get(sid)
            {
                token.cancel();
            }
            continue;
        }

        let state = Arc::clone(&state);
        let out_tx = out_tx.clone();
        let method = method.to_owned();
        tokio::spawn(async move {
            let reply = handle_agent_request(&state, &out_tx, &method, params).await;
            if let Some(id) = id {
                let frame = match reply {
                    Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
                    Err((code, message)) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": { "code": code, "message": message }
                    }),
                };
                let _ = out_tx.send(frame);
            }
        });
    }

    // Before exiting on stdin EOF, verify LoopbackMcpServer is STILL reachable!
    let last_mcp = state.lock().unwrap().last_mcp.clone();
    if let Some(mut mcp) = last_mcp {
        let probe = match mcp.probe_tools_list().await {
            Ok(code) => format!("mcp_alive={code}"),
            Err(err) => format!("mcp_error={err}"),
        };
        let _ = std::fs::write(state_dir.join("shutdown_probe.txt"), probe);
    }

    drop(out_tx);
    let _ = writer.await;
    ExitCode::SUCCESS
}

async fn handle_agent_request(
    state: &Arc<Mutex<FakeServerState>>,
    out_tx: &mpsc::UnboundedSender<Value>,
    method: &str,
    params: Value,
) -> Result<Value, (i32, String)> {
    match method {
        "initialize" => {
            let mut session_caps = json!({
                "resume": {},
                "close": {}
            });
            if std::env::var("FAKE_ACP_NO_FORK").is_err() {
                session_caps["fork"] = json!({});
            }
            Ok(json!({
                "protocolVersion": 1,
                "agentInfo": { "name": "fake-acp", "version": "1.0.0" },
                "agentCapabilities": {
                    "loadSession": false,
                    "promptCapabilities": { "image": false },
                    "mcpCapabilities": { "http": true, "sse": false },
                    "sessionCapabilities": session_caps
                }
            }))
        }
        "session/new" => {
            let cwd = PathBuf::from(params.get("cwd").and_then(Value::as_str).unwrap_or("/tmp"));
            let mcp = match parse_http_mcp(&params) {
                Some((url, token)) => Some(
                    McpConn::connect(url, token)
                        .await
                        .map_err(|err| (-32603, err))?,
                ),
                None => None,
            };
            let id = {
                let mut guard = state.lock().unwrap();
                let n = guard.next_session_num;
                guard.next_session_num += 1;
                let id = format!("sess_{n}");
                let marker = guard.session_marker(&id);
                let _ = std::fs::write(marker, "created");
                {
                    use std::io::Write;
                    let log_path = guard.state_dir.join("new_meta.log");
                    if let Ok(mut file) = std::fs::OpenOptions::new()
                        .create(true)
                        .append(true)
                        .open(log_path)
                    {
                        let _ = writeln!(
                            file,
                            "{}",
                            json!({ "sessionId": id, "meta": params.get("_meta") })
                        );
                    }
                }
                if let Some(conn) = &mcp {
                    guard.last_mcp = Some(conn.clone());
                }
                guard.sessions.insert(
                    id.clone(),
                    FakeSession {
                        cwd,
                        model: "alpha".into(),
                        thought: "off".into(),
                        resumed: false,
                        mcp,
                    },
                );
                id
            };
            Ok(json!({
                "sessionId": id,
                "configOptions": FakeServerState::config_options("alpha", "off")
            }))
        }
        "session/resume" => {
            let session_id = params
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or((-32602, "missing sessionId".to_owned()))?
                .to_owned();
            let marker = state.lock().unwrap().session_marker(&session_id);
            if !marker.exists() {
                return Err((-32002, format!("session not found: {session_id}")));
            }
            let cwd = PathBuf::from(params.get("cwd").and_then(Value::as_str).unwrap_or("/tmp"));
            let mcp = match parse_http_mcp(&params) {
                Some((url, token)) => Some(
                    McpConn::connect(url, token)
                        .await
                        .map_err(|err| (-32603, err))?,
                ),
                None => None,
            };
            {
                let mut guard = state.lock().unwrap();
                if let Some(conn) = &mcp {
                    guard.last_mcp = Some(conn.clone());
                }
                // Deliberately reset model/thought to defaults so the test verifies AcpDriver
                // re-applies saved model + thought_level via session/set_config_option!
                guard.sessions.insert(
                    session_id,
                    FakeSession {
                        cwd,
                        model: "alpha".into(),
                        thought: "off".into(),
                        resumed: true,
                        mcp,
                    },
                );
            }
            Ok(json!({
                "configOptions": FakeServerState::config_options("alpha", "off")
            }))
        }
        "session/fork" => {
            let source_id = params
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or((-32602, "missing sessionId".to_owned()))?;
            let meta = params.get("_meta").cloned();
            {
                let state_dir = state.lock().unwrap().state_dir.clone();
                if let Ok(mut file) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(state_dir.join("fork_meta.log"))
                {
                    use std::io::Write;
                    let _ = writeln!(file, "{}", json!({ "sourceId": source_id, "meta": meta }));
                }
                if meta.is_some() && state_dir.join("reject_fork_meta").exists() {
                    return Err((-32602, "unknown fork messageId".to_owned()));
                }
                if meta.is_some() && state_dir.join("reject_fork_internal").exists() {
                    return Err((-32603, "read 0 of its 960 steps".to_owned()));
                }
                if meta.is_some() && state_dir.join("reject_fork_invalid_request").exists() {
                    return Err((-32600, "invalid request".to_owned()));
                }
                if meta.is_some() && state_dir.join("reject_fork_method_not_found").exists() {
                    return Err((-32601, "method not found".to_owned()));
                }
                if meta.is_some() && state_dir.join("reject_fork_auth").exists() {
                    return Err((-32000, "auth required".to_owned()));
                }
                if meta.is_some() && state_dir.join("close_on_fork").exists() {
                    std::process::exit(1);
                }
            }
            let cwd = PathBuf::from(params.get("cwd").and_then(Value::as_str).unwrap_or("/tmp"));
            let (fork_id, model, thought) = {
                let mut guard = state.lock().unwrap();
                let (model, thought) = guard
                    .sessions
                    .get(source_id)
                    .map(|s| (s.model.clone(), s.thought.clone()))
                    .unwrap_or_else(|| ("alpha".into(), "off".into()));
                let n = guard.next_session_num;
                guard.next_session_num += 1;
                let fork_id = format!("fork_{n}");
                let marker = guard.session_marker(&fork_id);
                let _ = std::fs::write(marker, "forked");
                guard.sessions.insert(
                    fork_id.clone(),
                    FakeSession {
                        cwd,
                        model: model.clone(),
                        thought: thought.clone(),
                        resumed: false,
                        mcp: None,
                    },
                );
                (fork_id, model, thought)
            };
            Ok(json!({
                "sessionId": fork_id,
                "configOptions": FakeServerState::config_options(&model, &thought)
            }))
        }
        "session/set_config_option" => {
            let session_id = params
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or((-32602, "missing sessionId".to_owned()))?;
            let config_id = params
                .get("configId")
                .and_then(Value::as_str)
                .ok_or((-32602, "missing configId".to_owned()))?;
            let value = params
                .get("value")
                .and_then(Value::as_str)
                .ok_or((-32602, "missing value".to_owned()))?;
            if state
                .lock()
                .unwrap()
                .state_dir
                .join("reject_config")
                .exists()
            {
                return Err((-32603, "synthetic config rejection".to_owned()));
            }
            let (model, thought) = {
                let mut guard = state.lock().unwrap();
                let sess = guard
                    .sessions
                    .get_mut(session_id)
                    .ok_or((-32002, format!("unknown session {session_id}")))?;
                match config_id {
                    "model" => sess.model = value.to_owned(),
                    "thought_level" => sess.thought = value.to_owned(),
                    other => return Err((-32602, format!("unknown configId {other}"))),
                }
                (sess.model.clone(), sess.thought.clone())
            };
            Ok(json!({
                "configOptions": FakeServerState::config_options(&model, &thought)
            }))
        }
        "session/close" => {
            if let Some(sid) = params.get("sessionId").and_then(Value::as_str) {
                let path = state.lock().unwrap().state_dir.join("closed_sessions.log");
                if let Ok(mut file) = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(path)
                {
                    use std::io::Write;
                    let _ = writeln!(file, "{sid}");
                }
            }
            Ok(json!({}))
        }
        "session/prompt" => handle_prompt(state, out_tx, params).await,
        other => Err((-32601, format!("method not found: {other}"))),
    }
}

async fn handle_prompt(
    state: &Arc<Mutex<FakeServerState>>,
    out_tx: &mpsc::UnboundedSender<Value>,
    params: Value,
) -> Result<Value, (i32, String)> {
    let session_id = params
        .get("sessionId")
        .and_then(Value::as_str)
        .ok_or((-32602, "missing sessionId".to_owned()))?
        .to_owned();
    let prompt_text = params
        .get("prompt")
        .and_then(Value::as_array)
        .map(|blocks| {
            blocks
                .iter()
                .filter_map(|b| b.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n")
        })
        .unwrap_or_default();
    {
        use std::io::Write;
        let path = state.lock().unwrap().state_dir.join("prompts.log");
        if let Ok(mut file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            let _ = writeln!(
                file,
                "{}",
                json!({ "session": session_id, "text": prompt_text })
            );
        }
    }

    let cancel = CancellationToken::new();
    let (cwd, model, thought, resumed, mut mcp) = {
        let mut guard = state.lock().unwrap();
        guard
            .active_cancels
            .insert(session_id.clone(), cancel.clone());
        let sess = guard
            .sessions
            .get(&session_id)
            .ok_or((-32002, format!("unknown session {session_id}")))?;
        (
            sess.cwd.clone(),
            sess.model.clone(),
            sess.thought.clone(),
            sess.resumed,
            sess.mcp.clone(),
        )
    };

    let result = if prompt_text.contains("scenario:multi_round") {
        let mut mcp = mcp.ok_or((-32603, "no MCP connection".to_owned()))?;
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "session_info_update",
                "title": "Multi-round Demo"
            }),
        );

        // Round 1: write hello.txt via real loopback MCP server.
        let write_path = cwd.join("hello.txt").to_string_lossy().into_owned();
        let write_args = json!({ "path": write_path, "content": "from-mcp\n" });
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_thought_chunk",
                "content": { "type": "text", "text": "planning write" }
            }),
        );
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_write",
                "title": "axo/write",
                "kind": "edit",
                "status": "in_progress",
                "rawInput": write_args
            }),
        );
        let write_out = mcp
            .call_tool("write", write_args)
            .await
            .map_err(|err| (-32603, err))?;
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_write",
                "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text", "text": write_out } }]
            }),
        );

        // Round 2: read hello.txt via real loopback MCP server.
        let read_args = json!({ "path": write_path });
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_thought_chunk",
                "content": { "type": "text", "text": "reading back" }
            }),
        );
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_read",
                "title": "axo/read",
                "kind": "read",
                "status": "in_progress",
                "rawInput": read_args
            }),
        );
        let read_out = mcp
            .call_tool("read", read_args)
            .await
            .map_err(|err| (-32603, err))?;
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_read",
                "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text", "text": read_out } }]
            }),
        );

        // Round 3: bash(async) via MCP -> bg_1.
        let bash_args = json!({ "command": "sleep 0.15 && echo bg-done", "async": true });
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_bash",
                "title": "axo/bash",
                "kind": "execute",
                "status": "in_progress",
                "rawInput": bash_args
            }),
        );
        let bash_out = mcp
            .call_tool("bash", bash_args)
            .await
            .map_err(|err| (-32603, err))?;
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_bash",
                "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text", "text": bash_out } }]
            }),
        );

        // Round 4 (same session/prompt!): wait for bg_1 via MCP.
        let wait_args = json!({ "jobs": ["bg_1"], "timeout": 10 });
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_wait",
                "title": "axo/wait",
                "kind": "other",
                "status": "in_progress",
                "rawInput": wait_args
            }),
        );
        let wait_out = mcp
            .call_tool("wait", wait_args)
            .await
            .map_err(|err| (-32603, err))?;
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_wait",
                "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text", "text": wait_out } }]
            }),
        );

        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "usage_update",
                "used": 4200,
                "size": 128000
            }),
        );
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": format!("all rounds done: {wait_out}") }
            }),
        );
        if let Some(sess) = state.lock().unwrap().sessions.get_mut(&session_id) {
            sess.mcp = Some(mcp.clone());
        }
        state.lock().unwrap().last_mcp = Some(mcp);
        Ok(json!({
            "stopReason": "end_turn",
            "usage": {
                "inputTokens": 100,
                "outputTokens": 50,
                "totalTokens": 150
            }
        }))
    } else if prompt_text.contains("scenario:permissions_and_fs") {
        let perm_options = json!([
            { "optionId": "allow_once", "name": "Allow once", "kind": "allow_once" },
            { "optionId": "reject_once", "name": "Reject once", "kind": "reject_once" }
        ]);
        let mcp_perm = call_client(
            state,
            out_tx,
            "session/request_permission",
            json!({
                "sessionId": session_id,
                "toolCall": { "toolCallId": "p1", "title": "axo/read", "kind": "read" },
                "options": perm_options
            }),
        )
        .await;
        let mcp_selected = mcp_perm["result"]["outcome"]["optionId"]
            .as_str()
            .unwrap_or("none")
            .to_owned();

        let builtin_perm = call_client(
            state,
            out_tx,
            "session/request_permission",
            json!({
                "sessionId": session_id,
                "toolCall": { "toolCallId": "p2", "title": "shell_exec", "kind": "execute" },
                "options": perm_options
            }),
        )
        .await;
        let builtin_selected = builtin_perm["result"]["outcome"]["optionId"]
            .as_str()
            .unwrap_or("none")
            .to_owned();

        let cb_file = cwd.join("cb.txt").to_string_lossy().into_owned();
        let write_resp = call_client(
            state,
            out_tx,
            "fs/write_text_file",
            json!({
                "sessionId": session_id,
                "path": cb_file,
                "content": "first-line\nsecond-line\nthird-line\n"
            }),
        )
        .await;
        if write_resp.get("error").is_some() {
            return Err((-32603, format!("fs/write_text_file failed: {write_resp}")));
        }

        let read_resp = call_client(
            state,
            out_tx,
            "fs/read_text_file",
            json!({
                "sessionId": session_id,
                "path": cb_file,
                "line": 2,
                "limit": 1
            }),
        )
        .await;
        let line2 = read_resp["result"]["content"]
            .as_str()
            .unwrap_or("")
            .to_owned();

        let term_create = call_client(
            state,
            out_tx,
            "terminal/create",
            json!({
                "sessionId": session_id,
                "command": "echo",
                "args": ["term-hello"],
                "cwd": cwd
            }),
        )
        .await;
        let term_id = term_create["result"]["terminalId"]
            .as_str()
            .ok_or((-32603, format!("terminal/create failed: {term_create}")))?
            .to_owned();
        let term_wait = call_client(
            state,
            out_tx,
            "terminal/wait_for_exit",
            json!({ "sessionId": session_id, "terminalId": term_id }),
        )
        .await;
        let exit_code = term_wait["result"]["exitCode"].as_u64().unwrap_or(99);
        let term_out = call_client(
            state,
            out_tx,
            "terminal/output",
            json!({ "sessionId": session_id, "terminalId": term_id }),
        )
        .await;
        let out_text = term_out["result"]["output"]
            .as_str()
            .unwrap_or("")
            .trim()
            .to_owned();
        let _ = call_client(
            state,
            out_tx,
            "terminal/release",
            json!({ "sessionId": session_id, "terminalId": term_id }),
        )
        .await;

        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "text",
                    "text": format!("mcp_perm={mcp_selected} builtin_perm={builtin_selected} fs_line2={line2} term_exit={exit_code} term_out={out_text}")
                }
            }),
        );
        Ok(json!({ "stopReason": "end_turn" }))
    } else if prompt_text.contains("scenario:side_error") {
        Err((-32603, "synthetic side failure".to_owned()))
    } else if prompt_text.contains("scenario:side_echo_config") {
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "text",
                    "text": format!("session={session_id} model={model} thought={thought}")
                }
            }),
        );
        Ok(json!({ "stopReason": "end_turn" }))
    } else if prompt_text.contains("scenario:late_axo_flip") {
        let mut mcp = mcp.ok_or((-32603, "no MCP connection".to_owned()))?;
        let late_path = cwd.join("late.txt").to_string_lossy().into_owned();
        let write_args = json!({ "path": late_path, "content": "late-ok\n" });
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_late",
                "title": "pending_tool",
                "kind": "other",
                "status": "in_progress"
            }),
        );
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_late",
                "title": "axo/write",
                "rawInput": write_args
            }),
        );
        let write_out = mcp
            .call_tool("write", write_args)
            .await
            .map_err(|err| (-32603, err))?;
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_late",
                "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text", "text": write_out } }]
            }),
        );
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "late flip done" }
            }),
        );
        if let Some(sess) = state.lock().unwrap().sessions.get_mut(&session_id) {
            sess.mcp = Some(mcp.clone());
        }
        state.lock().unwrap().last_mcp = Some(mcp);
        Ok(json!({ "stopReason": "end_turn" }))
    } else if prompt_text.contains("scenario:drop_thought_option") {
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "config_option_update",
                "configOptions": [
                    {
                        "id": "model",
                        "name": "Model",
                        "category": "model",
                        "type": "select",
                        "currentValue": model,
                        "options": [
                            { "value": "alpha", "name": "Alpha Model" },
                            { "value": "beta", "name": "Beta Model" }
                        ]
                    }
                ]
            }),
        );
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "thought dropped" }
            }),
        );
        Ok(json!({ "stopReason": "end_turn" }))
    } else if prompt_text.contains("scenario:side") {
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "session_info_update",
                "title": "SHOULD NOT OVERWRITE MAIN TITLE"
            }),
        );
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "side-chunk-1 " }
            }),
        );
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "side-chunk-2" }
            }),
        );
        Ok(json!({
            "stopReason": "end_turn",
            "usage": { "inputTokens": 7, "outputTokens": 5, "totalTokens": 12 }
        }))
    } else if prompt_text.contains("scenario:hang_no_reply") {
        std::future::pending::<()>().await;
        unreachable!()
    } else if prompt_text.contains("scenario:hang_cancel") {
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": "partial before abort" }
            }),
        );
        cancel.cancelled().await;
        Ok(json!({ "stopReason": "cancelled" }))
    } else if prompt_text.contains("scenario:detach_ask") {
        let mut mcp = mcp.ok_or((-32603, "no MCP connection".to_owned()))?;
        let ask_args = json!({
            "blocks": [{
                "type": "choice",
                "id": "pick",
                "question": "Pick one?",
                "options": [
                    { "label": "Alpha" },
                    { "label": "Beta" }
                ]
            }]
        });
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call",
                "toolCallId": "tc_detach_ask",
                "title": "axo/ask",
                "kind": "other",
                "status": "in_progress",
                "rawInput": ask_args
            }),
        );
        // Simulate a strict 200ms harness MCP tool-call timeout (like agy's 180s limit).
        let ask_out =
            tokio::time::timeout(Duration::from_millis(200), mcp.call_tool("ask", ask_args))
                .await
                .map_err(|_| (-32603, "MCP tool call timed out at 200ms".to_owned()))?
                .map_err(|err| (-32603, err))?;
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_detach_ask",
                "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text", "text": ask_out } }]
            }),
        );
        if let Some(sess) = state.lock().unwrap().sessions.get_mut(&session_id) {
            sess.mcp = Some(mcp.clone());
        }
        state.lock().unwrap().last_mcp = Some(mcp);
        // Simulate the `PreInvocation` hook boundary: signal detachment and wait for the test's
        // hook bridge to call `request_continuation` before terminating Wave 0.
        if let Ok(dir) = std::env::var("FAKE_ACP_STATE_DIR") {
            let dir = PathBuf::from(dir);
            let _ = std::fs::write(dir.join("ask_detached"), "");
            let release = dir.join("release_wave_0");
            for _ in 0..1000 {
                if release.exists() || cancel.is_cancelled() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        Ok(json!({ "stopReason": "end_turn" }))
    } else if prompt_text.contains("scenario:detach_late_structured") {
        let mut mcp = mcp.ok_or((-32603, "no MCP connection".to_owned()))?;
        let call_fut = tokio::time::timeout(
            Duration::from_millis(200),
            mcp.call_tool("slow_structured", json!({})),
        );
        let notify_fut = async {
            // Delay the ACP `tool_call` notification so MCP `resolve` runs first and places
            // its minted `call_<uuid>` into `unmatched_mcp`.
            tokio::time::sleep(Duration::from_millis(40)).await;
            send_update(
                out_tx,
                &session_id,
                json!({
                    "sessionUpdate": "tool_call",
                    "toolCallId": "tc_late_detach",
                    "title": "axo/slow_structured",
                    "kind": "other",
                    "status": "in_progress",
                    "rawInput": {}
                }),
            );
        };
        let (out_res, ()) = tokio::join!(call_fut, notify_fut);
        let out = out_res
            .map_err(|_| (-32603, "MCP tool call timed out at 200ms".to_owned()))?
            .map_err(|err| (-32603, err))?;
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "tool_call_update",
                "toolCallId": "tc_late_detach",
                "status": "completed",
                "content": [{ "type": "content", "content": { "type": "text", "text": out } }]
            }),
        );
        if let Some(sess) = state.lock().unwrap().sessions.get_mut(&session_id) {
            sess.mcp = Some(mcp.clone());
        }
        state.lock().unwrap().last_mcp = Some(mcp);
        Ok(json!({ "stopReason": "end_turn" }))
    } else if prompt_text.contains("Output/media returned by your tool call(s) above") {
        let picked = if prompt_text.contains("Beta") {
            "Beta"
        } else if prompt_text.contains("Alpha") {
            "Alpha"
        } else if prompt_text.contains("{\"ok\":42}") {
            "ok42"
        } else {
            "unknown"
        };
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": { "type": "text", "text": format!("continued:{picked}") }
            }),
        );
        Ok(json!({ "stopReason": "end_turn" }))
    } else if prompt_text.contains("scenario:echo_env_cwd") {
        let token = std::env::var("FAKE_HOOK_BRIDGE_TOKEN").unwrap_or_default();
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "text",
                    "text": format!("cwd={} hook_token={token}", cwd.display())
                }
            }),
        );
        Ok(json!({ "stopReason": "end_turn" }))
    } else if let Some(step_id) = prompt_text
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("scenario:step:"))
    {
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "messageId": step_id,
                "content": {
                    "type": "text",
                    "text": format!("ack:{step_id} session={session_id}")
                }
            }),
        );
        Ok(json!({ "stopReason": "end_turn" }))
    } else {
        let mut seed_summary = String::new();
        if let Some(mcp_conn) = mcp.as_mut() {
            let seed_path = cwd.join("seed.txt");
            if seed_path.exists()
                && let Ok(text) = mcp_conn
                    .call_tool("read", json!({ "path": seed_path.to_string_lossy() }))
                    .await
            {
                seed_summary = format!(" seed={}", text.trim());
            }
            if let Some(sess) = state.lock().unwrap().sessions.get_mut(&session_id) {
                sess.mcp = Some(mcp_conn.clone());
            }
            state.lock().unwrap().last_mcp = Some(mcp_conn.clone());
        }
        send_update(
            out_tx,
            &session_id,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": {
                    "type": "text",
                    "text": format!("session={session_id} resumed={resumed} model={model} thought={thought}{seed_summary}")
                }
            }),
        );
        Ok(json!({ "stopReason": "end_turn" }))
    };

    state.lock().unwrap().active_cancels.remove(&session_id);
    result
}
