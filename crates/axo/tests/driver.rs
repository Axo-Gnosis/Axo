use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axo::{
    AcceptResultOptions, ActiveModel, ChangeScope, CompletionRequest, DeliveryMode, DriverAnswer,
    DriverCompleteRequest, DriverInitContext, DriverModel, DriverRun, DriverSideRequest, Entry,
    EntryId, Error, GuidanceOptions, HandoffOutcome, HandoffRequest, HostDelivery, HostMessage,
    MidTurnAck, ModeResult, ModeSpec, RecoveryPolicy, Registrations, RequestedTarget, RestoreFile,
    RestoreRequest, RestoreResult, RunCancel, SelectionSkip, SessionBackend, SessionCapabilities,
    SessionDriver, SessionDriverFactory, SessionEvent, SessionOptions, SideRequest, SideUpdate,
    SkipReason, ToolInvocationStyle,
};
use axo_agent::{AgentMessage, CancelReason, QueuedMessage, RunOutcome};
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{
    ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, JsonMap, Message, ScriptedTurn,
    ServiceTier, StopReason, ThinkingLevel, ToolCall, ToolResultMessage, Usage, UserBlock, now_ms,
};
use serde_json::{Value, json};
use tokio::sync::{Notify, broadcast};
use tokio_util::sync::CancellationToken;

use crate::common::{self, options, within};

fn section(name: &str, body: &str) -> (String, Option<String>) {
    (name.into(), Some(body.into()))
}

fn drain(events: &mut broadcast::Receiver<Arc<SessionEvent>>) -> Vec<Arc<SessionEvent>> {
    let mut out = Vec::new();
    while let Ok(event) = events.try_recv() {
        out.push(event);
    }
    out
}

fn json_args(value: Value) -> JsonMap {
    value.as_object().cloned().unwrap_or_default()
}

fn driver_model(driver: &str, id: &str) -> DriverModel {
    DriverModel {
        driver: driver.into(),
        id: id.into(),
        name: format!("{driver} {id}"),
        context_window: Some(128_000),
        thinking_levels: vec![
            ThinkingLevel::Off,
            ThinkingLevel::Medium,
            ThinkingLevel::High,
        ],
    }
}

#[tokio::test]
async fn driven_session_end_to_end_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let base_opts = options(dir.path());
    let work = base_opts.cwd.clone();
    let target = work.join("notes.txt");
    std::fs::write(&target, "original\n").unwrap();
    let sub = work.join("sub");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(sub.join("AGENTS.md"), "Subdirectory rule.\n").unwrap();
    std::fs::write(sub.join("item.txt"), "nested item\n").unwrap();

    let host = common::host(
        dir.path(),
        vec![ScriptedTurn::Reply(reply_text("side answer"))],
    )
    .await;

    host.config.set_project(&work, Default::default());
    let mut opts = base_opts;
    opts.project_access = Some(axo::ProjectAccess::Trust);
    opts.backend = Some(SessionBackend::Driven);
    opts.model = None;
    opts.host.definitions.modes.push(ModeSpec {
        name: "plan".into(),
        description: "Plan work".into(),
        body: "Produce a plan.".into(),
        result: Some(ModeResult {
            schema: json!({"type": "object", "properties": {"plan": {"type": "string"}}, "required": ["plan"]}),
            review: true,
            then: Some("Implement the plan.".into()),
        }),
        ..Default::default()
    });
    let session = host.axo.create_session(opts).await.unwrap();

    assert_eq!(session.backend(), SessionBackend::Driven);
    assert_eq!(session.capabilities(), SessionCapabilities::driven());
    assert!(session.model().is_none());
    assert!(session.thinking().is_none());
    assert!(session.service_tier().is_none());
    assert!(session.effective_service_tier().is_none());
    assert!(session.attach(None).await.live.context.is_none());
    assert!(
        !session.path().exists(),
        "Driven session file stays lazy until first durable entry"
    );

    // Unsupported turn/maintenance operations fail BEFORE writing Entry::Submission.
    assert!(matches!(
        session.prompt("hello").await,
        Err(Error::UnsupportedByBackend { capability, backend })
            if capability == "prompt" && backend == "driven"
    ));
    assert!(matches!(
        session.steer("hello").await,
        Err(Error::UnsupportedByBackend { capability, backend })
            if capability == "steer" && backend == "driven"
    ));
    assert!(matches!(
        session.follow_up("hello").await,
        Err(Error::UnsupportedByBackend { capability, backend })
            if capability == "follow_up" && backend == "driven"
    ));
    assert!(matches!(
        session
            .post(HostMessage {
                custom_type: "host:note".into(),
                text: "note".into(),
                display: true,
                delivery: HostDelivery::Quiet,
            })
            .await,
        Err(Error::UnsupportedByBackend { capability, backend })
            if capability == "post" && backend == "driven"
    ));
    assert!(matches!(
        session.compact(None).await,
        Err(Error::UnsupportedByBackend { capability, .. }) if capability == "compact"
    ));
    assert!(matches!(
        session.shake(axo::ShakeMode::Elide).await,
        Err(Error::UnsupportedByBackend { capability, .. }) if capability == "shake"
    ));
    assert!(matches!(
        session.navigate(None, Default::default()).await,
        Err(Error::UnsupportedByBackend { capability, .. }) if capability == "navigate"
    ));
    assert!(matches!(
        session
            .side(SideRequest {
                prompt: "what happened?".into(),
                ..Default::default()
            })
            .await,
        Err(Error::UnsupportedByBackend { capability, backend })
            if capability == "side" && backend == "driven"
    ));
    assert!(
        !session.path().exists(),
        "rejected Driven operations must not dirty or create the journal"
    );

    // Command catalog hides unsupported built-ins on Driven, keeping modes.
    let command_names: Vec<_> = session.commands().into_iter().map(|cmd| cmd.name).collect();
    for hidden in ["compact", "shake", "model", "thinking", "tier", "navigate"] {
        assert!(
            !command_names.contains(&hidden.to_owned()),
            "{command_names:?}"
        );
    }
    assert!(command_names.contains(&"plan".to_owned()));

    // Tool catalog & guidance for PullOnly delivery.
    let tools = session.tools_for(DeliveryMode::PullOnly);
    for nested_only in ["read", "bash", "grep", "find", "wait", "spawn"] {
        let info = tools
            .iter()
            .find(|tool| tool.name == nested_only)
            .unwrap_or_else(|| panic!("missing tool {nested_only}"));
        assert!(
            info.output_schema.is_none(),
            "{nested_only} must not advertise top-level output_schema"
        );
        assert!(
            info.nested_output_schema.is_some(),
            "{nested_only} should still advertise nested_output_schema"
        );
    }
    let bash = tools.iter().find(|t| t.name == "bash").unwrap();
    assert!(!bash.description.contains("automatically"));
    assert!(bash.description.contains("wait"));

    let guidance = session.guidance(GuidanceOptions {
        delivery: DeliveryMode::PullOnly,
        invocation: ToolInvocationStyle::Direct,
        include_tools: true,
        include_system: true,
    });
    assert!(
        guidance.sections.contains_key("cwd"),
        "keys: {:?}",
        guidance.sections.keys().collect::<Vec<_>>()
    );
    assert!(guidance.sections.contains_key("tools"));
    assert!(
        !guidance.sections["cwd"].starts_with("<cwd>"),
        "SessionGuidance sections must be unwrapped"
    );
    let rendered = guidance.render();
    assert!(rendered.contains(&*work.to_string_lossy()));

    // Read then write via call_tool lazily creates the journal with Entry::HostToolCall.
    let read_out = within(session.call_tool(
        "read",
        json_args(json!({"path": target.to_string_lossy()})),
        CancellationToken::new(),
    ))
    .await
    .unwrap();
    assert!(!read_out.is_error);
    assert!(
        session.path().exists(),
        "first HostToolCall persists session"
    );
    assert!(matches!(*read_out.entry.entry, Entry::HostToolCall { .. }));

    // Also read nested file to trigger NestedContext loading of sub/AGENTS.md.
    let nested_read = within(session.call_tool(
        "read",
        json_args(json!({"path": sub.join("item.txt").to_string_lossy()})),
        CancellationToken::new(),
    ))
    .await
    .unwrap();
    let nested_text: String = nested_read
        .content
        .iter()
        .filter_map(UserBlock::as_text)
        .collect();
    assert!(nested_text.contains("Subdirectory rule."), "{nested_text}");

    let write_out = within(session.call_tool(
        "write",
        json_args(json!({"path": target.to_string_lossy(), "content": "updated\n"})),
        CancellationToken::new(),
    ))
    .await
    .unwrap();
    assert!(!write_out.is_error);
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "updated\n");

    // Reopen Driven session: FileLedger freshness and NestedContext both survive reopen.
    let path = session.path().to_path_buf();
    session.shutdown().await;
    drop(session);

    let mut reopen_opts = options(dir.path());
    reopen_opts.project_access = Some(axo::ProjectAccess::Trust);
    reopen_opts.model = None;
    reopen_opts.host.definitions.modes.push(ModeSpec {
        name: "plan".into(),
        description: "Plan work".into(),
        body: "Produce a plan.".into(),
        result: Some(ModeResult {
            schema: json!({"type": "object", "properties": {"plan": {"type": "string"}}, "required": ["plan"]}),
            review: true,
            then: Some("Implement the plan.".into()),
        }),
        ..Default::default()
    });
    let reopened = host.axo.open_session(&path, reopen_opts).await.unwrap();
    assert_eq!(reopened.backend(), SessionBackend::Driven);

    // Replace works immediately without re-reading because FileLedger restored from HostToolCall.
    let write_two = within(reopened.call_tool(
        "write",
        json_args(json!({"path": target.to_string_lossy(), "content": "after-reopen\n"})),
        CancellationToken::new(),
    ))
    .await
    .unwrap();
    assert!(!write_two.is_error, "{write_two:?}");
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "after-reopen\n");

    // Re-reading sub/item.txt does NOT re-inject sub/AGENTS.md because NestedContext restored from HostToolCall.
    let nested_again = within(reopened.call_tool(
        "read",
        json_args(json!({"path": sub.join("item.txt").to_string_lossy()})),
        CancellationToken::new(),
    ))
    .await
    .unwrap();
    let again_text: String = nested_again
        .content
        .iter()
        .filter_map(UserBlock::as_text)
        .collect();
    assert!(!again_text.contains("Subdirectory rule."), "{again_text}");

    // collect_changes + restore_files work over Entry::HostToolCall!
    let collected = reopened
        .collect_changes(ChangeScope::Session)
        .await
        .unwrap();
    assert_eq!(collected.squashed.len(), 1);
    assert_eq!(collected.squashed[0].mutations, 2);
    let revert = RestoreFile::revert(&collected.squashed[0]).expect("revertable change");
    let restored = reopened
        .restore_files(RestoreRequest {
            files: vec![revert],
            force: false,
        })
        .await
        .unwrap();
    assert!(matches!(restored, RestoreResult::Applied { .. }));
    assert_eq!(std::fs::read_to_string(&target).unwrap(), "original\n");

    // Explicit native model side() works on Driven and serializes HostToolCall in excerpt.
    let side = within(reopened.side(SideRequest {
        prompt: "What file was edited?".into(),
        model: Some("test/m".into()),
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(side.text, "side answer");
    let side_req = host.api.requests();
    let serialized = serde_json::to_string(side_req[0].transcript.messages()).unwrap();
    assert!(serialized.contains("notes.txt"), "{serialized}");

    // Fork preserves Driven backend and snapshot blobs referenced by HostToolCall.
    let leaf = EntryId(
        reopened
            .attach(None)
            .await
            .missed
            .last()
            .unwrap()
            .entry
            .id()
            .unwrap()
            .to_owned(),
    );
    let forked = reopened.fork(&leaf).await.unwrap().session;
    assert_eq!(forked.backend(), SessionBackend::Driven);
    let fork_changes = forked.collect_changes(ChangeScope::Session).await.unwrap();
    assert!(!fork_changes.changes.is_empty());
    let blob_sha = fork_changes.changes[0]
        .change
        .after
        .as_ref()
        .unwrap()
        .sha256
        .clone();
    assert!(!forked.read_snapshot(&blob_sha).await.unwrap().is_empty());
    forked.shutdown().await;

    // Reviewed ModeYield + accept_result works on Driven without starting a prompt run.
    reopened.set_mode(Some("plan")).await.unwrap();
    let mut events = reopened.subscribe();
    let yielded = within(reopened.call_tool(
        "yield",
        json_args(json!({"plan": "Step 1"})),
        CancellationToken::new(),
    ))
    .await
    .unwrap();
    assert!(!yielded.is_error);
    assert!(yielded.end_run);
    let pending = reopened
        .attach(None)
        .await
        .live
        .pending_result
        .expect("pending reviewed result");
    assert_eq!(pending.mode, "plan");
    assert_eq!(pending.result, json!({"plan": "Step 1"}));
    let saw_mode_result = drain(&mut events)
        .into_iter()
        .any(|event| matches!(&*event, SessionEvent::ModeResult { .. }));
    assert!(saw_mode_result, "HostToolCall(yield) must emit ModeResult");
    reopened
        .accept_result(&pending.call_id, AcceptResultOptions::default())
        .await
        .unwrap();
    assert!(reopened.mode().is_none());
    assert!(reopened.attach(None).await.live.pending_result.is_none());

    // Pack and unpack preserves Driven backend and remaps HostToolCall file paths.
    let archive = dir.path().join("driven.tar.gz");
    host.axo.pack_session(&path, &archive).await.unwrap();
    let moved_cwd = tempfile::tempdir().unwrap();
    let unpacked = host
        .axo
        .unpack_session(&archive, moved_cwd.path())
        .await
        .unwrap();
    let (header, unpacked_entries) = host.axo.open_session_read(&unpacked.path).await.unwrap();
    assert_eq!(header.backend, SessionBackend::Driven);
    let remapped_path = moved_cwd.path().join("notes.txt");
    let has_remapped = unpacked_entries.iter().any(|seq| {
        if let Entry::HostToolCall { details, .. } = &*seq.entry {
            details
                .as_ref()
                .is_some_and(|d| d.to_string().contains(&*remapped_path.to_string_lossy()))
        } else {
            false
        }
    });
    assert!(
        has_remapped,
        "unpack must remap HostToolCall details.files paths"
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn accept_result_latches_setup_immediately_despite_host_claim() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id": "m"}, {"id": "planner"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(axo_ai::testing::reply_tool_calls(&[(
                "y1",
                "yield",
                json!({"plan": "do it"}),
            )])),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;
    let mut opts = options(dir.path());
    opts.host.definitions.modes.push(ModeSpec {
        name: "plan".into(),
        description: "Plan".into(),
        body: "Plan.".into(),
        model: Some("test/planner".into()),
        result: Some(ModeResult {
            schema: json!({"type": "object", "properties": {"plan": {"type": "string"}}, "required": ["plan"]}),
            review: true,
            then: None,
        }),
        ..Default::default()
    });
    let session = host.axo.create_session(opts).await.unwrap();
    session.set_mode(Some("plan")).await.unwrap();
    assert_eq!(
        session.setup().effective.model.as_ref().unwrap().id(),
        "planner"
    );
    within(session.prompt("make a plan")).await.unwrap();
    let pending = session
        .attach(None)
        .await
        .live
        .pending_result
        .expect("pending reviewed result");

    // accept_result holds Claim (activity.running == true) while calling exit_mode,
    // which MUST still latch immediately because no turn run is active (!run_active).
    session
        .accept_result(&pending.call_id, AcceptResultOptions::default())
        .await
        .unwrap();
    let setup = session.setup();
    assert_eq!(setup.selected, setup.effective);
    assert_eq!(setup.effective.mode, None);
    assert_eq!(setup.effective.model.as_ref().unwrap().id(), "m");
    session.shutdown().await;
}

// ---------------------------------------------------------------------------
// In-process fake SessionDriver for testing the full driver contract
// ---------------------------------------------------------------------------

#[derive(Clone, Default)]
struct FakeDriverState {
    set_model_calls: Arc<Mutex<Vec<String>>>,
    set_thinking_calls: Arc<Mutex<Vec<ThinkingLevel>>>,
    shutdown_count: Arc<AtomicUsize>,
    fork_calls: Arc<AtomicUsize>,
    resumed_states: Arc<Mutex<Vec<Option<Value>>>>,
    steer_notified: Arc<Notify>,
    steer_notify_count: Arc<AtomicUsize>,
    setup_notify_count: Arc<AtomicUsize>,
    seen_inputs: Arc<Mutex<Vec<Vec<String>>>>,
    cancel_reasons: Arc<Mutex<Vec<Option<CancelReason>>>>,
    mode: Arc<Mutex<FakeRunMode>>,
    /// Answers for `complete`, in order; `None` or running out fails the request.
    completions: Arc<Mutex<VecDeque<Option<String>>>>,
    /// `compacted_context` as each new external conversation saw it.
    seeds: Arc<Mutex<Vec<Option<String>>>>,
    deleted: Arc<Mutex<Vec<Value>>>,
    /// Input tokens each reply reports on top of 10; compaction measures the context by it.
    extra_input: Arc<AtomicUsize>,
}

#[derive(Clone, Default)]
enum FakeRunMode {
    #[default]
    SimpleReply,
    /// Executes `bash(async: true)` in round 1, then `wait` in round 2 of the same run.
    AsyncBashThenWait,
    /// Executes round 1, pauses on `reached_mid` until `resume_mid` fires, then peeks & acks steer.
    SteerMidTurn {
        reached_mid: Arc<Notify>,
        resume_mid: Arc<Notify>,
    },
    /// Saves driver state with `last_dispatched_submission_id`, signals `started`, then waits for cancel.
    HangUntilCancel {
        started: Arc<Notify>,
        save_dispatched: bool,
    },
}

struct FakeDriverFactory {
    id: String,
    models: Vec<DriverModel>,
    caps: SessionCapabilities,
    state: FakeDriverState,
}

impl FakeDriverFactory {
    fn new(id: &str) -> Self {
        Self {
            id: id.into(),
            models: vec![driver_model(id, "alpha"), driver_model(id, "beta")],
            caps: SessionCapabilities {
                can_prompt: true,
                can_steer_mid_turn: true,
                can_compact: false,
                can_shake: false,
                can_navigate: false,
                can_fork_leaf: true,
                can_fork_at_entry: false,
                can_side: true,
                can_resume: true,
                can_switch_model: true,
                can_switch_thinking: true,
                can_switch_tier: false,
            },
            state: FakeDriverState::default(),
        }
    }
}

#[async_trait]
impl SessionDriverFactory for FakeDriverFactory {
    fn id(&self) -> &str {
        &self.id
    }

    fn display_name(&self) -> &str {
        "Fake Driver"
    }

    fn models(&self) -> Vec<DriverModel> {
        self.models.clone()
    }

    async fn create(&self, cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, Error> {
        let current = cx
            .initial_model_id()
            .and_then(|id| self.models.iter().find(|m| m.id == id).cloned())
            .unwrap_or_else(|| self.models[0].clone());
        self.state
            .seeds
            .lock()
            .unwrap()
            .push(cx.compacted_context());
        Ok(Arc::new(FakeDriver {
            id: self.id.clone(),
            cx,
            caps: self.caps,
            models: self.models.clone(),
            current_model: Mutex::new(current),
            state: self.state.clone(),
        }))
    }

    async fn resume(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, Error> {
        self.state.resumed_states.lock().unwrap().push(saved_state);
        self.create(cx).await
    }

    async fn complete(
        &self,
        _req: DriverCompleteRequest,
        _on_delta: Arc<dyn Fn(String) + Send + Sync>,
        _cancel: CancellationToken,
    ) -> Result<DriverAnswer, Error> {
        let next = self.state.completions.lock().unwrap().pop_front();
        let text = next
            .flatten()
            .ok_or_else(|| Error::Side("completion failed".into()))?;
        Ok(DriverAnswer {
            text,
            usage: Usage {
                input: 7,
                output: 2,
                ..Usage::default()
            },
            model_id: None,
        })
    }

    async fn delete_session(&self, saved_state: Value) -> Result<(), Error> {
        self.state.deleted.lock().unwrap().push(saved_state);
        Ok(())
    }
}

struct FakeDriver {
    id: String,
    cx: DriverInitContext,
    caps: SessionCapabilities,
    models: Vec<DriverModel>,
    current_model: Mutex<DriverModel>,
    state: FakeDriverState,
}

impl FakeDriver {
    fn assistant(&self, content: Vec<AssistantBlock>, stop_reason: StopReason) -> AssistantMessage {
        let model = self.current_model.lock().unwrap().clone();
        AssistantMessage {
            content,
            api: ApiKind::ProviderEncoded,
            provider: self.id.clone(),
            model: model.id,
            response_model: None,
            response_id: None,
            provider_thinking_level: None,
            thinking_level: None,
            service_tier: ServiceTier::Standard,
            usage: Usage {
                input: 10 + self.state.extra_input.load(Ordering::Acquire) as u64,
                output: 5,
                ..Usage::default()
            },
            stop_reason,
            error_message: None,
            failure: None,
            raw_stop_reason: None,
            timestamp: now_ms(),
            duration_ms: Some(1),
        }
    }
}

#[async_trait]
impl SessionDriver for FakeDriver {
    fn capabilities(&self) -> SessionCapabilities {
        self.caps
    }

    fn initial_model(&self) -> Option<DriverModel> {
        Some(self.current_model.lock().unwrap().clone())
    }

    fn initial_thinking(&self) -> Option<ThinkingLevel> {
        Some(ThinkingLevel::Medium)
    }

    fn available_models(&self) -> Vec<DriverModel> {
        self.models.clone()
    }

    fn available_thinking(&self) -> Vec<ThinkingLevel> {
        vec![
            ThinkingLevel::Off,
            ThinkingLevel::Medium,
            ThinkingLevel::High,
        ]
    }

    async fn run(
        &self,
        run: Arc<DriverRun>,
        input: Vec<QueuedMessage>,
        cancel: RunCancel,
    ) -> Result<RunOutcome, Error> {
        let texts: Vec<String> = input
            .iter()
            .map(|msg| match &msg.message {
                AgentMessage::Llm(Message::User(u)) => {
                    u.content.iter().filter_map(UserBlock::as_text).collect()
                }
                _ => "<other>".into(),
            })
            .collect();
        self.state.seen_inputs.lock().unwrap().push(texts);
        let first_sub_id = input.first().and_then(|m| m.id.clone());

        let mode = self.state.mode.lock().unwrap().clone();
        match mode {
            FakeRunMode::SimpleReply => {
                run.commit_user_messages(input).await?;
                let partial = self.assistant(Vec::new(), StopReason::Stop);
                run.emit_assistant_start(partial);
                run.emit_assistant_delta(AssistantEvent::TextDelta {
                    content_index: 0,
                    delta: "driver ok".into(),
                });
                let reply = self.assistant(
                    vec![AssistantBlock::Text {
                        text: "driver ok".into(),
                        text_signature: None,
                    }],
                    StopReason::Stop,
                );
                run.commit_round(reply, Vec::new()).await?;
                self.cx.set_context_usage(12_345, 128_000);
                Ok(RunOutcome::Done)
            }
            FakeRunMode::AsyncBashThenWait => {
                run.commit_user_messages(input).await?;
                // Round 1: launch background bash command via axo tool runtime.
                let bash_args = json_args(json!({"command": "echo bg-ok", "async": true}));
                let out1 = run
                    .execute_tool(
                        "c1".into(),
                        "bash".into(),
                        bash_args.clone(),
                        cancel.token().clone(),
                    )
                    .await?;
                assert!(!out1.output.is_error, "{out1:?}");
                let assistant1 = self.assistant(
                    vec![AssistantBlock::ToolCall(ToolCall {
                        id: "c1".into(),
                        name: "bash".into(),
                        arguments: bash_args,
                        arguments_error: None,
                        thought_signature: None,
                    })],
                    StopReason::ToolUse,
                );
                let result1 = ToolResultMessage {
                    tool_call_id: "c1".into(),
                    tool_name: "bash".into(),
                    content: out1.output.content.clone(),
                    details: None, // commit_round must merge cached details from execute_tool!
                    is_error: out1.output.is_error,
                    timestamp: now_ms(),
                    duration_ms: None,
                };
                run.commit_round(assistant1, vec![result1]).await?;

                // Round 2 (same run!): wait for bg_1 — works ONLY because JobReceipt settled immediately!
                let wait_args = json_args(json!({"jobs": ["bg_1"], "timeout": 10}));
                let out2 = run
                    .execute_tool(
                        "c2".into(),
                        "wait".into(),
                        wait_args.clone(),
                        cancel.token().clone(),
                    )
                    .await?;
                assert!(!out2.output.is_error, "{out2:?}");
                let wait_text: String = out2
                    .output
                    .content
                    .iter()
                    .filter_map(UserBlock::as_text)
                    .collect();
                assert!(wait_text.contains("bg-ok"), "wait missed bg_1: {wait_text}");
                let assistant2 = self.assistant(
                    vec![AssistantBlock::ToolCall(ToolCall {
                        id: "c2".into(),
                        name: "wait".into(),
                        arguments: wait_args,
                        arguments_error: None,
                        thought_signature: None,
                    })],
                    StopReason::ToolUse,
                );
                let result2 = ToolResultMessage {
                    tool_call_id: "c2".into(),
                    tool_name: "wait".into(),
                    content: out2.output.content.clone(),
                    details: None,
                    is_error: out2.output.is_error,
                    timestamp: now_ms(),
                    duration_ms: None,
                };
                run.commit_round(assistant2, vec![result2]).await?;

                let final_reply = self.assistant(
                    vec![AssistantBlock::Text {
                        text: format!("waited: {wait_text}"),
                        text_signature: None,
                    }],
                    StopReason::Stop,
                );
                run.commit_round(final_reply, Vec::new()).await?;
                Ok(RunOutcome::Done)
            }
            FakeRunMode::SteerMidTurn {
                reached_mid,
                resume_mid,
            } => {
                run.commit_user_messages(input).await?;
                let bash_args = json_args(json!({"command": "echo step1"}));
                let out1 = run
                    .execute_tool(
                        "c1".into(),
                        "bash".into(),
                        bash_args.clone(),
                        cancel.token().clone(),
                    )
                    .await?;
                let assistant1 = self.assistant(
                    vec![AssistantBlock::ToolCall(ToolCall {
                        id: "c1".into(),
                        name: "bash".into(),
                        arguments: bash_args,
                        arguments_error: None,
                        thought_signature: None,
                    })],
                    StopReason::ToolUse,
                );
                let result1 = ToolResultMessage {
                    tool_call_id: "c1".into(),
                    tool_name: "bash".into(),
                    content: out1.output.content,
                    details: None,
                    is_error: out1.output.is_error,
                    timestamp: now_ms(),
                    duration_ms: None,
                };
                reached_mid.notify_one();
                resume_mid.notified().await;

                // Two-phase ACK: peek before commit_round, commit_round FIRST, then ack_mid_turn!
                let pending = run.peek_mid_turn();
                assert_eq!(pending.steers.len(), 1);
                let steer_ids = pending.steer_ids();
                // Peek did NOT remove the steer yet:
                assert_eq!(run.peek_mid_turn().steers.len(), 1);

                // Flush Round 1 first so call-result adjacency holds!
                run.commit_round(assistant1, vec![result1]).await?;
                let acked = run
                    .ack_mid_turn(MidTurnAck {
                        steer_ids,
                        latch_setup: true,
                        take_deliveries: true,
                    })
                    .await?;
                assert_eq!(acked.len(), 1);
                assert!(run.peek_mid_turn().steers.is_empty());

                let final_reply = self.assistant(
                    vec![AssistantBlock::Text {
                        text: "steered reply".into(),
                        text_signature: None,
                    }],
                    StopReason::Stop,
                );
                run.commit_round(final_reply, Vec::new()).await?;
                Ok(RunOutcome::Done)
            }
            FakeRunMode::HangUntilCancel {
                started,
                save_dispatched,
            } => {
                if save_dispatched {
                    self.cx
                        .save_state(json!({"thread": "t1"}), first_sub_id)
                        .await?;
                }
                started.notify_one();
                cancel.cancelled().await;
                let reason = cancel.reason();
                self.state.cancel_reasons.lock().unwrap().push(reason);
                Ok(RunOutcome::Aborted(reason.unwrap_or(CancelReason::User)))
            }
        }
    }

    fn notify_steer(&self) {
        self.state.steer_notify_count.fetch_add(1, Ordering::AcqRel);
        self.state.steer_notified.notify_one();
    }

    fn notify_setup_changed(&self) {
        self.state.setup_notify_count.fetch_add(1, Ordering::AcqRel);
    }

    async fn set_model(&self, model_id: &str) -> Result<DriverModel, Error> {
        self.state
            .set_model_calls
            .lock()
            .unwrap()
            .push(model_id.to_owned());
        let found = self
            .models
            .iter()
            .find(|m| m.id == model_id)
            .cloned()
            .ok_or_else(|| Error::ModelNotFound(format!("{}/{model_id}", self.id)))?;
        *self.current_model.lock().unwrap() = found.clone();
        Ok(found)
    }

    async fn set_thinking(&self, level: ThinkingLevel) -> Result<ThinkingLevel, Error> {
        self.state.set_thinking_calls.lock().unwrap().push(level);
        Ok(level)
    }

    async fn fork_leaf(&self, _target_cwd: &Path) -> Result<Value, Error> {
        self.state.fork_calls.fetch_add(1, Ordering::AcqRel);
        Ok(json!({"forkedThread": "t-fork-1"}))
    }

    async fn side(
        &self,
        request: &DriverSideRequest,
        on_delta: Arc<dyn Fn(String) + Send + Sync>,
        _cancel: CancellationToken,
    ) -> Result<DriverAnswer, Error> {
        on_delta("part1 ".into());
        on_delta("part2".into());
        Ok(DriverAnswer {
            text: format!("part1 part2 ({})", request.prompt),
            usage: Usage {
                input: 4,
                output: 3,
                ..Usage::default()
            },
            model_id: None,
        })
    }

    async fn reset_compacted(&self) -> Result<(), Error> {
        self.state
            .seeds
            .lock()
            .unwrap()
            .push(self.cx.compacted_context());
        Ok(())
    }

    async fn shutdown(&self) {
        self.state.shutdown_count.fetch_add(1, Ordering::AcqRel);
    }
}

async fn host_with_driver(
    dir: &Path,
    factory: Option<Arc<FakeDriverFactory>>,
    settings: Value,
) -> common::Host {
    let host = common::host_with(
        dir,
        json!([{"id": "m", "reasoning": true}]),
        settings,
        vec![ScriptedTurn::Reply(reply_text("native ok"))],
    )
    .await;
    if let Some(factory) = factory {
        host.axo.drivers().register(factory).unwrap();
    }
    host
}

#[tokio::test]
async fn target_resolver_and_cross_backend_guards() {
    let dir = tempfile::tempdir().unwrap();
    let factory = Arc::new(FakeDriverFactory::new("fake"));
    let state = factory.state.clone();
    let host = host_with_driver(
        dir.path(),
        Some(factory.clone()),
        json!({
            "defaultModel": "test/m",
            "modelRoles": {
                "ext": "fake/beta:medium"
            }
        }),
    )
    .await;
    let axo = &host.axo;

    // DriverRegistry rejects reserved or malformed driver ids.
    for bad in ["", "native", "driven", "a:b", "a/b", "a b"] {
        assert!(
            axo.drivers()
                .register(Arc::new(FakeDriverFactory::new(bad)))
                .is_err(),
            "driver id {bad:?} should be rejected"
        );
    }

    // Axo::stream and Axo::complete reject driver models.
    let driver_req = CompletionRequest {
        model: "fake/alpha".into(),
        messages: vec![],
        thinking: None,
        service_tier: None,
        max_tokens: None,
        temperature: None,
        tool_choice: None,
    };
    let err = axo
        .stream(driver_req.clone(), CancellationToken::new())
        .err()
        .expect("stream must reject driver model");
    assert!(matches!(
        err,
        Error::UnsupportedByBackend { capability, backend }
            if capability == "stream" && backend == "fake"
    ));
    let err = axo.complete(driver_req).await.unwrap_err();
    assert!(matches!(
        err,
        Error::UnsupportedByBackend { capability, backend }
            if capability == "stream" && backend == "fake"
    ));

    // Role selector pointing at a driver model infers Driver backend and thinking.
    let mut opts = options(dir.path());
    opts.model = Some("@ext".into());
    let session = axo.create_session(opts).await.unwrap();
    assert_eq!(
        session.backend(),
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    assert_eq!(
        session
            .model()
            .as_ref()
            .map(ActiveModel::selector)
            .as_deref(),
        Some("fake/beta")
    );
    assert_eq!(session.thinking(), Some(ThinkingLevel::Medium));

    // Same-backend model switch calls driver.set_model BEFORE journaling.
    session.select_model("fake/alpha:high").await.unwrap();
    assert_eq!(*state.set_model_calls.lock().unwrap(), vec!["alpha"]);
    assert_eq!(
        *state.set_thinking_calls.lock().unwrap(),
        vec![ThinkingLevel::High]
    );
    assert_eq!(session.model().unwrap().id(), "alpha");
    assert_eq!(session.thinking(), Some(ThinkingLevel::High));

    // Cross-backend switch Driver -> Native is rejected cleanly.
    assert!(matches!(
        session.select_model("test/m").await,
        Err(Error::CrossBackendSwitch { from, to, target: Some(target) })
            if from == "fake" && to == "native" && target.selector == "test/m"
    ));
    assert_eq!(session.model().unwrap().id(), "alpha");

    // Persist the driver session so we can test reopen without driver + Native takeover.
    within(session.prompt("hello")).await.unwrap();
    let saved_path = session.path().to_path_buf();
    session.shutdown().await;
    drop(session);

    // Native session rejects switching to a Driver model.
    let native = axo.create_session(options(dir.path())).await.unwrap();
    assert!(matches!(
        native.select_model("fake/alpha").await,
        Err(Error::CrossBackendSwitch { from, to, .. }) if from == "native" && to == "fake"
    ));
    native.shutdown().await;

    // Reopening a driver session without its driver fails with DriverNotFound,
    // unless explicit Native takeover is requested.
    let host_without_driver =
        host_with_driver(dir.path(), None, json!({"defaultModel": "test/m"})).await;
    let axo_without_driver = &host_without_driver.axo;
    let err = axo_without_driver
        .open_session(
            &saved_path,
            SessionOptions {
                model: None,
                ..options(dir.path())
            },
        )
        .await
        .err()
        .expect("missing driver should fail");
    assert!(matches!(err, Error::DriverNotFound(id) if id == "fake"));

    let takeover = axo_without_driver
        .open_session(
            &saved_path,
            SessionOptions {
                backend: Some(SessionBackend::Native),
                model: Some("test/m".into()),
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    assert_eq!(takeover.backend(), SessionBackend::Native);
    assert_eq!(takeover.model().unwrap().selector(), "test/m");
    takeover.shutdown().await;
}

#[tokio::test]
async fn external_driver_contract_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let factory = Arc::new(FakeDriverFactory::new("fake"));
    let state = factory.state.clone();
    let host = host_with_driver(dir.path(), Some(factory.clone()), json!({})).await;
    let axo = &host.axo;

    let mut opts = common::bash_options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = Arc::new(axo.create_session(opts).await.unwrap());

    // 1. Simple prompt sets driver context usage and emits SessionEvent::Context.
    let mut events = session.subscribe();
    let outcome = within(session.prompt("first")).await.unwrap();
    assert_eq!(outcome, RunOutcome::Done);
    let live = session.attach(None).await.live;
    let ctx = live.context.expect("driver context usage reported");
    assert_eq!(ctx.tokens, 12_345);
    assert_eq!(ctx.window, 128_000);
    assert_eq!(ctx.trigger, None);
    assert_eq!(ctx.reserve, None);
    assert!(drain(&mut events).iter().any(|e| matches!(
        &**e,
        SessionEvent::Context(c) if c.tokens == 12_345 && c.window == 128_000
    )));

    // 2. Incremental per-round commits with same-prompt bash(async) -> wait.
    *state.mode.lock().unwrap() = FakeRunMode::AsyncBashThenWait;
    let outcome = within(session.prompt("run async and wait")).await.unwrap();
    assert_eq!(outcome, RunOutcome::Done);
    let entries = session.attach(None).await.missed;
    assert!(
        entries
            .iter()
            .any(|seq| matches!(&*seq.entry, Entry::JobReceipt { call_id, admitted_jobs, .. } if call_id == "c1" && admitted_jobs == &["bg_1"])),
        "DriverRun::execute_tool must settle JobReceipt immediately"
    );
    // Verify commit_round stamped ProviderEncoded, setup, and merged cached tool details.
    let c1_result = entries
        .iter()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(r)),
                ..
            } if r.tool_call_id == "c1" => Some(r),
            _ => None,
        })
        .expect("c1 tool result");
    assert!(
        c1_result.details.is_some(),
        "commit_round must merge cached details from execute_tool"
    );

    // 3. Two-phase ACK mid-turn steering preserves call-result adjacency.
    let reached_mid = Arc::new(Notify::new());
    let resume_mid = Arc::new(Notify::new());
    *state.mode.lock().unwrap() = FakeRunMode::SteerMidTurn {
        reached_mid: reached_mid.clone(),
        resume_mid: resume_mid.clone(),
    };
    let run_task = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("start work").await }
    });
    within(reached_mid.notified()).await;
    within(session.steer("change course")).await.unwrap();
    within(state.steer_notified.notified()).await;
    assert!(state.steer_notify_count.load(Ordering::Acquire) >= 1);
    resume_mid.notify_one();
    assert_eq!(within(run_task).await.unwrap().unwrap(), RunOutcome::Done);

    // Verify call-result adjacency on the projected messages of that run.
    let all = session.attach(None).await.missed;
    let msgs = axo::project(&all, None).messages;
    let c1_pos = msgs
        .iter()
        .rposition(|m| matches!(m, AgentMessage::Llm(Message::Assistant(a)) if a.tool_calls().any(|c| c.id == "c1")))
        .unwrap();
    assert!(
        matches!(&msgs[c1_pos + 1], AgentMessage::Llm(Message::ToolResult(r)) if r.tool_call_id == "c1"),
        "ToolResult must immediately follow Assistant ToolCall"
    );
    assert!(
        matches!(&msgs[c1_pos + 2], AgentMessage::Llm(Message::User(_))),
        "Acked steer user message must land right after ToolResult"
    );

    // 4. Side request via driver streams deltas and records Entry::Side.
    let mut side_events = session.subscribe();
    let side = within(session.side(SideRequest {
        prompt: "summarize".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(side.text, "part1 part2 (summarize)");
    assert!(side.entry.is_some());
    let deltas: Vec<String> = drain(&mut side_events)
        .into_iter()
        .filter_map(|e| match &*e {
            SessionEvent::Side {
                update: SideUpdate::Delta { text },
                ..
            } => Some(text.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(deltas, vec!["part1 ", "part2"]);

    // 5. Fork leaf delegates to driver.fork_leaf and writes DriverState; interior fork rejected.
    let after_side = session.attach(None).await.missed;
    let leaf_id = EntryId(after_side.last().unwrap().entry.id().unwrap().to_owned());
    let first_id = EntryId(after_side.first().unwrap().entry.id().unwrap().to_owned());
    assert!(matches!(
        session.fork(&first_id).await,
        Err(Error::UnsupportedByBackend { capability, .. }) if capability == "fork_at_entry"
    ));
    let forked = session.fork(&leaf_id).await.unwrap().session;
    assert_eq!(state.fork_calls.load(Ordering::Acquire), 1);
    assert_eq!(
        state.resumed_states.lock().unwrap().last().cloned(),
        Some(Some(json!({"forkedThread": "t-fork-1"})))
    );
    forked.shutdown().await;

    // 6. CancelReason::User on abort() vs CancelReason::Shutdown on shutdown() + recovery dedup.
    let started = Arc::new(Notify::new());
    *state.mode.lock().unwrap() = FakeRunMode::HangUntilCancel {
        started: started.clone(),
        save_dispatched: false,
    };
    let abort_task = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("cancel me").await }
    });
    within(started.notified()).await;
    session.abort();
    assert_eq!(
        within(abort_task).await.unwrap().unwrap(),
        RunOutcome::Aborted(CancelReason::User)
    );
    assert_eq!(
        state.cancel_reasons.lock().unwrap().last().copied(),
        Some(Some(CancelReason::User))
    );

    // Now simulate crash via shutdown() mid-run with save_dispatched=true + queued follow-up!
    let started2 = Arc::new(Notify::new());
    *state.mode.lock().unwrap() = FakeRunMode::HangUntilCancel {
        started: started2.clone(),
        save_dispatched: true,
    };
    let shutdown_task = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("dispatched-before-crash").await }
    });
    within(started2.notified()).await;
    within(session.follow_up("queued-for-after-crash"))
        .await
        .unwrap();
    let saved_path = session.path().to_path_buf();
    session.shutdown().await;
    let _ = within(shutdown_task).await;
    assert_eq!(
        state.cancel_reasons.lock().unwrap().last().copied(),
        Some(Some(CancelReason::Shutdown))
    );
    assert!(state.shutdown_count.load(Ordering::Acquire) >= 1);
    drop(session);

    // Reopen with Resume: closes open RunStart as Interrupted, deduplicates
    // "dispatched-before-crash" via last_dispatched_submission_id, and preserves
    // "queued-for-after-crash" in the held queue!
    *state.mode.lock().unwrap() = FakeRunMode::SimpleReply;
    state.seen_inputs.lock().unwrap().clear();
    let reopened = axo
        .open_session(
            &saved_path,
            SessionOptions {
                model: None,
                recovery: RecoveryPolicy::Resume,
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    assert_eq!(
        state.resumed_states.lock().unwrap().last().cloned(),
        Some(Some(json!({"thread": "t1"})))
    );
    let queued = reopened.attach(None).await.live.queued;
    assert_eq!(
        queued.len(),
        1,
        "only the non-dispatched submission should remain queued"
    );
    let queued_text = match &queued[0].parts[0] {
        axo::PromptPart::Text { text } => text.as_str(),
        _ => "",
    };
    assert_eq!(queued_text, "queued-for-after-crash");

    // Pack + unpack drops stale DriverState entries and keeps parent chain valid!
    let archive = dir.path().join("driver.tar.gz");
    axo.pack_session(&saved_path, &archive).await.unwrap();
    let moved_cwd = tempfile::tempdir().unwrap();
    let unpacked = axo
        .unpack_session(&archive, moved_cwd.path())
        .await
        .unwrap();
    let (header, unpacked_entries) = axo.open_session_read(&unpacked.path).await.unwrap();
    assert_eq!(
        header.backend,
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    assert!(
        !unpacked_entries
            .iter()
            .any(|seq| matches!(*seq.entry, Entry::DriverState { .. })),
        "unpack must drop stale Entry::DriverState"
    );
    let ids: std::collections::HashSet<&str> = unpacked_entries
        .iter()
        .filter_map(|seq| seq.entry.id())
        .collect();
    for seq in &unpacked_entries {
        if let Some(parent) = seq.entry.base().and_then(|b| b.parent_id.as_ref()) {
            assert!(
                ids.contains(parent.as_str()),
                "relinked parent_id {parent} must reference a kept entry"
            );
        }
    }
    reopened.shutdown().await;
}

#[tokio::test]
async fn keyed_registration_layers_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(dir.path(), vec![]).await;
    let mut opts = options(dir.path());
    opts.layers.insert(
        "ext".into(),
        Registrations {
            sections: vec![section("ext_sec", "EXT-1")],
            ..Default::default()
        },
    );
    opts.layers.insert(
        "mcp".into(),
        Registrations {
            sections: vec![section("mcp_sec", "MCP-1")],
            ..Default::default()
        },
    );
    let session = host.axo.create_session(opts).await.unwrap();
    let built = session.inspect_prompt().latest_built.unwrap();
    assert_eq!(
        built.get("ext_sec").map(String::as_str),
        Some("<ext_sec>\nEXT-1\n</ext_sec>")
    );
    assert_eq!(
        built.get("mcp_sec").map(String::as_str),
        Some("<mcp_sec>\nMCP-1\n</mcp_sec>")
    );
    let guidance = session.guidance(GuidanceOptions::default());
    assert_eq!(
        guidance.sections.get("ext_sec").map(String::as_str),
        Some("EXT-1")
    );
    assert_eq!(
        guidance.sections.get("mcp_sec").map(String::as_str),
        Some("MCP-1")
    );

    // Updating "ext" leaves "mcp" untouched.
    session
        .set_layer(
            "ext",
            Registrations {
                sections: vec![section("ext_sec", "EXT-2")],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let built = session.inspect_prompt().latest_built.unwrap();
    assert_eq!(
        built.get("ext_sec").map(String::as_str),
        Some("<ext_sec>\nEXT-2\n</ext_sec>")
    );
    assert_eq!(
        built.get("mcp_sec").map(String::as_str),
        Some("<mcp_sec>\nMCP-1\n</mcp_sec>")
    );

    // Removing "ext" drops only "ext" and keeps "mcp".
    session.remove_layer("ext").await.unwrap();
    let built = session.inspect_prompt().latest_built.unwrap();
    assert!(!built.contains_key("ext_sec"));
    assert_eq!(
        built.get("mcp_sec").map(String::as_str),
        Some("<mcp_sec>\nMCP-1\n</mcp_sec>")
    );

    // Removing an absent key is a clean no-op.
    session.remove_layer("does_not_exist").await.unwrap();
    let built = session.inspect_prompt().latest_built.unwrap();
    assert_eq!(
        built.get("mcp_sec").map(String::as_str),
        Some("<mcp_sec>\nMCP-1\n</mcp_sec>")
    );
    session.shutdown().await;
}

#[tokio::test]
async fn host_tool_call_omitted_by_context_edit_excluded_from_ledger_and_context_files() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let work = root.join("work");
    let nested = work.join("sub");
    std::fs::create_dir_all(work.join(".git")).unwrap();
    std::fs::create_dir_all(&nested).unwrap();
    let target = nested.join("notes.txt");
    std::fs::write(&target, "hello ledger").unwrap();
    std::fs::write(nested.join("AGENTS.md"), "Nested rule").unwrap();

    let host = common::host(root, vec![]).await;
    host.config
        .set_project(work.clone(), axo::ConfigLayer::default());
    let session = host
        .axo
        .create_session(SessionOptions {
            backend: Some(SessionBackend::Driven),
            model: None,
            project_access: Some(axo::ProjectAccess::Read),
            ..options(root)
        })
        .await
        .unwrap();
    let out = session
        .call_tool(
            "read",
            json_args(json!({ "path": target.to_string_lossy() })),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let target_id = out.entry.entry.id().unwrap().to_owned();
    assert!(!session.file_ledger().is_empty());
    assert!(
        session
            .context_files()
            .projected_nested
            .iter()
            .any(|f| f.content.contains("Nested rule"))
    );
    let path = session.path().to_path_buf();
    session.shutdown().await;
    drop(session);

    // Append a context_edit omitting the host_tool_call entry.
    let edit_line = serde_json::to_string(&json!({
        "type": "context_edit",
        "id": "edit_omit_1",
        "parentId": target_id,
        "timestamp": "2026-12-21T00:00:00.000Z",
        "targetId": target_id,
        "replacement": null
    }))
    .unwrap();
    use std::io::Write;
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    writeln!(file, "{edit_line}").unwrap();
    drop(file);

    let reopened = host
        .axo
        .open_session(
            &path,
            SessionOptions {
                model: None,
                project_access: Some(axo::ProjectAccess::Read),
                ..options(root)
            },
        )
        .await
        .unwrap();
    assert!(reopened.file_ledger().is_empty());
    assert!(reopened.context_files().projected_nested.is_empty());
    reopened.shutdown().await;
}

type SideRequestLog = Arc<Mutex<Vec<(Option<String>, Option<ThinkingLevel>)>>>;

struct DynamicDriver {
    id: String,
    caps: SessionCapabilities,
    live_models: Vec<DriverModel>,
    live_thinking: Vec<ThinkingLevel>,
    model_less: bool,
    side_requests: SideRequestLog,
    side_model_override: Option<String>,
    yield_nudge_seen: Arc<Mutex<Option<String>>>,
}

#[async_trait]
impl SessionDriver for DynamicDriver {
    fn capabilities(&self) -> SessionCapabilities {
        self.caps
    }
    fn initial_model(&self) -> Option<DriverModel> {
        (!self.model_less)
            .then(|| self.live_models.first().cloned())
            .flatten()
    }
    fn available_models(&self) -> Vec<DriverModel> {
        self.live_models.clone()
    }
    fn available_thinking(&self) -> Vec<ThinkingLevel> {
        self.live_thinking.clone()
    }
    async fn run(
        &self,
        run: Arc<DriverRun>,
        _input: Vec<QueuedMessage>,
        _cancel: RunCancel,
    ) -> Result<RunOutcome, Error> {
        // Test immediate yield rejection, one-shot nudge before commit_round, and MAX_YIELD_FAILURES abort.
        let r1 = run
            .execute_tool(
                "yc1".into(),
                "yield".into(),
                json_args(json!({ "wrong": 1 })),
                CancellationToken::new(),
            )
            .await?;
        assert!(r1.output.is_error);
        let nudge = run.needs_yield_nudge();
        *self.yield_nudge_seen.lock().unwrap() = nudge;
        assert!(run.needs_yield_nudge().is_none(), "nudge is one-shot");
        let assistant = AssistantMessage {
            content: vec![AssistantBlock::ToolCall(ToolCall {
                id: "yc1".into(),
                name: "yield".into(),
                arguments: json_args(json!({ "wrong": 1 })),
                arguments_error: None,
                thought_signature: None,
            })],
            api: ApiKind::ProviderEncoded,
            provider: self.id.clone(),
            model: "live-1".into(),
            response_model: None,
            response_id: None,
            provider_thinking_level: None,
            thinking_level: None,
            service_tier: ServiceTier::Standard,
            usage: Usage {
                input: 5,
                output: 2,
                ..Usage::default()
            },
            stop_reason: StopReason::ToolUse,
            error_message: None,
            failure: None,
            raw_stop_reason: None,
            timestamp: now_ms(),
            duration_ms: Some(1),
        };
        let tr = ToolResultMessage {
            tool_call_id: "yc1".into(),
            tool_name: "yield".into(),
            content: r1.output.content,
            details: r1.output.details,
            is_error: true,
            timestamp: now_ms(),
            duration_ms: Some(r1.duration_ms),
        };
        run.commit_round(assistant, vec![tr]).await?;
        // Second and third yield failures hit MAX_YIELD_FAILURES (3) and error out.
        let _ = run
            .execute_tool(
                "yc2".into(),
                "yield".into(),
                json_args(json!({ "wrong": 2 })),
                CancellationToken::new(),
            )
            .await?;
        let third = run
            .execute_tool(
                "yc3".into(),
                "yield".into(),
                json_args(json!({ "wrong": 3 })),
                CancellationToken::new(),
            )
            .await;
        assert!(
            third.is_err(),
            "third yield failure must return fatal error"
        );
        Ok(RunOutcome::Failed("max yield failures".into()))
    }
    async fn set_model(&self, model_id: &str) -> Result<DriverModel, Error> {
        self.live_models
            .iter()
            .find(|m| m.id == model_id)
            .cloned()
            .ok_or_else(|| Error::ModelNotFound(format!("{}/{model_id}", self.id)))
    }
    async fn set_thinking(&self, level: ThinkingLevel) -> Result<ThinkingLevel, Error> {
        Ok(level)
    }
    async fn side(
        &self,
        request: &DriverSideRequest,
        _on_delta: Arc<dyn Fn(String) + Send + Sync>,
        _cancel: CancellationToken,
    ) -> Result<DriverAnswer, Error> {
        self.side_requests
            .lock()
            .unwrap()
            .push((request.model_id.clone(), request.thinking));
        Ok(DriverAnswer {
            text: "ok".into(),
            usage: Usage {
                input: 3,
                output: 1,
                ..Usage::default()
            },
            model_id: self.side_model_override.clone(),
        })
    }
}

struct DynamicDriverFactory {
    id: String,
    registry_models: Vec<DriverModel>,
    driver: Arc<DynamicDriver>,
}

#[async_trait]
impl SessionDriverFactory for DynamicDriverFactory {
    fn id(&self) -> &str {
        &self.id
    }
    fn display_name(&self) -> &str {
        "Dynamic"
    }
    fn models(&self) -> Vec<DriverModel> {
        self.registry_models.clone()
    }
    async fn create(&self, _cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, Error> {
        Ok(self.driver.clone())
    }
    async fn resume(
        &self,
        cx: DriverInitContext,
        _saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, Error> {
        self.create(cx).await
    }
}

#[tokio::test]
async fn available_models_thinking_live_fallback_mode_and_side_overrides() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let side_requests = Arc::new(Mutex::new(Vec::new()));
    let yield_nudge_seen = Arc::new(Mutex::new(None));
    let reg_model = driver_model("dyn", "reg-only");
    let live_model = DriverModel {
        driver: "dyn".into(),
        id: "live-only".into(),
        name: "Live Only".into(),
        context_window: Some(64_000),
        thinking_levels: vec![ThinkingLevel::Low, ThinkingLevel::High],
    };
    let live_driver = Arc::new(DynamicDriver {
        id: "dyn".into(),
        caps: SessionCapabilities {
            can_prompt: true,
            can_side: true,
            can_switch_model: true,
            can_switch_thinking: true,
            can_switch_tier: false,
            ..SessionCapabilities::default()
        },
        live_models: vec![live_model.clone()],
        live_thinking: vec![ThinkingLevel::Low, ThinkingLevel::High],
        model_less: false,
        side_requests: side_requests.clone(),
        side_model_override: Some("answered-model".into()),
        yield_nudge_seen: yield_nudge_seen.clone(),
    });
    let host = common::host_with(
        root,
        json!([{"id": "m", "reasoning": true}]),
        json!({
            "modelRoles": { "dynrole": "dyn/live-only:high" }
        }),
        vec![ScriptedTurn::Reply(reply_text("native"))],
    )
    .await;
    host.axo
        .drivers()
        .register(Arc::new(DynamicDriverFactory {
            id: "dyn".into(),
            registry_models: vec![reg_model],
            driver: live_driver,
        }))
        .unwrap();

    // Native & Driven checks for available_models/available_thinking.
    let native = host.axo.create_session(options(root)).await.unwrap();
    assert!(
        native
            .available_models()
            .iter()
            .all(|m| m.as_registry().is_some())
    );
    assert!(!native.available_models().is_empty());
    native.shutdown().await;

    let driven = host
        .axo
        .create_session(SessionOptions {
            backend: Some(SessionBackend::Driven),
            model: None,
            ..options(root)
        })
        .await
        .unwrap();
    assert!(driven.available_models().is_empty());
    assert!(driven.available_thinking().is_empty());
    driven.shutdown().await;

    // Driver: available_models prefers live driver over registry; resolve_target handles
    // dynamic model via select_model, @role, and side().
    let session = host
        .axo
        .create_session(SessionOptions {
            backend: Some(SessionBackend::Driver {
                driver: "dyn".into(),
            }),
            model: None,
            ..options(root)
        })
        .await
        .unwrap();
    let models = session.available_models();
    assert_eq!(models.len(), 1);
    assert_eq!(models[0].id(), "live-only");
    assert_eq!(
        session.available_thinking(),
        vec![ThinkingLevel::Low, ThinkingLevel::High]
    );
    session.select_model("dyn/live-only:low").await.unwrap();
    assert_eq!(session.thinking(), Some(ThinkingLevel::Low));
    session.select_model("@dynrole").await.unwrap();
    assert_eq!(session.thinking(), Some(ThinkingLevel::High));

    // Side tier override rejected; model + thinking override forwarded and DriverAnswer.model_id recorded.
    assert!(matches!(
        session
            .side(SideRequest {
                prompt: "tier?".into(),
                model: Some(":fast".into()),
                ..SideRequest::default()
            })
            .await,
        Err(Error::UnsupportedByBackend { capability, .. }) if capability == "set_service_tier"
    ));
    let side = session
        .side(SideRequest {
            prompt: "hi".into(),
            model: Some("dyn/live-only:low".into()),
            ..SideRequest::default()
        })
        .await
        .unwrap();
    assert_eq!(
        *side_requests.lock().unwrap(),
        vec![(Some("live-only".into()), Some(ThinkingLevel::Low))]
    );
    match &*side.entry.unwrap().entry {
        Entry::Side { model, .. } => assert_eq!(model, "answered-model"),
        other => panic!("expected Entry::Side, got {other:?}"),
    }
    session.shutdown().await;
}

#[tokio::test]
async fn mode_suffix_rejected_without_thinking_cap_and_modelless_set_thinking_works() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let no_think_driver = Arc::new(DynamicDriver {
        id: "nt".into(),
        caps: SessionCapabilities {
            can_prompt: true,
            can_side: true,
            can_switch_model: false,
            can_switch_thinking: false,
            can_switch_tier: false,
            ..SessionCapabilities::default()
        },
        live_models: vec![driver_model("nt", "m1")],
        live_thinking: vec![ThinkingLevel::High],
        model_less: false,
        side_requests: Arc::new(Mutex::new(Vec::new())),
        side_model_override: None,
        yield_nudge_seen: Arc::new(Mutex::new(None)),
    });
    let modelless_driver = Arc::new(DynamicDriver {
        id: "ml".into(),
        caps: SessionCapabilities {
            can_prompt: true,
            can_switch_thinking: true,
            ..SessionCapabilities::default()
        },
        live_models: Vec::new(),
        live_thinking: vec![ThinkingLevel::Low, ThinkingLevel::High],
        model_less: true,
        side_requests: Arc::new(Mutex::new(Vec::new())),
        side_model_override: None,
        yield_nudge_seen: Arc::new(Mutex::new(None)),
    });
    let host = common::host(root, vec![]).await;
    host.axo
        .drivers()
        .register(Arc::new(DynamicDriverFactory {
            id: "nt".into(),
            registry_models: vec![driver_model("nt", "m1")],
            driver: no_think_driver,
        }))
        .unwrap();
    host.axo
        .drivers()
        .register(Arc::new(DynamicDriverFactory {
            id: "ml".into(),
            registry_models: Vec::new(),
            driver: modelless_driver,
        }))
        .unwrap();

    // Mode with :high suffix fails with set_thinking when !can_switch_thinking; available_thinking empty.
    let mut nt_opts = SessionOptions {
        backend: Some(SessionBackend::Driver {
            driver: "nt".into(),
        }),
        model: None,
        ..options(root)
    };
    nt_opts.host.definitions.modes.push(ModeSpec {
        name: "deep".into(),
        description: "deep mode".into(),
        body: "think hard".into(),
        model: Some(":high".into()),
        tools: Default::default(),
        result: None,
        disable_model_invocation: false,
        ..Default::default()
    });
    let nt = host.axo.create_session(nt_opts).await.unwrap();
    assert!(nt.available_thinking().is_empty());
    assert!(matches!(
        nt.set_mode(Some("deep")).await,
        Err(Error::UnsupportedByBackend { capability, .. }) if capability == "set_thinking"
    ));
    assert!(matches!(
        nt.side(SideRequest {
            prompt: "q".into(),
            model: Some(":high".into()),
            ..SideRequest::default()
        })
        .await,
        Err(Error::UnsupportedByBackend { capability, .. }) if capability == "set_thinking"
    ));
    nt.shutdown().await;

    // Model-less driver with can_switch_thinking allows set_thinking.
    let ml = host
        .axo
        .create_session(SessionOptions {
            backend: Some(SessionBackend::Driver {
                driver: "ml".into(),
            }),
            model: None,
            ..options(root)
        })
        .await
        .unwrap();
    assert!(ml.model().is_none());
    assert_eq!(
        ml.set_thinking(ThinkingLevel::High).await.unwrap(),
        ThinkingLevel::High
    );
    assert_eq!(ml.thinking(), Some(ThinkingLevel::High));
    ml.shutdown().await;
}

#[tokio::test]
async fn external_child_budget_progress_and_yield_nudge() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let yield_nudge_seen = Arc::new(Mutex::new(None));
    let child_driver = Arc::new(DynamicDriver {
        id: "ch".into(),
        caps: SessionCapabilities {
            can_prompt: true,
            can_resume: true,
            ..SessionCapabilities::default()
        },
        live_models: vec![driver_model("ch", "live-1")],
        live_thinking: Vec::new(),
        model_less: false,
        side_requests: Arc::new(Mutex::new(Vec::new())),
        side_model_override: None,
        yield_nudge_seen: yield_nudge_seen.clone(),
    });
    let host = common::host_with(
        root,
        json!([{"id": "m", "reasoning": true}]),
        json!({
            "subagents": { "maxTurns": 1 }
        }),
        vec![ScriptedTurn::Reply(reply_text("ok"))],
    )
    .await;
    host.axo
        .drivers()
        .register(Arc::new(DynamicDriverFactory {
            id: "ch".into(),
            registry_models: vec![driver_model("ch", "live-1")],
            driver: child_driver,
        }))
        .unwrap();

    let parent = host.axo.create_session(options(root)).await.unwrap();
    let mut events = parent.subscribe();
    let child = parent
        .spawn(axo::SpawnRequest {
            task: "produce answer".into(),
            model: Some("ch/live-1".into()),
            output: Some(json!({
                "type": "object",
                "properties": { "answer": { "type": "string" } },
                "required": ["answer"],
                "additionalProperties": false
            })),
            ..axo::SpawnRequest::default()
        })
        .await
        .unwrap();
    within(async {
        loop {
            let jobs = parent.jobs();
            if jobs.iter().any(|j| {
                j.id == child.job
                    && matches!(j.status, axo::JobStatus::Finished | axo::JobStatus::Failed)
            }) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        yield_nudge_seen
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|s| s.contains("yield")),
        "expected one-shot yield nudge before commit_round"
    );
    let saw_progress = drain(&mut events).into_iter().any(|ev| match &*ev {
        SessionEvent::Job(info) if info.id == child.job => match &info.kind {
            axo::JobKind::Child {
                progress: Some(progress),
                ..
            } => progress.turns == 1 && progress.wrapping_up && progress.yield_failures >= 1,
            _ => false,
        },
        _ => false,
    });
    assert!(
        saw_progress,
        "expected commit_round to publish child_progress with turns=1, wrapping_up=true, yield_failures>=1"
    );
    parent.shutdown().await;
}

/// A native host with driver `fake` registered; its models run on another backend.
async fn cross_backend_host(
    dir: &Path,
    turns: Vec<ScriptedTurn>,
) -> (common::Host, FakeDriverState) {
    let host = common::host(dir, turns).await;
    let mut factory = FakeDriverFactory::new("fake");
    factory.caps.can_compact = true;
    let state = factory.state.clone();
    host.axo.drivers().register(Arc::new(factory)).unwrap();
    (host, state)
}

fn to(model: &str) -> HandoffRequest {
    HandoffRequest {
        model: model.into(),
        thinking: None,
        mode: None,
    }
}

fn remote_plan() -> ModeSpec {
    ModeSpec {
        name: "remote".into(),
        description: "Runs elsewhere".into(),
        body: "Plan remotely.".into(),
        model: Some("fake/alpha:high".into()),
        result: Some(ModeResult {
            schema: json!({"type": "object", "properties": {"plan": {"type": "string"}}, "required": ["plan"]}),
            review: true,
            then: None,
        }),
        ..Default::default()
    }
}

fn high_alpha() -> RequestedTarget {
    RequestedTarget {
        selector: "fake/alpha".into(),
        thinking: Some(ThinkingLevel::High),
    }
}

#[tokio::test]
async fn cross_backend_side_repairs_one_bad_answer() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(dir.path(), Vec::new()).await;
    state
        .completions
        .lock()
        .unwrap()
        .extend([Some("not json".into()), Some(r#"{"ok":true}"#.into())]);
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    let mut events = session.attach(None).await.events;
    let answer = within(session.side(SideRequest {
        prompt: "ok?".into(),
        model: Some("fake/alpha".into()),
        output: Some(json!({"type": "object", "required": ["ok"]})),
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(answer.value, Some(json!({"ok": true})));
    assert_eq!((answer.usage.input, answer.usage.output), (14, 4));
    let restarts = drain(&mut events)
        .iter()
        .filter(|event| {
            matches!(
                &***event,
                SessionEvent::Side {
                    update: SideUpdate::Restart,
                    ..
                }
            )
        })
        .count();
    assert_eq!(restarts, 1);
    session.shutdown().await;
}

#[tokio::test]
async fn cross_backend_mode_is_kept_mid_turn_and_refused_when_idle() {
    let dir = tempfile::tempdir().unwrap();
    let enter = reply_tool_calls(&[("c1", "enter_mode", json!({"mode": "remote"}))]);
    let (host, _) = cross_backend_host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(enter),
            ScriptedTurn::Reply(reply_text("done")),
        ],
    )
    .await;
    let mut opts = options(dir.path());
    opts.host.definitions.modes.push(remote_plan());
    let session = host.axo.create_session(opts).await.unwrap();

    let refused = session.set_mode(Some("remote")).await;
    assert!(
        matches!(&refused, Err(Error::CrossBackendSwitch { target: Some(target), .. }) if *target == high_alpha()),
        "{refused:?}"
    );
    assert_eq!(session.mode(), None);

    let mut events = session.attach(None).await.events;
    within(session.prompt("plan this")).await.unwrap();
    assert_eq!(session.mode().unwrap().name, "remote");
    assert_eq!(session.model().unwrap().selector(), "test/m");
    let kept: Vec<_> = drain(&mut events)
        .iter()
        .filter_map(|event| match &**event {
            SessionEvent::SelectionKept { cause, skipped } => {
                Some((cause.clone(), skipped.clone()))
            }
            _ => None,
        })
        .collect();
    let skipped = SelectionSkip::Model {
        requested: high_alpha(),
        reason: SkipReason::CrossBackend { to: "fake".into() },
    };
    let cause = axo::ChangeCause::ModeEntered {
        name: "remote".into(),
    };
    assert_eq!(kept, vec![(cause, vec![skipped])]);
    session.shutdown().await;
}

/// Guards data loss: only a journal that was never used on any branch may be deleted.
#[tokio::test]
async fn handoff_keeps_a_session_whose_active_branch_is_empty() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) =
        cross_backend_host(dir.path(), vec![ScriptedTurn::Reply(reply_text("answer"))]).await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    within(session.prompt("question")).await.unwrap();
    session.navigate(None, Default::default()).await.unwrap();
    let path = session.path().to_path_buf();
    let moved = within(session.handoff(to("fake/beta"))).await.unwrap();
    assert_ne!(moved.outcome, HandoffOutcome::EmptySwap);
    assert!(std::fs::read_to_string(&path).unwrap().contains("question"));
    moved.session.shutdown().await;
    session.shutdown().await;

    // An unused session is replaced, and its external conversation deleted.
    let unused = host.axo.create_session(options(dir.path())).await.unwrap();
    let swapped = within(unused.handoff(to("fake/beta"))).await.unwrap();
    assert_eq!(swapped.outcome, HandoffOutcome::EmptySwap);
    assert!(!unused.path().exists());
    assert_eq!(state.seeds.lock().unwrap().last(), Some(&None));
}

/// Guards data loss: the conversation lives in every hop's journal, not in one process.
#[tokio::test]
async fn handoff_chain_keeps_the_conversation_and_its_driver_seed() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(
        dir.path(),
        vec![ScriptedTurn::Reply(reply_text("first answer"))],
    )
    .await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    within(session.prompt("first question")).await.unwrap();
    let hop = within(session.handoff(to("fake/beta"))).await.unwrap();
    assert_eq!(hop.outcome, HandoffOutcome::Excerpt);
    let hop = hop.session;
    let seed = state
        .seeds
        .lock()
        .unwrap()
        .last()
        .cloned()
        .flatten()
        .unwrap();
    assert!(seed.contains("<compaction-summary>"), "{seed}");
    assert!(seed.contains("[User]: first question") && seed.contains("[Assistant]: first answer"));
    assert!(seed.contains("local://handoff-history.md"));

    // Handing off again before typing keeps the first hop.
    let back = within(hop.handoff(to("test/m"))).await.unwrap();
    assert_eq!(back.outcome, HandoffOutcome::FullHistory);
    assert!(hop.path().exists());
    let copied = std::fs::read_to_string(back.session.path()).unwrap();
    assert!(copied.contains("first question") && copied.contains("first answer"));
    back.session.shutdown().await;

    // Reopened with only the host's own layers, the driver is seeded again.
    let path = hop.path().to_path_buf();
    hop.shutdown().await;
    drop(hop);
    let opts = SessionOptions {
        model: None,
        ..options(dir.path())
    };
    let reopened = host.axo.open_session(&path, opts).await.unwrap();
    assert_eq!(state.seeds.lock().unwrap().last(), Some(&Some(seed)));
    reopened.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn handoff_mode_reports_the_other_backend_as_its_restore() {
    let dir = tempfile::tempdir().unwrap();
    let submit = reply_tool_calls(&[("y1", "yield", json!({"plan": "do it"}))]);
    let (host, state) = cross_backend_host(dir.path(), vec![ScriptedTurn::Reply(submit)]).await;
    let mut opts = options(dir.path());
    opts.model = Some("fake/beta:high".into());
    let mut spec = remote_plan();
    spec.model = Some("test/m".into());
    opts.host.definitions.modes.push(spec);
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("hello")).await.unwrap();
    let Err(Error::CrossBackendSwitch {
        target: Some(target),
        ..
    }) = session.set_mode(Some("remote")).await
    else {
        panic!("expected a cross-backend refusal");
    };
    let planning = within(session.handoff(HandoffRequest {
        model: target.selector,
        thinking: target.thinking,
        mode: Some("remote".into()),
    }))
    .await
    .unwrap()
    .session;
    assert_eq!(planning.mode().unwrap().name, "remote");
    within(planning.prompt("plan")).await.unwrap();
    let pending = planning.attach(None).await.live.pending_result.unwrap();
    let accepted = planning
        .accept_result(&pending.call_id, AcceptResultOptions::default())
        .await
        .unwrap();
    let restore = RequestedTarget {
        selector: "fake/beta".into(),
        thinking: Some(ThinkingLevel::High),
    };
    assert_eq!(accepted.restore_skipped, Some(restore));
    assert_eq!(planning.mode(), None);
    assert_eq!(planning.model().unwrap().selector(), "test/m");
    assert!(state.completions.lock().unwrap().is_empty());
    planning.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn driver_compaction_records_usage_when_the_split_turn_fails() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id": "m"}]),
        json!({"compaction": {"keepRecentTokens": 1}}),
        Vec::new(),
    )
    .await;
    let mut factory = FakeDriverFactory::new("fake");
    factory.caps.can_compact = true;
    let state = factory.state.clone();
    host.axo.drivers().register(Arc::new(factory)).unwrap();
    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    state.extra_input.store(10_000, Ordering::Release);
    for text in ["one ", "two "] {
        within(session.prompt(text.repeat(4000))).await.unwrap();
    }
    state
        .completions
        .lock()
        .unwrap()
        .extend([Some("history".into()), None]);
    let failed = within(session.compact(None)).await;
    assert!(matches!(failed, Err(Error::Compaction(_))), "{failed:?}");
    let entries = session.attach(None).await.missed;
    let billed = entries.iter().find_map(|seq| match &*seq.entry {
        Entry::Usage { kind, usage, .. } if kind == "compaction" => Some(usage.input),
        _ => None,
    });
    assert_eq!(billed, Some(7));

    state
        .completions
        .lock()
        .unwrap()
        .extend([Some("history".into()), Some("split".into())]);
    within(session.compact(None)).await.unwrap();
    let seed = state
        .seeds
        .lock()
        .unwrap()
        .last()
        .cloned()
        .flatten()
        .unwrap();
    assert!(
        seed.contains("history\n\n---") && seed.contains("split"),
        "{seed}"
    );
    assert!(seed.contains("[Assistant]: driver ok"), "{seed}");
    session.shutdown().await;
}
