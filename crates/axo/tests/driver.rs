use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use axo::{
    AcceptResultOptions, ActiveModel, AgentSpec, ChangeScope, CompactionReason, CompletionRequest,
    DeliveryMode, DriverAnswer, DriverCompleteRequest, DriverInitContext, DriverModel,
    DriverNavigateMode, DriverNavigateOutcome, DriverNavigateRequest, DriverRun,
    DriverSideRequest, Entry, EntryId, Error, Exposure, ForkOutcome, GuidanceOptions, HostDelivery,
    HostMessage, HostTool, MidTurnAck, ModeResult, ModeSpec, RecoveryPolicy,
    Registrations, RequestedTarget, RestoreFile, RestoreRequest, RestoreResult, ResultAccepted,
    RunAs, RunCancel, SelectionSkip, SessionBackend, SessionCapabilities, SessionDriver,
    SessionDriverFactory, SessionEvent, SessionOptions, SessionTools, SideRequest, SideUpdate,
    SkipReason, ToolFactory, ToolInvocationStyle,
};
use axo_agent::{
    AgentMessage, CancelReason, QueuedMessage, RunOutcome, Tool, ToolContext, ToolError, ToolOutput,
};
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
        session.navigate(None).await,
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
    /// When true, `create()` assigns a new conversation state and returns it from `initial_state()`.
    emit_initial_state: Arc<std::sync::atomic::AtomicBool>,
    /// Monotonic counter for conversation ids when `emit_initial_state` is set.
    conv_seq: Arc<AtomicUsize>,
    /// When true, `SimpleReply` stamps `{"lineage": ..., "step": n}` as `driver_checkpoint`.
    emit_checkpoints: Arc<std::sync::atomic::AtomicBool>,
    /// Step counter for `driver_checkpoint`s.
    step_seq: Arc<AtomicUsize>,
    /// Recorded `fork_at` checkpoint arguments.
    fork_at_calls: Arc<Mutex<Vec<Value>>>,
    /// Override for `fork_at` return value (`Some(override)` bypasses lineage check).
    fork_at_override: Arc<Mutex<Option<Option<Value>>>>,
    /// Optional delay inside `FakeDriver::shutdown()` before incrementing `shutdown_count`.
    shutdown_delay: Arc<Mutex<Option<std::time::Duration>>>,
    /// Ordered lifecycle markers (`create`, `resume`, `shutdown_done`) for teardown ordering checks.
    lifecycle_log: Arc<Mutex<Vec<&'static str>>>,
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
    /// Signals `started`, waits for `release` or cancel, then replies.
    GateThenReply {
        started: Arc<Notify>,
        release: Arc<Notify>,
    },
    /// Replies with `"board follow-up done"`.
    BoardReply,
    /// Signals `waiting`, executes `wait`, stores wait text in `seen_wait_text`, and finishes.
    WaitForMail {
        waiting: Arc<Notify>,
        seen_wait_text: Arc<Mutex<Option<String>>>,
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
                can_fork_while_running: false,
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
        self.build_driver(cx, None)
    }

    async fn resume(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, Error> {
        self.state
            .resumed_states
            .lock()
            .unwrap()
            .push(saved_state.clone());
        self.build_driver(cx, saved_state)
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

impl FakeDriverFactory {
    fn build_driver(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, Error> {
        let current = cx
            .initial_model_id()
            .and_then(|id| self.models.iter().find(|m| m.id == id).cloned())
            .unwrap_or_else(|| self.models[0].clone());
        self.state
            .seeds
            .lock()
            .unwrap()
            .push(cx.compacted_context());
        let marker = if saved_state.is_some() {
            "resume"
        } else {
            "create"
        };
        self.state.lifecycle_log.lock().unwrap().push(marker);
        let conv_state = match saved_state {
            Some(saved) => Some(saved),
            None if self.state.emit_initial_state.load(Ordering::Acquire) => {
                let seq = self.state.conv_seq.fetch_add(1, Ordering::AcqRel) + 1;
                Some(json!({"conv": seq, "lineage": format!("L{seq}")}))
            }
            None => None,
        };
        let lineage = conv_state
            .as_ref()
            .and_then(|v| v.get("lineage"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| {
                let seq = self.state.conv_seq.fetch_add(1, Ordering::AcqRel) + 1;
                format!("L{seq}")
            });
        Ok(Arc::new(FakeDriver {
            id: self.id.clone(),
            cx,
            caps: self.caps,
            models: self.models.clone(),
            current_model: Mutex::new(current),
            conv_state,
            lineage: Mutex::new(lineage),
            state: self.state.clone(),
        }))
    }
}

struct FakeDriver {
    id: String,
    cx: DriverInitContext,
    caps: SessionCapabilities,
    models: Vec<DriverModel>,
    current_model: Mutex<DriverModel>,
    conv_state: Option<Value>,
    lineage: Mutex<String>,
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

    fn initial_state(&self) -> Option<Value> {
        self.conv_state.clone()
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
                let checkpoint = if self.state.emit_checkpoints.load(Ordering::Acquire) {
                    let step = self.state.step_seq.fetch_add(1, Ordering::AcqRel) + 1;
                    let lineage = self.lineage.lock().unwrap().clone();
                    Some(json!({"lineage": lineage, "step": step}))
                } else {
                    None
                };
                if let Some(state) = &self.conv_state {
                    self.cx.save_state(state.clone(), None).await?;
                }
                run.commit_round(reply, Vec::new(), checkpoint).await?;
                self.cx.set_context_usage(12_345, 128_000);
                Ok(RunOutcome::Done)
            }
            FakeRunMode::GateThenReply { started, release } => {
                run.commit_user_messages(input).await?;
                started.notify_one();
                tokio::select! {
                    () = release.notified() => {}
                    () = cancel.token().cancelled() => {
                        return Ok(RunOutcome::Aborted(
                            cancel.reason().unwrap_or(CancelReason::User),
                        ));
                    }
                }
                let reply = self.assistant(
                    vec![AssistantBlock::Text {
                        text: "gated reply done".into(),
                        text_signature: None,
                    }],
                    StopReason::Stop,
                );
                run.commit_round(reply, Vec::new(), None).await?;
                Ok(RunOutcome::Done)
            }
            FakeRunMode::BoardReply => {
                run.commit_user_messages(input).await?;
                let reply = self.assistant(
                    vec![AssistantBlock::Text {
                        text: "board follow-up done".into(),
                        text_signature: None,
                    }],
                    StopReason::Stop,
                );
                run.commit_round(reply, Vec::new(), None).await?;
                Ok(RunOutcome::Done)
            }
            FakeRunMode::WaitForMail {
                waiting,
                seen_wait_text,
            } => {
                run.commit_user_messages(input).await?;
                waiting.notify_one();
                let out = run
                    .execute_tool(
                        "w1".into(),
                        "wait".into(),
                        JsonMap::new(),
                        cancel.token().clone(),
                    )
                    .await?;
                let text: String = out
                    .output
                    .content
                    .iter()
                    .filter_map(UserBlock::as_text)
                    .collect();
                *seen_wait_text.lock().unwrap() = Some(text);
                let call = self.assistant(
                    vec![AssistantBlock::ToolCall(ToolCall {
                        id: "w1".into(),
                        name: "wait".into(),
                        arguments: JsonMap::new(),
                        arguments_error: None,
                        thought_signature: None,
                    })],
                    StopReason::ToolUse,
                );
                let result = ToolResultMessage {
                    tool_call_id: "w1".into(),
                    tool_name: "wait".into(),
                    content: out.output.content,
                    details: out.output.details,
                    is_error: out.output.is_error,
                    timestamp: now_ms(),
                    duration_ms: None,
                };
                run.commit_round(call, vec![result], None).await?;
                let done = self.assistant(
                    vec![AssistantBlock::Text {
                        text: "waited inline".into(),
                        text_signature: None,
                    }],
                    StopReason::Stop,
                );
                run.commit_round(done, Vec::new(), None).await?;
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
                run.commit_round(assistant1, vec![result1], None).await?;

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
                run.commit_round(assistant2, vec![result2], None).await?;

                let final_reply = self.assistant(
                    vec![AssistantBlock::Text {
                        text: format!("waited: {wait_text}"),
                        text_signature: None,
                    }],
                    StopReason::Stop,
                );
                run.commit_round(final_reply, Vec::new(), None).await?;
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
                run.commit_round(assistant1, vec![result1], None).await?;
                let acked = run
                    .ack_mid_turn(MidTurnAck {
                        steer_ids,
                        latch_setup: true,
                        take_deliveries: true,
                    })
                    .await?;
                assert!(acked.deliveries.is_empty());
                assert_eq!(acked.steers.len(), 1);
                assert!(acked.notices.is_empty());
                assert!(run.peek_mid_turn().steers.is_empty());

                let final_reply = self.assistant(
                    vec![AssistantBlock::Text {
                        text: "steered reply".into(),
                        text_signature: None,
                    }],
                    StopReason::Stop,
                );
                run.commit_round(final_reply, Vec::new(), None).await?;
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

    async fn fork_leaf(&self, _target_cwd: &Path) -> Result<Option<Value>, Error> {
        self.state.fork_calls.fetch_add(1, Ordering::AcqRel);
        Ok(Some(json!({"forkedThread": "t-fork-1"})))
    }

    async fn fork_at(
        &self,
        checkpoint: &Value,
        _target_cwd: &Path,
    ) -> Result<Option<Value>, Error> {
        self.state
            .fork_at_calls
            .lock()
            .unwrap()
            .push(checkpoint.clone());
        if let Some(override_val) = self.state.fork_at_override.lock().unwrap().clone() {
            return Ok(override_val);
        }
        let current_lineage = self.lineage.lock().unwrap().clone();
        if checkpoint.get("lineage").and_then(Value::as_str) == Some(current_lineage.as_str()) {
            Ok(Some(json!({
                "forkedAt": checkpoint,
                "lineage": current_lineage,
            })))
        } else {
            Ok(None)
        }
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
        let delay = *self.state.shutdown_delay.lock().unwrap();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        self.state.shutdown_count.fetch_add(1, Ordering::AcqRel);
        self.state
            .lifecycle_log
            .lock()
            .unwrap()
            .push("shutdown_done");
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

    // Persist the driver session so we can test reopen without driver + Native takeover.
    within(session.prompt("hello")).await.unwrap();
    let saved_path = session.path().to_path_buf();
    session.shutdown().await;
    drop(session);

    // Cross-backend switch Native -> Driver -> Native works in place on the same session.
    let native = axo.create_session(options(dir.path())).await.unwrap();
    let native_id = native.id().to_owned();
    let native_path = native.path().to_path_buf();
    native.select_model("fake/alpha").await.unwrap();
    assert_eq!(native.id(), native_id);
    assert_eq!(native.path(), native_path);
    assert_eq!(
        native.backend(),
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    native.select_model("test/m").await.unwrap();
    assert_eq!(native.id(), native_id);
    assert_eq!(native.backend(), SessionBackend::Native);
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
        run.commit_round(assistant, vec![tr], None).await?;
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
async fn cross_backend_mode_is_kept_mid_turn_and_switches_in_place_when_idle() {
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
    let original_id = session.id().to_owned();

    // Mid-turn `enter_mode` keeps the current model and emits `SelectionKept`.
    let mut events = session.attach(None).await.events;
    within(session.prompt("plan this")).await.unwrap();
    assert_eq!(session.mode().unwrap().name, "remote");
    assert_eq!(session.model().unwrap().selector(), "test/m");
    assert_eq!(session.backend(), SessionBackend::Native);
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

    // Idle `set_mode(None)` then `set_mode(Some("remote"))` switches backend in place.
    session.set_mode(None).await.unwrap();
    session.set_mode(Some("remote")).await.unwrap();
    assert_eq!(session.id(), original_id);
    assert_eq!(session.mode().unwrap().name, "remote");
    assert_eq!(
        session.backend(),
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    assert_eq!(session.model().unwrap().selector(), "fake/alpha");
    session.shutdown().await;
}

#[tokio::test]
async fn inplace_switch_driver_native_driver_resumes_with_zero_native_turns() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(dir.path(), Vec::new()).await;
    state.emit_initial_state.store(true, Ordering::Release);

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    let session_id = session.id().to_owned();
    let session_path = session.path().to_path_buf();

    within(session.prompt("first driver turn")).await.unwrap();
    let mut events = session.attach(None).await.events;

    // Switch driver -> native with 0 native turns.
    session.select_model("test/m").await.unwrap();
    assert_eq!(session.id(), session_id);
    assert_eq!(session.path(), session_path);
    assert_eq!(session.backend(), SessionBackend::Native);
    let changed: Vec<_> = drain(&mut events)
        .iter()
        .filter_map(|e| match &**e {
            SessionEvent::BackendChanged { backend, .. } => Some(backend.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(changed, vec![SessionBackend::Native]);

    // Switch native -> driver with 0 native turns in between: resumes original conversation!
    session.select_model("fake/alpha").await.unwrap();
    assert_eq!(session.id(), session_id);
    assert_eq!(session.path(), session_path);
    assert_eq!(
        session.backend(),
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    let resumed = state.resumed_states.lock().unwrap().clone();
    assert_eq!(resumed, vec![Some(json!({"conv": 1, "lineage": "L1"}))]);
    assert!(
        state.deleted.lock().unwrap().is_empty(),
        "fresh resumed conversation must not be deleted"
    );

    let entries = session.attach(None).await.missed;
    let has_backend_switch_compaction = entries.iter().any(|seq| {
        matches!(
            &*seq.entry,
            Entry::Compaction {
                reason: Some(CompactionReason::BackendSwitch),
                ..
            }
        )
    });
    assert!(
        !has_backend_switch_compaction,
        "lossless round-trip with 0 native turns must not write a seed checkpoint"
    );
    let backend_changes: Vec<bool> = entries
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::BackendChange { seeded, .. } => Some(*seeded),
            _ => None,
        })
        .collect();
    assert_eq!(backend_changes, vec![false, false]);
    session.shutdown().await;
}

#[tokio::test]
async fn inplace_switch_driver_native_driver_seeds_after_native_turns_and_retires_stale() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(
        dir.path(),
        vec![ScriptedTurn::Reply(reply_text("native answer"))],
    )
    .await;
    state.emit_initial_state.store(true, Ordering::Release);

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    let session_id = session.id().to_owned();
    let session_path = session.path().to_path_buf();

    within(session.prompt("driver question")).await.unwrap();
    session.select_model("test/m").await.unwrap();
    within(session.prompt("native question")).await.unwrap();

    // Switching back after a native turn must retire conv 1, write BackendSwitch compaction +
    // local://switch-history.md, and seed the fresh driver with the native turn.
    session.select_model("fake/alpha").await.unwrap();
    assert_eq!(session.id(), session_id);
    assert_eq!(session.path(), session_path);
    assert_eq!(
        session.backend(),
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    let seed = state
        .seeds
        .lock()
        .unwrap()
        .last()
        .cloned()
        .flatten()
        .expect("fresh driver should receive compacted seed");
    assert!(seed.contains("native question"), "{seed}");
    assert!(seed.contains("native answer"), "{seed}");
    assert!(seed.contains("local://switch-history.md"), "{seed}");

    let history_path = session_path
        .with_extension("")
        .join("local")
        .join("switch-history.md");
    let history = std::fs::read_to_string(&history_path).unwrap();
    assert!(history.contains("native question"), "{history}");

    let entries = session.attach(None).await.missed;
    assert!(entries.iter().any(|seq| {
        matches!(
            &*seq.entry,
            Entry::Compaction {
                reason: Some(CompactionReason::BackendSwitch),
                ..
            }
        )
    }));
    assert!(entries.iter().any(|seq| {
        matches!(
            &*seq.entry,
            Entry::BackendChange {
                to: SessionBackend::Driver { driver },
                seeded: true,
                ..
            } if driver == "fake"
        )
    }));
    session.shutdown().await;
    assert!(
        state
            .deleted
            .lock()
            .unwrap()
            .contains(&json!({"conv": 1, "lineage": "L1"})),
        "stale external conversation should be retired before shutdown returns"
    );
}

#[tokio::test]
async fn reopen_mixed_backend_session_restores_latest_backend_and_ignores_stale_dispatched_id() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(
        dir.path(),
        vec![ScriptedTurn::Reply(reply_text("native reply"))],
    )
    .await;
    state.emit_initial_state.store(true, Ordering::Release);

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    let path = session.path().to_path_buf();
    within(session.prompt("driver turn")).await.unwrap();
    session.select_model("test/m").await.unwrap();
    within(session.prompt("native turn")).await.unwrap();
    session.shutdown().await;
    drop(session);

    // Header.backend is Driver("fake"), but latest Entry::BackendChange.to is Native!
    let reopened_native = host
        .axo
        .open_session(
            &path,
            SessionOptions {
                model: None,
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    assert_eq!(reopened_native.backend(), SessionBackend::Native);

    // Switch back to driver (seeded) and reopen before first post-switch turn:
    // must open on Driver("fake") with fresh state (conv 2), NOT stale conv 1.
    reopened_native.select_model("fake/alpha").await.unwrap();
    reopened_native.shutdown().await;
    drop(reopened_native);

    let reopened_driver = host
        .axo
        .open_session(
            &path,
            SessionOptions {
                model: None,
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    assert_eq!(
        reopened_driver.backend(),
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    assert_eq!(
        state.resumed_states.lock().unwrap().last(),
        Some(&Some(json!({"conv": 2, "lineage": "L2"})))
    );
    reopened_driver.shutdown().await;
}

#[tokio::test]
async fn branch_navigation_on_native_marks_prior_driver_state_stale() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(dir.path(), Vec::new()).await;
    state.emit_initial_state.store(true, Ordering::Release);

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("driver turn")).await.unwrap();

    // Switch to native and navigate to root (appends Entry::Leaf, marking driver_state stale).
    session.select_model("test/m").await.unwrap();
    session.navigate(None).await.unwrap();

    // Switching back to driver must NOT resume stale conv 1.
    session.select_model("fake/alpha").await.unwrap();
    assert!(
        state.resumed_states.lock().unwrap().is_empty(),
        "stale driver_state after navigation must not be resumed"
    );
    session.shutdown().await;
}

#[tokio::test]
async fn plan_mode_round_trip_across_backends_switches_in_place() {
    let dir = tempfile::tempdir().unwrap();
    let submit = reply_tool_calls(&[("y1", "yield", json!({"plan": "do it"}))]);
    let (host, state) = cross_backend_host(dir.path(), vec![ScriptedTurn::Reply(submit)]).await;
    state.emit_initial_state.store(true, Ordering::Release);

    let mut opts = options(dir.path());
    opts.model = Some("fake/beta:high".into());
    let mut spec = remote_plan();
    spec.model = Some("test/m".into());
    opts.host.definitions.modes.push(spec);

    let session = host.axo.create_session(opts).await.unwrap();
    let original_id = session.id().to_owned();
    let original_path = session.path().to_path_buf();
    within(session.prompt("hello")).await.unwrap();

    // Enter Plan mode (targets native `test/m`): switches in place!
    session.set_mode(Some("remote")).await.unwrap();
    assert_eq!(session.id(), original_id);
    assert_eq!(session.path(), original_path);
    assert_eq!(session.mode().unwrap().name, "remote");
    assert_eq!(session.backend(), SessionBackend::Native);
    assert_eq!(session.model().unwrap().selector(), "test/m");

    // Yield a plan for review, then accept_result: switches BACK to `fake/beta:high` in place!
    within(session.prompt("plan")).await.unwrap();
    let pending = session.attach(None).await.live.pending_result.unwrap();
    session
        .accept_result(&pending.call_id, AcceptResultOptions::default())
        .await
        .unwrap();
    assert_eq!(session.id(), original_id);
    assert_eq!(session.path(), original_path);
    assert_eq!(session.mode(), None);
    assert_eq!(
        session.backend(),
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    assert_eq!(session.model().unwrap().selector(), "fake/beta");
    assert_eq!(session.thinking(), Some(ThinkingLevel::High));
    session.shutdown().await;
}

#[tokio::test]
async fn external_fork_at_mid_transcript_and_user_edit_native_strips_driver_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut factory = FakeDriverFactory::new("fake");
    factory.caps.can_fork_at_entry = true;
    factory.caps.can_compact = true;
    let state = factory.state.clone();
    state.emit_initial_state.store(true, Ordering::Release);
    state.emit_checkpoints.store(true, Ordering::Release);
    let host = host_with_driver(dir.path(), Some(Arc::new(factory)), json!({})).await;

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("turn one")).await.unwrap();
    within(session.prompt("turn two")).await.unwrap();

    let entries = session.attach(None).await.missed;
    let assistant_ids: Vec<EntryId> = entries
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::Assistant(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .collect();
    let user_ids: Vec<EntryId> = entries
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::User(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(assistant_ids.len(), 2);
    assert_eq!(user_ids.len(), 2);

    // 1. Mid-transcript fork at Turn 1 assistant entry -> native fork_at with step 1.
    let fork1 = session.fork(&assistant_ids[0]).await.unwrap();
    assert_eq!(fork1.outcome, ForkOutcome::Native);
    assert!(fork1.editable.is_none());
    assert_eq!(
        *state.fork_at_calls.lock().unwrap(),
        vec![json!({"lineage": "L1", "step": 1})]
    );
    // Parent DriverState entries must be stripped; only the fork's own DriverState remains.
    let fork1_driver_states: Vec<Value> = fork1
        .session
        .attach(None)
        .await
        .missed
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::DriverState { state, .. } => Some(state.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        fork1_driver_states.len(),
        1,
        "parent DriverState entries must be stripped: {fork1_driver_states:?}"
    );
    assert!(fork1_driver_states[0].get("forkedAt").is_some());
    fork1.session.shutdown().await;

    // 2. User-message edit fork at Turn 2 user entry -> native fork_at with Turn 1's checkpoint.
    let fork2 = session.fork(&user_ids[1]).await.unwrap();
    assert_eq!(fork2.outcome, ForkOutcome::Native);
    assert!(fork2.editable.is_some());
    assert_eq!(
        state.fork_at_calls.lock().unwrap().last(),
        Some(&json!({"lineage": "L1", "step": 1}))
    );
    fork2.session.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn external_fork_at_turn_1_user_opens_fresh_session() {
    let dir = tempfile::tempdir().unwrap();
    let mut factory = FakeDriverFactory::new("fake");
    factory.caps.can_fork_at_entry = true;
    let state = factory.state.clone();
    state.emit_initial_state.store(true, Ordering::Release);
    state.emit_checkpoints.store(true, Ordering::Release);
    let host = host_with_driver(dir.path(), Some(Arc::new(factory)), json!({})).await;

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("turn one")).await.unwrap();

    let first_user_id = session
        .attach(None)
        .await
        .missed
        .iter()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::User(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .unwrap();

    let fork = session.fork(&first_user_id).await.unwrap();
    assert_eq!(fork.outcome, ForkOutcome::Native);
    assert!(fork.editable.is_some());
    assert!(state.fork_at_calls.lock().unwrap().is_empty());
    assert_eq!(state.fork_calls.load(Ordering::Acquire), 0);
    assert_eq!(state.seeds.lock().unwrap().last(), Some(&None));
    fork.session.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn external_fork_seeded_fallback_on_none_and_after_backend_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let mut factory = FakeDriverFactory::new("fake");
    factory.caps.can_fork_at_entry = true;
    factory.caps.can_compact = true;
    let state = factory.state.clone();
    state.emit_initial_state.store(true, Ordering::Release);
    state.emit_checkpoints.store(true, Ordering::Release);
    let host = host_with_driver(dir.path(), Some(Arc::new(factory)), json!({})).await;

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("turn one")).await.unwrap();
    within(session.prompt("turn two")).await.unwrap();

    let first_assistant_id = session
        .attach(None)
        .await
        .missed
        .iter()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::Assistant(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .unwrap();

    // Case 1: driver.fork_at returns Ok(None) -> falls back to seeded fork with CompactionReason::Fork.
    *state.fork_at_override.lock().unwrap() = Some(None);
    let seeded_fork = session.fork(&first_assistant_id).await.unwrap();
    assert_eq!(seeded_fork.outcome, ForkOutcome::SeededExcerpt);
    let fork_entries = seeded_fork.session.attach(None).await.missed;
    assert!(fork_entries.iter().any(|seq| {
        matches!(
            &*seq.entry,
            Entry::Compaction {
                reason: Some(CompactionReason::Fork),
                ..
            }
        )
    }));
    let fork_history = seeded_fork
        .session
        .path()
        .with_extension("")
        .join("local")
        .join("fork-history.md");
    assert!(
        std::fs::read_to_string(&fork_history)
            .unwrap()
            .contains("turn one")
    );
    let seed = state
        .seeds
        .lock()
        .unwrap()
        .last()
        .cloned()
        .flatten()
        .unwrap();
    assert!(seed.contains("local://fork-history.md"), "{seed}");
    seeded_fork.session.shutdown().await;

    // Case 2: after driver -> native -> driver round-trip (lineage changed L1 -> L2),
    // forking at L1's checkpoint gets Ok(None) from lineage mismatch and falls back to seeded.
    *state.fork_at_override.lock().unwrap() = None;
    session.select_model("test/m").await.unwrap();
    within(session.prompt("native middle turn")).await.unwrap();
    session.select_model("fake/alpha").await.unwrap();
    let lineage_fallback = session.fork(&first_assistant_id).await.unwrap();
    assert_eq!(lineage_fallback.outcome, ForkOutcome::SeededExcerpt);
    lineage_fallback.session.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn external_fork_while_busy_returns_busy_and_leaves_run_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let mut factory = FakeDriverFactory::new("fake");
    factory.caps.can_fork_at_entry = true;
    factory.caps.can_fork_while_running = false;
    let state = factory.state.clone();
    let host = host_with_driver(dir.path(), Some(Arc::new(factory)), json!({})).await;

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = Arc::new(host.axo.create_session(opts).await.unwrap());
    within(session.prompt("initial turn")).await.unwrap();
    let leaf_id = session
        .attach(None)
        .await
        .missed
        .last()
        .unwrap()
        .entry
        .id()
        .unwrap()
        .to_owned();

    let started = Arc::new(Notify::new());
    *state.mode.lock().unwrap() = FakeRunMode::HangUntilCancel {
        started: started.clone(),
        save_dispatched: false,
    };
    let s = session.clone();
    let run_task = tokio::spawn(async move { s.prompt("busy turn").await });
    within(started.notified()).await;

    // Forking while busy on can_fork_while_running == false must return Error::Busy.
    let err = session.fork(&EntryId(leaf_id)).await;
    assert!(matches!(err, Err(Error::Busy)));
    assert_eq!(state.fork_calls.load(Ordering::Acquire), 0);

    // Running turn is untouched and settles cleanly on abort.
    session.abort();
    let outcome = within(run_task).await.unwrap().unwrap();
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));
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

#[tokio::test]
async fn seed_override_expires_after_switch_so_manual_compaction_reports_new_summary() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id": "m"}]),
        json!({"compaction": {"keepRecentTokens": 1}}),
        vec![ScriptedTurn::Reply(reply_text("native secret"))],
    )
    .await;
    let mut factory = FakeDriverFactory::new("fake");
    factory.caps.can_compact = true;
    let state = factory.state.clone();
    host.axo.drivers().register(Arc::new(factory)).unwrap();

    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    within(session.prompt("native prompt")).await.unwrap();

    // Seeded switch into FakeDriver records the switch seed containing switch-history.md.
    session.select_model("fake/alpha").await.unwrap();
    let switch_seed = state
        .seeds
        .lock()
        .unwrap()
        .last()
        .cloned()
        .flatten()
        .expect("seeded switch should pass compacted_context");
    assert!(
        switch_seed.contains("local://switch-history.md"),
        "{switch_seed}"
    );

    // Run driver turns and compact manually: driver.cx.compacted_context() must yield the new
    // compaction summary instead of the expired switch seed_override.
    state.extra_input.store(10_000, Ordering::Release);
    for text in ["one ", "two "] {
        within(session.prompt(text.repeat(4000))).await.unwrap();
    }
    state.completions.lock().unwrap().extend([
        Some("MANUAL_HIST_SUMMARY".into()),
        Some("MANUAL_SPLIT_SUMMARY".into()),
    ]);
    within(session.compact(None)).await.unwrap();
    let compacted_seed = state
        .seeds
        .lock()
        .unwrap()
        .last()
        .cloned()
        .flatten()
        .expect("manual compaction should update compacted_context");
    assert!(
        compacted_seed.contains("MANUAL_HIST_SUMMARY"),
        "{compacted_seed}"
    );
    assert!(
        !compacted_seed.contains("local://switch-history.md"),
        "expired switch seed_override must not shadow manual compaction: {compacted_seed}"
    );
    session.shutdown().await;
}

#[tokio::test]
async fn create_session_persists_driver_state_once_and_unchanged_resume_does_not_duplicate() {
    let dir = tempfile::tempdir().unwrap();
    let factory = Arc::new(FakeDriverFactory::new("fake"));
    let state = factory.state.clone();
    state.emit_initial_state.store(true, Ordering::Release);
    let host = host_with_driver(dir.path(), Some(factory), json!({})).await;

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    let path = session.path().to_path_buf();

    let count_states = |entries: &[axo::SeqEntry]| -> Vec<Value> {
        entries
            .iter()
            .filter_map(|seq| match &*seq.entry {
                Entry::DriverState { state, .. } => Some(state.clone()),
                _ => None,
            })
            .collect()
    };

    let initial_states = count_states(&session.attach(None).await.missed);
    assert_eq!(initial_states, vec![json!({"conv": 1, "lineage": "L1"})]);

    // Persist the session file with one turn, then reopen unchanged.
    within(session.prompt("hello")).await.unwrap();
    let before_reopen = count_states(&session.attach(None).await.missed);
    session.shutdown().await;
    drop(session);

    let reopened = host
        .axo
        .open_session(
            &path,
            SessionOptions {
                model: None,
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    assert_eq!(
        state.resumed_states.lock().unwrap().last(),
        Some(&Some(json!({"conv": 1, "lineage": "L1"})))
    );
    let after_reopen = count_states(&reopened.attach(None).await.missed);
    assert_eq!(
        after_reopen.len(),
        before_reopen.len(),
        "unchanged resume must not write a duplicate Entry::DriverState: {after_reopen:?}"
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn cross_backend_set_mode_and_set_agent_emit_one_setup_and_batch_entries() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) =
        cross_backend_host(dir.path(), vec![ScriptedTurn::Reply(reply_text("hi"))]).await;
    state.emit_initial_state.store(true, Ordering::Release);

    let mut opts = options(dir.path());
    opts.host.definitions.modes.push(remote_plan());
    opts.host.definitions.agents.push(AgentSpec {
        name: "native-agent".into(),
        body: "Native helper.".into(),
        model: Some("test/m".into()),
        run_as: RunAs::Root,
        ..Default::default()
    });
    opts.host.definitions.agents.push(AgentSpec {
        name: "bad-tier".into(),
        body: "Unsupported tier.".into(),
        model: Some("fake/alpha:fast".into()),
        run_as: RunAs::Root,
        ..Default::default()
    });

    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("seed turn")).await.unwrap();

    // Cross-backend set_mode (Native -> Driver): ONE Setup event, one atomic batch ending with ModeChange.
    let mut events = session.attach(None).await.events;
    session.set_mode(Some("remote")).await.unwrap();
    let mode_events = drain(&mut events);
    let setup_count = mode_events
        .iter()
        .filter(|e| matches!(e.as_ref(), SessionEvent::Setup(_)))
        .count();
    assert_eq!(setup_count, 1, "expected one Setup event: {mode_events:?}");
    let appended: Vec<&Entry> = mode_events
        .iter()
        .filter_map(|e| match &**e {
            SessionEvent::Entry(seq) => Some(&*seq.entry),
            _ => None,
        })
        .collect();
    assert!(
        matches!(
            appended.first(),
            Some(Entry::Compaction {
                reason: Some(CompactionReason::BackendSwitch),
                ..
            })
        ),
        "expected switch Compaction first: {appended:?}"
    );
    assert!(
        matches!(
            appended.get(1),
            Some(Entry::BackendChange {
                from: SessionBackend::Native,
                to: SessionBackend::Driver { driver },
                seeded: true,
                ..
            }) if driver == "fake"
        ),
        "expected BackendChange after Compaction: {appended:?}"
    );
    assert!(
        matches!(
            appended.last(),
            Some(Entry::ModeChange { mode: Some(mode), .. }) if mode == "remote"
        ),
        "expected ModeChange last in batch: {appended:?}"
    );

    // Same-backend set_agent rejects unsupported tier on FakeDriver (can_switch_tier == false).
    assert!(matches!(
        session.set_agent(Some("bad-tier")).await,
        Err(Error::UnsupportedByBackend { capability, backend })
            if capability == "set_service_tier" && backend == "fake"
    ));

    // Cross-backend set_agent (Driver -> Native): ONE Setup event, BackendChange -> ... -> AgentChange.
    let mut events = session.attach(None).await.events;
    session.set_agent(Some("native-agent")).await.unwrap();
    let agent_events = drain(&mut events);
    let setup_count = agent_events
        .iter()
        .filter(|e| matches!(e.as_ref(), SessionEvent::Setup(_)))
        .count();
    assert_eq!(setup_count, 1, "expected one Setup event: {agent_events:?}");
    let appended: Vec<&Entry> = agent_events
        .iter()
        .filter_map(|e| match &**e {
            SessionEvent::Entry(seq) => Some(&*seq.entry),
            _ => None,
        })
        .collect();
    // Driver -> Native appends the atomic switch batch [BackendChange, ..., AgentChange],
    // followed by sync_sections()'s native System message.
    let switch_batch: Vec<&Entry> = appended
        .iter()
        .copied()
        .take_while(|entry| {
            !matches!(
                entry,
                Entry::Message {
                    message: AgentMessage::Llm(Message::System(_)),
                    ..
                }
            )
        })
        .collect();
    assert!(
        matches!(
            switch_batch.first(),
            Some(Entry::BackendChange {
                from: SessionBackend::Driver { driver },
                to: SessionBackend::Native,
                seeded: false,
                ..
            }) if driver == "fake"
        ),
        "expected BackendChange first: {switch_batch:?}"
    );
    assert!(
        matches!(
            switch_batch.last(),
            Some(Entry::AgentChange { agent: Some(agent), .. }) if agent == "native-agent"
        ),
        "expected AgentChange last in atomic switch batch: {switch_batch:?}"
    );
    assert_eq!(session.backend(), SessionBackend::Native);
    assert_eq!(session.agent().unwrap().name, "native-agent");
    session.shutdown().await;
}

#[tokio::test]
async fn switching_driver_to_native_preserves_promoted_deferred_tools() {
    struct DeferredProbe;

    #[async_trait]
    impl Tool for DeferredProbe {
        fn name(&self) -> &str {
            "probe"
        }

        fn description(&self) -> &str {
            "Deferred probe tool."
        }

        fn parameters(&self) -> &Value {
            static PARAMETERS: std::sync::LazyLock<Value> =
                std::sync::LazyLock::new(|| json!({"type": "object", "properties": {}}));
            &PARAMETERS
        }

        async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
            Ok(ToolOutput {
                content: vec![UserBlock::Text {
                    text: "probe ok".into(),
                }],
                ..ToolOutput::default()
            })
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{
            "id": "m",
            "api": "anthropic-messages",
            "compat": {
                "supportsMidConvoSystemMessages": true,
                "supportsMidConvoToolChanges": true
            }
        }]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "docs",
                "read",
                json!({"path": "tool://probe"}),
            )])),
            ScriptedTurn::Reply(reply_text("promoted")),
            ScriptedTurn::Reply(reply_text("still promoted")),
        ],
    )
    .await;
    let factory = Arc::new(FakeDriverFactory::new("fake"));
    host.axo.drivers().register(factory).unwrap();

    let factory_fn: ToolFactory = Arc::new(|_: &Arc<SessionTools>| Arc::new(DeferredProbe));
    let mut opts = options(dir.path());
    opts.host.tools = vec![HostTool::deferred(Arc::clone(&factory_fn))];
    let session = host.axo.create_session(opts).await.unwrap();

    let probe_promoted = || {
        let info = session
            .tools()
            .into_iter()
            .find(|tool| tool.name == "probe")
            .expect("probe listed");
        assert_eq!(info.exposure, Exposure::Deferred);
        info.promoted
    };

    within(session.prompt("Read tool://probe docs."))
        .await
        .unwrap();
    assert!(probe_promoted(), "probe should be promoted on native");

    // Seeded Native -> Driver writes Entry::Compaction(BackendSwitch), dropping the
    // pre-compaction System message from the projected transcript. Switching Driver -> Native
    // calls rebase_promoted(), clearing stale pre-compaction promotions to match a fresh reopen.
    session.select_model("fake/alpha").await.unwrap();
    within(session.prompt("driver turn")).await.unwrap();
    session.select_model("test/m").await.unwrap();
    assert!(
        !probe_promoted(),
        "seeded compaction boundary must clear stale pre-compaction promotion via rebase_promoted()"
    );
    within(session.prompt("after return")).await.unwrap();
    let last_request = host.api.requests().pop().unwrap();
    assert!(
        !last_request.transcript.iter().any(|message| matches!(
            message,
            Message::System(system) if system.tools_added.iter().any(|tool| tool.name == "probe")
        )),
        "post-compaction native request should not carry stale pre-compaction probe declaration"
    );

    // Conversely, when an uncompacted transcript already declares `probe` and the session
    // opens on an external driver (where start_driver skips rebase_promoted()), switching
    // Driver -> Native must rebase and restore `probe` from the projected transcript.
    let session_path = session.path().to_path_buf();
    session.shutdown().await;
    drop(session);

    use axo::{EntryBase, SessionStore};
    let reopen_store = axo::JsonlStore::new(dir.path().join("sessions"));
    let (mut header, seq_entries) = reopen_store.open_read(&session_path).await.unwrap();
    // Keep up to the promoted native System message (before the seeded switch compaction),
    // then append an unseeded BackendChange to `fake` so the reopened session starts on Driver
    // while `probe` is still present in the uncompacted transcript.
    let promote_pos = seq_entries
        .iter()
        .position(|seq| {
            matches!(
                &*seq.entry,
                Entry::Message {
                    message: AgentMessage::Llm(Message::System(system)),
                    ..
                } if system.tools_added.iter().any(|tool| tool.name == "probe")
            )
        })
        .expect("promoted system entry");
    header.id = "uncompacted-driver".into();
    let mut writer = reopen_store.create(header).await.unwrap();
    let uncompacted_path = writer.path().to_path_buf();
    let mut kept: Vec<Entry> = seq_entries[..=promote_pos]
        .iter()
        .map(|seq| (*seq.entry).clone())
        .collect();
    let last_id = kept
        .last()
        .and_then(Entry::id)
        .map(|id| EntryId::from(id.to_owned()));
    kept.push(Entry::BackendChange {
        base: EntryBase {
            id: EntryId::from("bc-uncompacted".to_owned()),
            parent_id: last_id,
            timestamp: "2026-12-24T00:00:00Z".into(),
        },
        from: SessionBackend::Native,
        to: SessionBackend::Driver {
            driver: "fake".into(),
        },
        seeded: false,
    });
    for entry in kept {
        writer.append(entry).await.unwrap();
    }
    drop(writer);

    let mut reopen_opts = options(dir.path());
    reopen_opts.model = None;
    reopen_opts.host.tools = vec![HostTool::deferred(factory_fn)];
    let reopened = host
        .axo
        .open_session(&uncompacted_path, reopen_opts)
        .await
        .unwrap();
    assert_eq!(
        reopened.backend(),
        SessionBackend::Driver {
            driver: "fake".into()
        }
    );
    reopened.select_model("test/m").await.unwrap();
    let reopened_probe = reopened
        .tools()
        .into_iter()
        .find(|tool| tool.name == "probe")
        .expect("probe listed after Driver -> Native");
    assert!(
        reopened_probe.promoted,
        "Driver -> Native must restore promoted deferred tools from projected transcript via rebase_promoted()"
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn accept_result_reports_whether_backend_restore_seeded() {
    let dir = tempfile::tempdir().unwrap();
    let submit = reply_tool_calls(&[("y1", "yield", json!({"plan": "do it"}))]);
    let (host, state) = cross_backend_host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(submit.clone()),
            ScriptedTurn::Reply(submit),
        ],
    )
    .await;
    state.emit_initial_state.store(true, Ordering::Release);

    // Seeded restore: Driver -> Native reviewed mode -> yield -> accept_result switches back seeded.
    let mut seeded_opts = options(dir.path());
    seeded_opts.model = Some("fake/beta:high".into());
    let mut spec = remote_plan();
    spec.model = Some("test/m".into());
    seeded_opts.host.definitions.modes.push(spec.clone());
    let seeded_session = host.axo.create_session(seeded_opts).await.unwrap();
    within(seeded_session.prompt("hello")).await.unwrap();
    seeded_session.set_mode(Some("remote")).await.unwrap();
    within(seeded_session.prompt("plan")).await.unwrap();
    let pending = seeded_session
        .attach(None)
        .await
        .live
        .pending_result
        .unwrap();
    let accepted = seeded_session
        .accept_result(&pending.call_id, AcceptResultOptions::default())
        .await
        .unwrap();
    assert_eq!(accepted, ResultAccepted { seeded: true });
    seeded_session.shutdown().await;

    // Native restore: Native -> Native reviewed mode -> yield -> accept_result is unseeded.
    let mut native_opts = options(dir.path());
    native_opts.host.definitions.modes.push(spec);
    let native_session = host.axo.create_session(native_opts).await.unwrap();
    native_session.set_mode(Some("remote")).await.unwrap();
    within(native_session.prompt("plan")).await.unwrap();
    let pending = native_session
        .attach(None)
        .await
        .live
        .pending_result
        .unwrap();
    let accepted = native_session
        .accept_result(&pending.call_id, AcceptResultOptions::default())
        .await
        .unwrap();
    assert_eq!(accepted, ResultAccepted { seeded: false });
    native_session.shutdown().await;
}

#[tokio::test]
async fn fork_at_final_assistant_uses_fork_leaf_and_keeps_run_end_done() {
    let dir = tempfile::tempdir().unwrap();
    let factory = Arc::new(FakeDriverFactory::new("fake"));
    assert!(factory.caps.can_fork_leaf);
    assert!(!factory.caps.can_fork_at_entry);
    let state = factory.state.clone();
    state.emit_initial_state.store(true, Ordering::Release);
    let host = host_with_driver(dir.path(), Some(factory), json!({})).await;

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("turn one")).await.unwrap();
    // Append a trailing ModelChange after RunEnd(Done) / DriverState.
    session.select_model("fake/beta").await.unwrap();

    let parent_entries = session.attach(None).await.missed;
    let assistant_id = parent_entries
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::Assistant(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .unwrap();

    let forked = session.fork(&assistant_id).await.unwrap();
    assert_eq!(forked.outcome, ForkOutcome::Native);
    assert_eq!(state.fork_calls.load(Ordering::Acquire), 1);
    assert!(state.fork_at_calls.lock().unwrap().is_empty());

    let fork_entries = forked.session.attach(None).await.missed;
    assert!(
        fork_entries.iter().any(|seq| matches!(
            &*seq.entry,
            Entry::RunEnd {
                outcome: axo::RunOutcome::Done,
                ..
            }
        )),
        "fork must copy trailing RunEnd(Done): {fork_entries:?}"
    );
    assert!(
        !fork_entries.iter().any(|seq| matches!(
            &*seq.entry,
            Entry::RunEnd {
                outcome: axo::RunOutcome::Interrupted,
                reason: Some(reason),
                ..
            } if reason == "fork"
        )),
        "fork must not stamp a bogus RunEnd(Interrupted, \"fork\"): {fork_entries:?}"
    );
    assert!(
        fork_entries.iter().any(|seq| matches!(
            &*seq.entry,
            Entry::ModelChange { model_id, .. } if model_id == "beta"
        )),
        "fork must preserve trailing ModelChange: {fork_entries:?}"
    );
    forked.session.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn driver_to_native_fork_strips_driver_state_so_switching_back_creates_fresh_conversation() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(dir.path(), Vec::new()).await;
    state.emit_initial_state.store(true, Ordering::Release);

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("driver turn")).await.unwrap();
    session.select_model("test/m").await.unwrap();

    let leaf_id = session
        .attach(None)
        .await
        .missed
        .iter()
        .rev()
        .find_map(|seq| seq.entry.id().map(|id| EntryId(id.to_owned())))
        .unwrap();

    let forked = session.fork(&leaf_id).await.unwrap();
    assert_eq!(forked.outcome, ForkOutcome::Native);
    assert_eq!(forked.session.backend(), SessionBackend::Native);
    assert!(
        !forked
            .session
            .attach(None)
            .await
            .missed
            .iter()
            .any(|seq| matches!(&*seq.entry, Entry::DriverState { .. })),
        "Native fork must strip parent DriverState entries"
    );

    // Switching the fork back to fake/alpha must create a fresh conversation instead of resuming
    // or deleting the parent's conv 1.
    forked.session.select_model("fake/alpha").await.unwrap();
    assert!(
        !state
            .resumed_states
            .lock()
            .unwrap()
            .contains(&Some(json!({"conv": 1, "lineage": "L1"}))),
        "fork must never resume parent DriverState"
    );
    assert!(
        !state
            .deleted
            .lock()
            .unwrap()
            .contains(&json!({"conv": 1, "lineage": "L1"})),
        "fork must never delete parent DriverState"
    );
    let fork_states: Vec<Value> = forked
        .session
        .attach(None)
        .await
        .missed
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::DriverState { state, .. } => Some(state.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(fork_states, vec![json!({"conv": 2, "lineage": "L2"})]);
    forked.session.shutdown().await;
    session.shutdown().await;
}

#[tokio::test]
async fn mid_transcript_fork_across_round_trip_restores_current_backend_on_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("native one")),
            ScriptedTurn::Reply(reply_text("native three")),
            ScriptedTurn::Reply(reply_text("native B")),
        ],
    )
    .await;
    let mut factory = FakeDriverFactory::new("fake");
    factory.caps.can_compact = true;
    factory.caps.can_fork_at_entry = true;
    let state = factory.state.clone();
    state.emit_initial_state.store(true, Ordering::Release);
    host.axo.drivers().register(Arc::new(factory)).unwrap();

    // Case A: Native -> Driver -> Native, mid-transcript fork at Driver turn while on Native.
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    within(session.prompt("native one")).await.unwrap();
    session.select_model("fake/alpha").await.unwrap();
    within(session.prompt("driver two")).await.unwrap();
    let driver_assistant_id = session
        .attach(None)
        .await
        .missed
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::Assistant(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .unwrap();
    session.select_model("test/m").await.unwrap();
    within(session.prompt("native three")).await.unwrap();

    let fork_a = session.fork(&driver_assistant_id).await.unwrap();
    assert_eq!(fork_a.outcome, ForkOutcome::Native);
    assert_eq!(fork_a.session.backend(), SessionBackend::Native);
    let fork_a_path = fork_a.session.path().to_path_buf();
    let fork_a_entries = fork_a.session.attach(None).await.missed;
    assert!(
        !fork_a_entries
            .iter()
            .any(|seq| matches!(&*seq.entry, Entry::DriverState { .. }))
    );
    assert!(
        fork_a_entries.iter().any(|seq| matches!(
            &*seq.entry,
            Entry::BackendChange {
                from: SessionBackend::Driver { driver },
                to: SessionBackend::Native,
                seeded: false,
                ..
            } if driver == "fake"
        )),
        "expected BackendChange(Driver -> Native, seeded: false) in fork_a: {fork_a_entries:?}"
    );
    fork_a.session.shutdown().await;
    drop(fork_a);
    let reopened_a = host
        .axo
        .open_session(
            &fork_a_path,
            SessionOptions {
                model: None,
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    assert_eq!(reopened_a.backend(), SessionBackend::Native);
    reopened_a.shutdown().await;
    session.shutdown().await;

    // Case B (symmetric reverse): Driver -> Native -> Driver, mid-transcript fork at Native turn
    // while on Driver.
    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session2 = host.axo.create_session(opts).await.unwrap();
    within(session2.prompt("driver A")).await.unwrap();
    session2.select_model("test/m").await.unwrap();
    within(session2.prompt("native B")).await.unwrap();
    let native_assistant_id = session2
        .attach(None)
        .await
        .missed
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::Assistant(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .unwrap();
    session2.select_model("fake/alpha").await.unwrap();
    within(session2.prompt("driver C")).await.unwrap();

    let fork_b = session2.fork(&native_assistant_id).await.unwrap();
    let expected_driver = SessionBackend::Driver {
        driver: "fake".into(),
    };
    assert_eq!(fork_b.session.backend(), expected_driver);
    let fork_b_path = fork_b.session.path().to_path_buf();
    fork_b.session.shutdown().await;
    drop(fork_b);
    let reopened_b = host
        .axo
        .open_session(
            &fork_b_path,
            SessionOptions {
                model: None,
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    assert_eq!(reopened_b.backend(), expected_driver);
    reopened_b.shutdown().await;
    session2.shutdown().await;
}

#[tokio::test]
async fn non_steering_driver_degrades_broadcast_and_delivers_inline_wait_mail() {
    let dir = tempfile::tempdir().unwrap();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut factory = FakeDriverFactory::new("nonsteer");
    factory.caps.can_steer_mid_turn = false;
    *factory.state.mode.lock().unwrap() = FakeRunMode::GateThenReply {
        started: started.clone(),
        release: release.clone(),
    };
    let factory = Arc::new(factory);
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"b"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ack")); 6],
    )
    .await;
    host.axo.drivers().register(factory.clone()).unwrap();

    let parent = host.axo.create_session(options(dir.path())).await.unwrap();
    let child = within(parent.spawn(axo::SpawnRequest {
        task: "hold".into(),
        model: Some("nonsteer/alpha".into()),
        ..Default::default()
    }))
    .await
    .unwrap();
    within(started.notified()).await;

    // Broadcast to a running !can_steer_mid_turn child degrades to QueuedAfterTurn.
    let receipt = within(parent.broadcast("board update", None))
        .await
        .unwrap();
    let delivery = receipt
        .deliveries
        .iter()
        .find(|d| d.session_id == child.session.id())
        .expect("nonsteer child in broadcast deliveries");
    assert_eq!(delivery.status, axo::RecipientStatus::QueuedAfterTurn);

    // Switch to immediate reply so the degraded QueuedAfterTurn broadcast turn finishes cleanly.
    *factory.state.mode.lock().unwrap() = FakeRunMode::BoardReply;
    release.notify_one();
    common::runs_ended(&child.session, 2).await;
    common::until(|| !child.session.is_running()).await;
    let snap = parent.coordination_snapshot(None).unwrap();
    assert!(
        snap.messages
            .iter()
            .any(|m| m.kind == axo::MessageKind::Result && m.text == "board follow-up done"),
        "degraded Board follow-up result should land on the Board"
    );

    // Team member on !can_steer_mid_turn blocked in wait receives Mail inline.
    let waiting = Arc::new(Notify::new());
    let seen_wait_text = Arc::new(Mutex::new(None));
    *factory.state.mode.lock().unwrap() = FakeRunMode::WaitForMail {
        waiting: waiting.clone(),
        seen_wait_text: seen_wait_text.clone(),
    };
    host.api.lane(
        "b",
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "s1",
                "send",
                json!({"to":"team","message":"hello inline","wake":["a"]}),
            )])),
            ScriptedTurn::Reply(reply_text("b sent")),
        ],
    );

    let mut team_opts = options(dir.path());
    team_opts.host.definitions.agents = vec![
        axo::AgentSpec {
            name: "alpha".into(),
            description: "Alpha".into(),
            model: Some("nonsteer/alpha".into()),
            ..Default::default()
        },
        axo::AgentSpec {
            name: "beta".into(),
            description: "Beta".into(),
            model: Some("test/b".into()),
            ..Default::default()
        },
    ];
    let team_parent = host.axo.create_session(team_opts).await.unwrap();
    let _team = common::spawn_team(
        &team_parent,
        &[("a", "alpha", "wait"), ("b", "beta", "mail a")],
    )
    .await;
    within(waiting.notified()).await;
    common::entry(
        &team_parent,
        |e| matches!(e, Entry::JobEnd { job_id, text, .. } if job_id == "agent_1" && text == "waited inline"),
    )
    .await;
    let wait_text = seen_wait_text.lock().unwrap().clone().expect("wait output");
    assert!(wait_text.contains("hello inline"), "{wait_text}");
    assert!(
        !wait_text.contains("New messages arrived; they follow this result."),
        "{wait_text}"
    );
    team_parent.shutdown().await;
    parent.shutdown().await;
}

#[tokio::test]
async fn driven_child_broadcast_skips_unsupported() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("ready"))],
    )
    .await;
    let opts = options(dir.path());
    let cwd = opts.cwd.clone();
    let parent = host.axo.create_session(opts).await.unwrap();
    within(parent.prompt("init")).await.unwrap();
    let parent_path = parent.path().to_path_buf();
    let parent_id = parent.id().to_owned();

    // Write a SessionBackend::Driven child journal and attach it via Entry::ChildStart on parent.
    let child_path = parent_path.parent().unwrap().join("driven-child.jsonl");
    let mut child_header = axo::Header::new(cwd.clone(), None, None);
    child_header.backend = SessionBackend::Driven;
    child_header.spawn = Some(axo::SpawnLink {
        root_session_id: parent_id.clone(),
        parent_session_id: parent_id.clone(),
        call_id: None,
        depth: 1,
        agent: None,
        name: None,
        model: None,
        spec: Default::default(),
        limits: Default::default(),
        bash: Default::default(),
        writes: None,
        team: None,
    });
    let child_id = child_header.id.clone();
    let child_info = Entry::SessionInfo {
        base: axo::EntryBase::new(EntryId("info".into()), None),
        name: Some("driven-child".into()),
        icon: None,
        source: None,
    };
    let mut child_bytes = serde_json::to_vec(&child_header).unwrap();
    child_bytes.push(b'\n');
    serde_json::to_writer(&mut child_bytes, &child_info).unwrap();
    child_bytes.push(b'\n');
    std::fs::write(&child_path, child_bytes).unwrap();

    parent.shutdown().await;
    drop(parent);

    let start_entry = Entry::ChildStart {
        base: axo::EntryBase::new(EntryId("child-start".into()), None),
        session_id: parent_id.clone(),
        job_id: "agent_1".into(),
        call_id: None,
        child_session_id: child_id.clone(),
        child_path: child_path.clone(),
        agent: None,
        model: "driven".into(),
        team: None,
    };
    let mut root_text = std::fs::read_to_string(&parent_path).unwrap();
    root_text.push_str(&serde_json::to_string(&start_entry).unwrap());
    root_text.push('\n');
    std::fs::write(&parent_path, root_text).unwrap();

    let parent = host
        .axo
        .open_session(&parent_path, options(dir.path()))
        .await
        .unwrap();

    let direct = within(parent.broadcast("hi driven", Some(vec![child_id.clone()])))
        .await
        .unwrap();
    assert_eq!(
        direct.deliveries[0].status,
        axo::RecipientStatus::SkippedUnsupported
    );

    let board = within(parent.broadcast("board to driven", None))
        .await
        .unwrap();
    let delivery = board
        .deliveries
        .iter()
        .find(|d| d.session_id == child_id)
        .expect("driven child in broadcast deliveries");
    assert_eq!(
        delivery.status,
        axo::RecipientStatus::SkippedUnsupported,
        "Driven child must be SkippedUnsupported in broadcast, got {:?}",
        delivery.status
    );

    parent.shutdown().await;
}

#[tokio::test]
async fn driver_to_native_is_instant_without_backend_switch_maintenance_and_shutdown_awaits_teardown()
{
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(dir.path(), Vec::new()).await;
    *state.shutdown_delay.lock().unwrap() = Some(std::time::Duration::from_millis(350));

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    let mut events = session.attach(None).await.events;

    let started = std::time::Instant::now();
    session.select_model("test/m").await.unwrap();
    let elapsed = started.elapsed();

    assert!(
        elapsed < std::time::Duration::from_millis(100),
        "Driver -> Native switch must not wait for old driver shutdown (took {elapsed:?})"
    );
    assert_eq!(session.backend(), SessionBackend::Native);
    assert_eq!(
        state.shutdown_count.load(Ordering::Acquire),
        0,
        "old driver shutdown should still be running detached"
    );

    let drained = drain(&mut events);
    assert!(
        drained.iter().any(|event| matches!(
            &**event,
            SessionEvent::BackendChanged {
                backend: SessionBackend::Native,
                ..
            }
        )),
        "expected BackendChanged to Native"
    );
    assert!(
        !drained.iter().any(|event| matches!(
            &**event,
            SessionEvent::MaintenanceStart {
                kind: axo::MaintenanceKind::BackendSwitch
            } | SessionEvent::MaintenanceEnd {
                kind: axo::MaintenanceKind::BackendSwitch,
                ..
            }
        )),
        "Driver -> Native must not emit BackendSwitch maintenance events: {drained:?}"
    );

    session.shutdown().await;
    assert_eq!(
        state.shutdown_count.load(Ordering::Acquire),
        1,
        "Session::shutdown must await detached driver teardown"
    );
}

#[tokio::test]
async fn rapid_driver_native_driver_awaits_detached_teardown_before_starting_next_driver() {
    let dir = tempfile::tempdir().unwrap();
    let (host, state) = cross_backend_host(dir.path(), Vec::new()).await;
    state.emit_initial_state.store(true, Ordering::Release);
    *state.shutdown_delay.lock().unwrap() = Some(std::time::Duration::from_millis(300));

    let mut opts = options(dir.path());
    opts.model = Some("fake/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    state.lifecycle_log.lock().unwrap().clear();

    let started = std::time::Instant::now();
    session.select_model("test/m").await.unwrap();
    assert!(
        started.elapsed() < std::time::Duration::from_millis(100),
        "Driver -> Native switch should return immediately"
    );
    assert_eq!(state.shutdown_count.load(Ordering::Acquire), 0);

    session.select_model("fake/alpha").await.unwrap();
    let log = state.lifecycle_log.lock().unwrap().clone();
    assert_eq!(
        log,
        vec!["shutdown_done", "resume"],
        "previous driver shutdown must finish before the next driver starts"
    );

    session.shutdown().await;
    assert_eq!(
        state.shutdown_count.load(Ordering::Acquire),
        2,
        "Session::shutdown must stop the restarted driver and await all teardowns"
    );
}

#[derive(Debug, Clone)]
struct RecordedNavCall {
    mode: DriverNavigateMode,
    has_history: bool,
    history_seed: Option<String>,
}

#[derive(Default)]
struct NavDriverState {
    conv_seq: AtomicUsize,
    nav_calls: Mutex<Vec<RecordedNavCall>>,
    fail_next_nav: Mutex<Option<String>>,
    hang_next_run: std::sync::atomic::AtomicBool,
    run_started: Notify,
    active_state: Mutex<Option<Value>>,
}

struct NavDriverFactory {
    id: String,
    state: Arc<NavDriverState>,
}

struct NavDriver {
    id: String,
    cx: DriverInitContext,
    state: Arc<NavDriverState>,
    conv_state: Mutex<Option<Value>>,
}

impl NavDriverFactory {
    fn new(id: &str) -> Self {
        Self {
            id: id.into(),
            state: Arc::new(NavDriverState::default()),
        }
    }

    fn alloc_state(&self, conv: &str, lineage: &str) -> Value {
        json!({ "acpSessionId": conv, "lineageId": lineage })
    }
}

#[async_trait]
impl SessionDriverFactory for NavDriverFactory {
    fn id(&self) -> &str {
        &self.id
    }

    fn display_name(&self) -> &str {
        "Nav Test Driver"
    }

    fn models(&self) -> Vec<DriverModel> {
        vec![driver_model(&self.id, "alpha")]
    }

    async fn create(&self, cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, Error> {
        let n = self.state.conv_seq.fetch_add(1, Ordering::AcqRel) + 1;
        let id = format!("S{n}");
        let conv = self.alloc_state(&id, &id);
        *self.state.active_state.lock().unwrap() = Some(conv.clone());
        Ok(Arc::new(NavDriver {
            id: self.id.clone(),
            cx,
            state: Arc::clone(&self.state),
            conv_state: Mutex::new(Some(conv)),
        }))
    }

    async fn resume(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, Error> {
        let conv = match saved_state {
            Some(s) => s,
            None => {
                let n = self.state.conv_seq.fetch_add(1, Ordering::AcqRel) + 1;
                let id = format!("S{n}");
                self.alloc_state(&id, &id)
            }
        };
        *self.state.active_state.lock().unwrap() = Some(conv.clone());
        Ok(Arc::new(NavDriver {
            id: self.id.clone(),
            cx,
            state: Arc::clone(&self.state),
            conv_state: Mutex::new(Some(conv)),
        }))
    }
}

#[async_trait]
impl SessionDriver for NavDriver {
    fn capabilities(&self) -> SessionCapabilities {
        SessionCapabilities {
            can_prompt: true,
            can_steer_mid_turn: false,
            can_compact: false,
            can_shake: false,
            can_navigate: true,
            can_fork_leaf: true,
            can_fork_at_entry: true,
            can_fork_while_running: false,
            can_side: false,
            can_resume: true,
            can_switch_model: true,
            can_switch_thinking: false,
            can_switch_tier: false,
        }
    }

    fn initial_model(&self) -> Option<DriverModel> {
        Some(driver_model(&self.id, "alpha"))
    }

    fn initial_state(&self) -> Option<Value> {
        self.conv_state.lock().unwrap().clone()
    }

    fn state_conversation_id<'a>(&self, state: &'a Value) -> Option<&'a str> {
        state.get("acpSessionId").and_then(Value::as_str)
    }

    async fn navigate(
        &self,
        mut req: DriverNavigateRequest,
    ) -> Result<DriverNavigateOutcome, Error> {
        let history_seed = match &req.mode {
            DriverNavigateMode::Fresh => req.take_history_seed(),
            DriverNavigateMode::Resume { .. } | DriverNavigateMode::ForkAt { .. } => None,
        };
        self.state.nav_calls.lock().unwrap().push(RecordedNavCall {
            mode: req.mode.clone(),
            has_history: req.has_history,
            history_seed,
        });
        if let Some(msg) = self.state.fail_next_nav.lock().unwrap().take() {
            return Err(Error::InvalidInput(msg));
        }
        let next = match req.mode {
            DriverNavigateMode::Resume { state } => state,
            DriverNavigateMode::ForkAt { checkpoint, .. } => {
                let n = self.state.conv_seq.fetch_add(1, Ordering::AcqRel) + 1;
                let lineage = checkpoint
                    .get("lineage")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown");
                json!({ "acpSessionId": format!("S{n}"), "lineageId": lineage })
            }
            DriverNavigateMode::Fresh => {
                let n = self.state.conv_seq.fetch_add(1, Ordering::AcqRel) + 1;
                let id = format!("S{n}");
                json!({ "acpSessionId": id, "lineageId": id })
            }
        };
        *self.conv_state.lock().unwrap() = Some(next.clone());
        *self.state.active_state.lock().unwrap() = Some(next.clone());
        Ok(DriverNavigateOutcome {
            state: Some(next),
            fallback_notice: None,
        })
    }

    async fn run(
        &self,
        run: Arc<DriverRun>,
        input: Vec<QueuedMessage>,
        cancel: RunCancel,
    ) -> Result<RunOutcome, Error> {
        let state = self.conv_state.lock().unwrap().clone();
        let sub_id = input.first().and_then(|m| m.id.clone());
        if self.state.hang_next_run.swap(false, Ordering::AcqRel) {
            run.commit_user_messages_with_state(
                input,
                state.map(|s| (self.id.clone(), s, sub_id)),
            )
            .await?;
            self.state.run_started.notify_one();
            cancel.cancelled().await;
            return Ok(RunOutcome::Aborted(
                cancel.reason().unwrap_or(CancelReason::User),
            ));
        }

        let conv_id = state
            .as_ref()
            .and_then(|s| s.get("acpSessionId"))
            .and_then(Value::as_str)
            .unwrap_or("?")
            .to_owned();
        let lineage = state
            .as_ref()
            .and_then(|s| s.get("lineageId"))
            .and_then(Value::as_str)
            .unwrap_or("?")
            .to_owned();
        let turn_tokens = match input.first().map(|msg| &msg.message) {
            Some(AgentMessage::Llm(Message::User(u)))
                if u.content
                    .iter()
                    .any(|b| matches!(b, UserBlock::Text { text } if text.contains("turn 1"))) =>
            {
                1_000
            }
            Some(AgentMessage::Llm(Message::User(u)))
                if u.content
                    .iter()
                    .any(|b| matches!(b, UserBlock::Text { text } if text.contains("turn 2"))) =>
            {
                5_000
            }
            _ => 2_000,
        };
        run.commit_user_messages_with_state(
            input,
            state.map(|s| (self.id.clone(), s, sub_id)),
        )
        .await?;
        let mut reply = reply_text(&format!("reply from {conv_id}"));
        reply.api = ApiKind::ProviderEncoded;
        reply.provider = self.id.clone();
        reply.model = "alpha".into();
        reply.stop_reason = StopReason::Stop;
        reply.timestamp = now_ms();
        reply.usage.input = turn_tokens;
        reply.usage.total_tokens = turn_tokens;
        let cp = json!({ "lineage": lineage, "messageId": format!("step-{conv_id}") });
        run.commit_round(reply, Vec::new(), Some(cp)).await?;
        let _ = self.cx.session_id();
        Ok(RunOutcome::Done)
    }
}

fn assistant_ids(entries: &[axo::SeqEntry]) -> Vec<EntryId> {
    entries
        .iter()
        .filter_map(|s| match &*s.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::Assistant(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn navigate_driver_edit_turns_progression_switch_back_and_reload() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(dir.path(), Vec::new()).await;
    let factory = Arc::new(NavDriverFactory::new("nav"));
    let state = Arc::clone(&factory.state);
    host.axo.drivers().register(factory).unwrap();

    let mut opts = options(dir.path());
    opts.model = Some("nav/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    let path = session.path().to_path_buf();

    // Turn 1 and Turn 2 on S1.
    within(session.prompt("turn 1")).await.unwrap();
    within(session.prompt("turn 2")).await.unwrap();
    let ids = assistant_ids(&session.attach(None).await.missed);
    assert_eq!(ids.len(), 2);
    let (a1, a2) = (&ids[0], &ids[1]);

    // Edit Turn 2 -> S1 progressed past a1 -> ForkAt(checkpoint, state=S1) -> S2 (lineage S1).
    within(session.navigate(Some(a1.clone())))
        .await
        .unwrap();
    let calls = state.nav_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    match &calls[0].mode {
        DriverNavigateMode::ForkAt { state, .. } => {
            assert_eq!(
                state.as_ref().and_then(|s| s.get("acpSessionId")),
                Some(&json!("S1"))
            );
        }
        other => panic!("expected ForkAt, got {other:?}"),
    }
    assert!(calls[0].has_history);
    assert!(calls[0].history_seed.is_none(), "ForkAt must not force lazy seed");
    assert_eq!(
        state.active_state.lock().unwrap().as_ref().unwrap(),
        &json!({ "acpSessionId": "S2", "lineageId": "S1" })
    );

    // Run Turn 2b on Branch 2 (S2).
    within(session.prompt("turn 2b")).await.unwrap();

    // Switch < 1/2 > back to Branch 1 tip (a2) -> S1 did NOT progress outside Branch 1 -> Resume(S1).
    within(session.navigate(Some(a2.clone())))
        .await
        .unwrap();
    let calls = state.nav_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    assert!(matches!(calls[1].mode, DriverNavigateMode::Resume { .. }));
    assert_eq!(
        state.active_state.lock().unwrap().as_ref().unwrap(),
        &json!({ "acpSessionId": "S1", "lineageId": "S1" })
    );

    // Edit Turn 1 (target = None) -> Fresh with has_history=false, history_seed=None.
    within(session.navigate(None))
        .await
        .unwrap();
    let calls = state.nav_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 3);
    assert!(matches!(calls[2].mode, DriverNavigateMode::Fresh));
    assert!(!calls[2].has_history);
    assert!(calls[2].history_seed.is_none());

    // Reload sees driver_state.fresh == true!
    session.shutdown().await;
    let (_, entries) = host.axo.open_session_read(&path).await.unwrap();
    let proj = axo::project(&entries, None);
    let ds = proj.driver_state.expect("driver_state present after navigate");
    assert!(ds.fresh, "reloaded session must see fresh driver_state");
    assert_eq!(ds.state["acpSessionId"], "S3");
}

#[tokio::test]
async fn navigate_driver_stop_before_reply_detects_dispatched_progression() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(dir.path(), Vec::new()).await;
    let factory = Arc::new(NavDriverFactory::new("nav"));
    let state = Arc::clone(&factory.state);
    host.axo.drivers().register(factory).unwrap();

    let mut opts = options(dir.path());
    opts.model = Some("nav/alpha".into());
    let session = Arc::new(host.axo.create_session(opts).await.unwrap());

    within(session.prompt("turn 1")).await.unwrap();
    let a1 = assistant_ids(&session.attach(None).await.missed)[0].clone();

    // Start Turn 2 and cancel before reply -> DriverState(S1, last_dispatched_submission_id: Some).
    state.hang_next_run.store(true, Ordering::Release);
    let s = Arc::clone(&session);
    let handle = tokio::spawn(async move { s.prompt("turn 2 aborted").await });
    within(state.run_started.notified()).await;
    session.abort();
    let outcome = within(handle).await.unwrap().unwrap();
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));

    // Edit Turn 2 -> S1 progressed via dispatched submission -> ForkAt!
    within(session.navigate(Some(a1)))
        .await
        .unwrap();
    let calls = state.nav_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert!(matches!(calls[0].mode, DriverNavigateMode::ForkAt { .. }));
    session.shutdown().await;
}

#[tokio::test]
async fn navigate_driver_cross_backend_preserved_and_failure_keeps_journal() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("native t1")),
            ScriptedTurn::Reply(reply_text("native t3")),
        ],
    )
    .await;
    let factory = Arc::new(NavDriverFactory::new("nav"));
    let state = Arc::clone(&factory.state);
    host.axo.drivers().register(factory).unwrap();

    // Start Native, run Turn 1, switch in-place to nav driver, run Turn 2, then reload.
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    let path = session.path().to_path_buf();
    within(session.prompt("native turn 1")).await.unwrap();
    let native_a1 = assistant_ids(&session.attach(None).await.missed)[0].clone();
    within(session.select_model("nav/alpha")).await.unwrap();
    within(session.prompt("nav turn 2")).await.unwrap();
    let nav_a2 = assistant_ids(&session.attach(None).await.missed)
        .pop()
        .unwrap();
    session.shutdown().await;
    drop(session);

    let reopened = host
        .axo
        .open_session(
            &path,
            SessionOptions {
                model: None,
                recovery: RecoveryPolicy::Resume,
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    assert_eq!(
        reopened.backend(),
        SessionBackend::Driver {
            driver: "nav".into()
        }
    );

    // Driver navigate failure must leave the journal untouched.
    let before_len = reopened.attach(None).await.missed.len();
    *state.fail_next_nav.lock().unwrap() = Some("boom".into());
    let err = within(reopened.navigate(Some(nav_a2.clone())))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput(_)), "got {err:?}");
    let after_entries = reopened.attach(None).await.missed;
    assert_eq!(after_entries.len(), before_len);

    // No-op navigate to current leaf with resumable state does not call driver.navigate.
    let leaf_id = after_entries
        .iter()
        .rev()
        .find_map(|s| s.entry.id().map(|id| EntryId(id.to_owned())))
        .unwrap();
    state.nav_calls.lock().unwrap().clear();
    within(reopened.navigate(Some(leaf_id)))
        .await
        .unwrap();
    assert!(state.nav_calls.lock().unwrap().is_empty());

    // Native -> Driver: navigating back to Native Turn 1 preserves live Driver backend
    // with Fresh + lazy seed and appends Entry::BackendChange(Native -> Driver("nav")).
    within(reopened.navigate(Some(native_a1))).await.unwrap();
    let calls = state.nav_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    assert!(matches!(calls[0].mode, DriverNavigateMode::Fresh));
    assert!(calls[0].has_history);
    assert!(calls[0].history_seed.is_some());
    assert_eq!(
        reopened.backend(),
        SessionBackend::Driver {
            driver: "nav".into()
        }
    );
    let entries = reopened.attach(None).await.missed;
    assert!(matches!(
        entries.iter().rev().find_map(|s| match &*s.entry {
            Entry::BackendChange { from, to, seeded, .. } => Some((from.clone(), to.clone(), *seeded)),
            _ => None,
        }),
        Some((SessionBackend::Native, SessionBackend::Driver { ref driver }, true)) if driver == "nav"
    ));

    // Navigating to None on Driver when initial backend was Native also records BackendChange.
    within(reopened.navigate(None)).await.unwrap();
    let calls = state.nav_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    assert!(matches!(calls[1].mode, DriverNavigateMode::Fresh));
    assert!(!calls[1].has_history);
    assert!(calls[1].history_seed.is_none());
    reopened.shutdown().await;
    drop(reopened);
    let (_, loaded) = host.axo.open_session_read(&path).await.unwrap();
    assert_eq!(
        axo::project(&loaded, None).backend,
        Some(SessionBackend::Driver {
            driver: "nav".into()
        })
    );

    // Driver -> Native: navigating back to earlier Driver turn emits BackendChange(Driver -> Native)
    // and reopening restores SessionBackend::Native.
    let reopened2 = host
        .axo
        .open_session(
            &path,
            SessionOptions {
                model: None,
                recovery: RecoveryPolicy::Resume,
                ..options(dir.path())
            },
        )
        .await
        .unwrap();
    within(reopened2.select_model("test/m")).await.unwrap();
    within(reopened2.prompt("native turn 3")).await.unwrap();
    within(reopened2.navigate(Some(nav_a2))).await.unwrap();
    assert_eq!(reopened2.backend(), SessionBackend::Native);
    reopened2.shutdown().await;
    let (_, loaded2) = host.axo.open_session_read(&path).await.unwrap();
    assert_eq!(axo::project(&loaded2, None).backend, Some(SessionBackend::Native));
}

#[tokio::test]
async fn navigate_driver_syncs_context_usage_and_emits_context_event() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(dir.path(), Vec::new()).await;
    let factory = Arc::new(NavDriverFactory::new("nav"));
    host.axo.drivers().register(factory).unwrap();

    let mut opts = options(dir.path());
    opts.model = Some("nav/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("turn 1")).await.unwrap();
    within(session.prompt("turn 2")).await.unwrap();
    let ids = assistant_ids(&session.attach(None).await.missed);
    let a1 = ids[0].clone();

    let mut events = session.attach(None).await.events;
    within(session.navigate(Some(a1))).await.unwrap();
    let emitted = drain(&mut events);
    assert!(
        emitted.iter().any(|ev| matches!(
            &**ev,
            SessionEvent::Context(ctx) if ctx.tokens == 1_000 && ctx.window == 128_000
        )),
        "expected Context(1000, 128000) on navigate to turn 1, got: {emitted:?}"
    );
    let ctx = session.context_usage().expect("context usage present");
    assert_eq!(ctx.tokens, 1_000);
    assert_eq!(ctx.window, 128_000);
    session.shutdown().await;
}

#[tokio::test]
async fn navigate_driver_resumes_s1_after_native_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(dir.path(), vec![ScriptedTurn::Reply(reply_text("native mid"))]).await;
    let factory = Arc::new(NavDriverFactory::new("nav"));
    let state = Arc::clone(&factory.state);
    host.axo.drivers().register(factory).unwrap();

    let mut opts = options(dir.path());
    opts.model = Some("nav/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("turn 1")).await.unwrap();
    let a1 = assistant_ids(&session.attach(None).await.missed)[0].clone();

    // Driver(S1) -> Native -> native turn -> Driver -> navigate back to a1.
    // entry_active_conv_id must stop at Entry::BackendChange so native turn does not mark S1 progressed.
    within(session.select_model("test/m")).await.unwrap();
    within(session.prompt("native turn")).await.unwrap();
    within(session.select_model("nav/alpha")).await.unwrap();
    state.nav_calls.lock().unwrap().clear();

    within(session.navigate(Some(a1))).await.unwrap();
    let calls = state.nav_calls.lock().unwrap().clone();
    assert_eq!(calls.len(), 1);
    match &calls[0].mode {
        DriverNavigateMode::Resume { state } => {
            assert_eq!(state["acpSessionId"], "S1");
        }
        other => panic!("expected Resume(S1) after Native roundtrip, got {other:?}"),
    }
    session.shutdown().await;
}

struct DelayedDeleteDriverFactory {
    inner: FakeDriverFactory,
    delete_delay: std::time::Duration,
    log: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl SessionDriverFactory for DelayedDeleteDriverFactory {
    fn id(&self) -> &str {
        self.inner.id()
    }

    fn display_name(&self) -> &str {
        self.inner.display_name()
    }

    fn models(&self) -> Vec<DriverModel> {
        self.inner.models()
    }

    async fn create(&self, cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, Error> {
        self.log.lock().unwrap().push("b_create".into());
        self.inner.create(cx).await
    }

    async fn resume(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, Error> {
        self.log.lock().unwrap().push("b_resume".into());
        self.inner.resume(cx, saved_state).await
    }

    async fn delete_session(&self, saved_state: Value) -> Result<(), Error> {
        tokio::time::sleep(self.delete_delay).await;
        self.log.lock().unwrap().push("b_delete_done".into());
        self.inner.delete_session(saved_state).await
    }
}

#[tokio::test]
async fn cross_driver_switch_retiring_stale_b_blocks_subsequent_b_start() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host(dir.path(), Vec::new()).await;

    let factory_a = FakeDriverFactory::new("a");
    factory_a.state.emit_initial_state.store(true, Ordering::Release);
    host.axo.drivers().register(Arc::new(factory_a)).unwrap();

    let factory_b = FakeDriverFactory::new("b");
    factory_b.state.emit_initial_state.store(true, Ordering::Release);
    let log = Arc::new(Mutex::new(Vec::new()));
    host.axo
        .drivers()
        .register(Arc::new(DelayedDeleteDriverFactory {
            inner: factory_b,
            delete_delay: std::time::Duration::from_millis(300),
            log: Arc::clone(&log),
        }))
        .unwrap();

    // Start on Driver B, emit state B1, switch to A and run a turn so B1 is stale.
    let mut opts = options(dir.path());
    opts.model = Some("b/alpha".into());
    let session = host.axo.create_session(opts).await.unwrap();
    within(session.prompt("b turn 1")).await.unwrap();
    within(session.select_model("a/alpha")).await.unwrap();
    within(session.prompt("a turn 2")).await.unwrap();
    log.lock().unwrap().clear();

    // A -> B retires stale state B1 on a detached task tagged with both "a" and "b".
    within(session.select_model("b/alpha")).await.unwrap();
    // Rapid B -> Native -> B must await B1's detached deletion before starting B again.
    within(session.select_model("test/m")).await.unwrap();
    within(session.select_model("b/alpha")).await.unwrap();

    let recorded = log.lock().unwrap().clone();
    let delete_pos = recorded
        .iter()
        .position(|e| e == "b_delete_done")
        .expect("b_delete_done recorded");
    let last_start = recorded
        .iter()
        .rposition(|e| e == "b_create" || e == "b_resume")
        .expect("second B start recorded");
    assert!(
        delete_pos < last_start,
        "stale B retirement must finish before subsequent B start: {recorded:?}"
    );
    session.shutdown().await;
}
