//! Ordering and lifecycle invariants of the agent loop (`plan/design.md` "Agent loop"),
//! exercised through the public `Agent` API with a scripted provider.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use axo_agent::{
    AfterToolCallContext, AfterToolCallResult, Agent, AgentConfig, AgentContext, AgentEvent,
    AgentMessage, BeforeToolCallContext, Blocked, CancelReason, ExecutionMode, HookError,
    InputQueue, LoopHooks, MessageOrigin, Persist, PersistError, QueueMode, QueuedMessage,
    RunOutcome, SteerSignal, Tool, ToolCallDecision, ToolContext, ToolError, ToolHooks,
    ToolInvocationId, ToolOutput, ToolRuntime, TurnContext, TurnFinish, execute_top_level_call,
};
use axo_ai::testing::{reply_text, reply_tool_calls, scripted_model};
use axo_ai::{
    AssistantBlock, AssistantEvent, AssistantMessage, JsonMap, Message, Model, ScriptedApi,
    ScriptedTurn, ServiceTier, StopReason, ThinkingLevel, ToolCall, ToolResultMessage, UserBlock,
    UserMessage, now_ms,
};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const TIMEOUT: Duration = Duration::from_secs(10);

fn user(text: &str) -> AgentMessage {
    AgentMessage::Llm(Message::User(UserMessage {
        content: vec![UserBlock::Text { text: text.into() }],
        timestamp: now_ms(),
    }))
}

fn first_text(content: &[UserBlock]) -> String {
    content
        .iter()
        .find_map(UserBlock::as_text)
        .map(str::to_owned)
        .unwrap_or_default()
}

/// A short label for a message; `None` for system messages (tool declarations), which the
/// loop inserts on its own and these tests ignore.
fn describe(message: &Message) -> Option<String> {
    match message {
        Message::System(_) => None,
        Message::User(user) => Some(format!("user:{}", first_text(&user.content))),
        Message::Assistant(assistant) => Some(format!("assistant:{:?}", assistant.stop_reason)),
        Message::ToolResult(result) => Some(format!("result:{}", result.tool_call_id)),
    }
}

/// The non-system messages of one request, as labels.
fn convo(messages: &[Message]) -> Vec<String> {
    messages.iter().filter_map(describe).collect()
}

fn labels(items: &[&str]) -> Vec<String> {
    items.iter().map(|item| (*item).to_owned()).collect()
}

/// Every tool call of an assistant message is immediately followed by its result, in call
/// order, with nothing in between.
fn assert_results_adjacent(messages: &[Message]) {
    for (index, message) in messages.iter().enumerate() {
        if let Message::Assistant(assistant) = message {
            for (offset, call) in assistant.tool_calls().enumerate() {
                match messages.get(index + 1 + offset) {
                    Some(Message::ToolResult(result)) if result.tool_call_id == call.id => {}
                    other => panic!(
                        "call {} is not followed by its result; found {:?}",
                        call.id,
                        other.and_then(describe)
                    ),
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------------------
// Recording hooks + persistence
// ---------------------------------------------------------------------------------------

/// Records hook calls and persisted events into one ordered log. Each entry carries the
/// number of provider requests made when it was recorded.
struct Recorder {
    api: Arc<ScriptedApi>,
    log: Mutex<Vec<(String, usize)>>,
    results: Mutex<Vec<ToolResultMessage>>,
    assistants: Mutex<Vec<AssistantMessage>>,
    before_calls: Mutex<Vec<ToolCall>>,
    exec_ends: Mutex<Vec<(String, bool)>>,
    /// The `MessageEnd` label and origin of every persisted message, in order.
    origins: Mutex<Vec<(String, MessageOrigin)>>,
    /// Call ids whose `before_tool_call` fails.
    block: Vec<String>,
    /// Per-call-id delay inside `before_tool_call`.
    prep_delay_ms: Vec<(String, u64)>,
    /// Delay inside `persist` for `MessageEnd`, to expose a loop that doesn't await it.
    slow_persist: bool,
    recover: bool,
    skip_tools: bool,
    wait_prepare: bool,
    wait_finish: bool,
    hook_failure: bool,
    prepare_failure: bool,
    /// `prepare_turn` fails.
    turn_failure: bool,
    replace_final: bool,
    switch_model: bool,
    /// `prepare_turn` selects `prepared-model` before every continuing request.
    select_in_prepare: bool,
    agent: OnceLock<Weak<Agent>>,
    entered: Notify,
    stream_started: Notify,
    call_streamed: Notify,
    finished_results: Mutex<Vec<Vec<String>>>,
    finished_models: Mutex<Vec<String>>,
}

impl Recorder {
    fn push(&self, name: String) {
        let requests = self.api.requests().len();
        self.log.lock().unwrap().push((name, requests));
    }

    fn names(&self) -> Vec<String> {
        self.log
            .lock()
            .unwrap()
            .iter()
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn position(&self, name: &str) -> usize {
        self.names()
            .iter()
            .position(|entry| entry == name)
            .unwrap_or_else(|| panic!("{name} not in log {:?}", self.names()))
    }

    fn result(&self, id: &str) -> ToolResultMessage {
        let results = self.results.lock().unwrap();
        let matching: Vec<_> = results.iter().filter(|r| r.tool_call_id == id).collect();
        assert_eq!(matching.len(), 1, "exactly one persisted result for {id}");
        matching[0].clone()
    }

    fn origin(&self, label: &str) -> MessageOrigin {
        let origins = self.origins.lock().unwrap();
        let matching: Vec<_> = origins.iter().filter(|(name, _)| name == label).collect();
        assert_eq!(matching.len(), 1, "exactly one {label} in {origins:?}");
        matching[0].1.clone()
    }
}

#[async_trait]
impl LoopHooks for Recorder {
    async fn finish_turn(
        &self,
        turn: TurnContext<'_>,
        cancel: &CancellationToken,
    ) -> Result<TurnFinish, HookError> {
        self.finished_results.lock().unwrap().push(
            turn.tool_results
                .iter()
                .map(|result| result.tool_call_id.clone())
                .collect(),
        );
        self.finished_models
            .lock()
            .unwrap()
            .push(turn.model.id.clone());
        self.push("finish_turn".into());
        if self.wait_finish {
            self.entered.notify_one();
            cancel.cancelled().await;
        }
        if self.hook_failure {
            return Err(HookError("maintenance failed".into()));
        }
        if self.recover
            && (turn.message.stop_reason == StopReason::Error
                || self.should_skip_tools(turn.message, turn.model))
        {
            return Ok(TurnFinish {
                continue_turn: true,
                messages: Some(vec![user("projected")]),
            });
        }
        if self.replace_final {
            return Ok(TurnFinish {
                continue_turn: false,
                messages: Some(vec![user("final projection")]),
            });
        }
        Ok(TurnFinish::default())
    }

    fn should_skip_tools(&self, response: &AssistantMessage, _model: &Model) -> bool {
        self.skip_tools && response.tool_calls().next().is_some()
    }

    async fn prepare_turn(
        &self,
        last: Option<TurnContext<'_>>,
        input: &[QueuedMessage],
        _cancel: &CancellationToken,
    ) -> Result<Vec<AgentMessage>, HookError> {
        self.push(format!("prepare_turn:{}", input.len()));
        if self.select_in_prepare && last.is_some() {
            let mut next = scripted_model();
            next.id = "prepared-model".into();
            self.agent.get().unwrap().upgrade().unwrap().set_selection(
                Some(next),
                ThinkingLevel::Off,
                ServiceTier::Standard,
            );
        }
        if self.turn_failure {
            return Err(HookError("turn failed".into()));
        }
        Ok(Vec::new())
    }

    async fn prepare_request(
        &self,
        _context: &AgentContext,
        cancel: &CancellationToken,
    ) -> Result<Option<Vec<AgentMessage>>, HookError> {
        if self.prepare_failure {
            return Err(HookError("preparation failed".into()));
        }
        if self.wait_prepare {
            self.entered.notify_one();
            cancel.cancelled().await;
            return Err(HookError("cancelled preparation".into()));
        }
        Ok(None)
    }
}

#[async_trait]
impl ToolHooks for Recorder {
    async fn before_tool_call(
        &self,
        call: BeforeToolCallContext<'_>,
        _cancel: &CancellationToken,
    ) -> Result<ToolCallDecision, ToolError> {
        let id = call.tool_call.id.clone();
        self.before_calls
            .lock()
            .unwrap()
            .push(call.tool_call.clone());
        if let Some((_, ms)) = self
            .prep_delay_ms
            .iter()
            .find(|(delayed, _)| *delayed == id)
        {
            tokio::time::sleep(Duration::from_millis(*ms)).await;
        }
        self.push(format!("before:{id}"));
        if self.block.contains(&id) {
            return Err(ToolError("hook exploded".into()));
        }
        Ok(ToolCallDecision::Allow)
    }
}

#[async_trait]
impl Persist for Recorder {
    async fn persist(&self, event: &AgentEvent) -> Result<(), PersistError> {
        let name = match event {
            AgentEvent::AgentStart => "AgentStart".to_owned(),
            AgentEvent::AgentEnd { .. } => "AgentEnd".to_owned(),
            AgentEvent::TurnStart => "TurnStart".to_owned(),
            AgentEvent::TurnEnd { .. } => "TurnEnd".to_owned(),
            AgentEvent::MessageUpdate { event } => {
                self.stream_started.notify_one();
                if matches!(
                    event,
                    AssistantEvent::ToolCallEnd {
                        block: AssistantBlock::ToolCall(call),
                        ..
                    } if call.id == "c1"
                ) {
                    self.call_streamed.notify_one();
                }
                return Ok(());
            }
            AgentEvent::MessageStart { .. } => return Ok(()),
            AgentEvent::ToolExecutionUpdate { .. } => return Ok(()),
            AgentEvent::MessageEnd { message, origin } => {
                if self.slow_persist {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                }
                let name = match message {
                    AgentMessage::Llm(message) => {
                        match message {
                            Message::ToolResult(result) => {
                                self.results.lock().unwrap().push(result.clone());
                            }
                            Message::Assistant(assistant) => {
                                self.assistants.lock().unwrap().push(assistant.clone());
                                if self.switch_model {
                                    let mut next = scripted_model();
                                    next.id = "next-model".into();
                                    self.agent.get().unwrap().upgrade().unwrap().set_selection(
                                        Some(next),
                                        ThinkingLevel::Off,
                                        ServiceTier::Standard,
                                    );
                                }
                            }
                            Message::System(_) | Message::User(_) => {}
                        }
                        match describe(message) {
                            Some(label) => format!("end:{label}"),
                            None => "end:system".to_owned(),
                        }
                    }
                    AgentMessage::Custom(_) => "end:custom".to_owned(),
                };
                self.origins
                    .lock()
                    .unwrap()
                    .push((name.clone(), origin.clone()));
                name
            }
            AgentEvent::ToolExecutionStart { call_id, .. } => format!("exec-start:{call_id}"),
            AgentEvent::ToolExecutionEnd {
                call_id, result, ..
            } => {
                self.exec_ends
                    .lock()
                    .unwrap()
                    .push((call_id.clone(), result.is_error));
                format!("exec-end:{call_id}")
            }
        };
        self.push(name);
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------
// Test tools
// ---------------------------------------------------------------------------------------

/// Shared observation of tool bodies: which calls started/finished and the peak number
/// running at once.
#[derive(Default)]
struct Probe {
    running: AtomicUsize,
    max_running: AtomicUsize,
    started: Mutex<Vec<String>>,
    finished: Mutex<Vec<String>>,
}

impl Probe {
    fn started(&self) -> Vec<String> {
        self.started.lock().unwrap().clone()
    }

    fn finished(&self) -> Vec<String> {
        self.finished.lock().unwrap().clone()
    }
}

/// Sleeps for the optional `ms` argument, recording into its probe.
struct ProbeTool {
    name: &'static str,
    mode: ExecutionMode,
    probe: Arc<Probe>,
    schema: Value,
}

fn probe_tool(name: &'static str, mode: ExecutionMode, probe: &Arc<Probe>) -> Arc<dyn Tool> {
    Arc::new(ProbeTool {
        name,
        mode,
        probe: probe.clone(),
        schema: json!({
            "type": "object",
            "properties": { "ms": { "type": "integer", "minimum": 0 } }
        }),
    })
}

#[async_trait]
impl Tool for ProbeTool {
    fn name(&self) -> &str {
        self.name
    }

    fn description(&self) -> &str {
        "Sleeps for `ms` milliseconds."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    fn execution_mode(&self) -> ExecutionMode {
        self.mode
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let call = cx.call;
        self.probe.started.lock().unwrap().push(call.id.clone());
        let running = self.probe.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.probe.max_running.fetch_max(running, Ordering::SeqCst);
        let ms = call
            .arguments
            .get("ms")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(ms)) => {}
            _ = cx.cancel.cancelled() => {}
        }
        self.probe.running.fetch_sub(1, Ordering::SeqCst);
        self.probe.finished.lock().unwrap().push(call.id.clone());
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: format!("{} done", call.id),
            }],
            ..ToolOutput::default()
        })
    }
}

/// Sequential tool whose result ends the run.
struct StopTool {
    schema: Value,
}

#[async_trait]
impl Tool for StopTool {
    fn name(&self) -> &str {
        "stop"
    }

    fn description(&self) -> &str {
        "Ends the run."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: "stopped".into(),
            }],
            end_run: true,
            ..ToolOutput::default()
        })
    }
}

struct Dispatcher {
    schema: Value,
}

#[async_trait]
impl Tool for Dispatcher {
    fn name(&self) -> &str {
        "call"
    }

    fn description(&self) -> &str {
        "Dispatches a deferred tool."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    fn target(&self, call: &ToolCall) -> Option<(String, JsonMap)> {
        Some((
            call.arguments.get("tool")?.as_str()?.to_owned(),
            call.arguments
                .get("args")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default(),
        ))
    }

    async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
        panic!("a routed dispatch must never execute the dispatcher")
    }
}

/// Always fails.
struct FailTool {
    schema: Value,
}

#[async_trait]
impl Tool for FailTool {
    fn name(&self) -> &str {
        "fail"
    }

    fn description(&self) -> &str {
        "Always fails."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
        Err(ToolError("tool failed".into()))
    }
}

/// Sequential tool that signals when it starts and then waits for cancellation.
struct GateTool {
    started: Notify,
    runs: AtomicUsize,
    schema: Value,
}

impl GateTool {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: Notify::new(),
            runs: AtomicUsize::new(0),
            schema: json!({ "type": "object" }),
        })
    }
}

#[async_trait]
impl Tool for GateTool {
    fn name(&self) -> &str {
        "gate"
    }

    fn description(&self) -> &str {
        "Waits until cancelled."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        cx.cancel.cancelled().await;
        Err(ToolError("gate cancelled".into()))
    }
}

/// Queues a steering and/or follow-up message on its agent while it runs.
struct QueueTool {
    agent: OnceLock<Weak<Agent>>,
    steer: bool,
    follow_up: bool,
    schema: Value,
}

impl QueueTool {
    fn new(steer: bool, follow_up: bool) -> Arc<Self> {
        Arc::new(Self {
            agent: OnceLock::new(),
            steer,
            follow_up,
            schema: json!({ "type": "object" }),
        })
    }
}

#[async_trait]
impl Tool for QueueTool {
    fn name(&self) -> &str {
        "queue"
    }

    fn description(&self) -> &str {
        "Queues messages on the agent."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let agent = self
            .agent
            .get()
            .and_then(Weak::upgrade)
            .expect("agent attached");
        if self.steer {
            agent.steer(user("steered").into());
        }
        if self.follow_up {
            agent.follow_up(user("followed").into());
        }
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: "queued".into(),
            }],
            ..ToolOutput::default()
        })
    }
}

/// Records what the steer signal reads: once on entry and, with `{"wait": true}`, again
/// after waiting for steering to become pending.
struct SteerTool {
    started: Notify,
    seen: Mutex<Vec<bool>>,
    schema: Value,
}

#[async_trait]
impl Tool for SteerTool {
    fn name(&self) -> &str {
        "steer"
    }

    fn description(&self) -> &str {
        "Observes the steer signal."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let mut steer = cx.steer.clone();
        self.seen.lock().unwrap().push(steer.is_pending());
        if cx.call.arguments.get("wait").and_then(Value::as_bool) == Some(true) {
            self.started.notify_one();
            steer.pending().await;
            self.seen.lock().unwrap().push(steer.is_pending());
        }
        Ok(ToolOutput::default())
    }
}

/// Sequential tool that records each call's invocation id. `{"steer": true}` queues a
/// steering message under id `"s1"`; `{"hang": true}` signals and waits for cancellation.
struct OriginTool {
    agent: OnceLock<Weak<Agent>>,
    invocations: Mutex<Vec<(String, ToolInvocationId)>>,
    started: Notify,
    schema: Value,
}

impl OriginTool {
    fn invocation(&self, id: &str) -> ToolInvocationId {
        self.invocations
            .lock()
            .unwrap()
            .iter()
            .find(|(call, _)| call == id)
            .map(|(_, invocation)| *invocation)
            .unwrap_or_else(|| panic!("{id} never executed"))
    }
}

#[async_trait]
impl Tool for OriginTool {
    fn name(&self) -> &str {
        "origin"
    }

    fn description(&self) -> &str {
        "Records its invocation."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.invocations
            .lock()
            .unwrap()
            .push((cx.call.id.clone(), cx.invocation));
        let flag = |name: &str| cx.call.arguments.get(name).and_then(Value::as_bool) == Some(true);
        if flag("steer") {
            let agent = self
                .agent
                .get()
                .and_then(Weak::upgrade)
                .expect("agent attached");
            agent.steer(QueuedMessage {
                message: user("steered"),
                id: Some("s1".into()),
            });
        }
        if flag("hang") {
            self.started.notify_one();
            cx.cancel.cancelled().await;
            return Err(ToolError("origin cancelled".into()));
        }
        Ok(ToolOutput::default())
    }
}

// ---------------------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------------------

struct Harness {
    agent: Arc<Agent>,
    api: Arc<ScriptedApi>,
    rec: Arc<Recorder>,
}

fn setup(
    turns: Vec<ScriptedTurn>,
    tools: Vec<Arc<dyn Tool>>,
    configure: impl FnOnce(&mut Recorder),
) -> Harness {
    let api = Arc::new(ScriptedApi::new(turns));
    let mut recorder = Recorder {
        api: api.clone(),
        log: Mutex::default(),
        results: Mutex::default(),
        assistants: Mutex::default(),
        before_calls: Mutex::default(),
        exec_ends: Mutex::default(),
        origins: Mutex::default(),
        block: Vec::new(),
        prep_delay_ms: Vec::new(),
        slow_persist: false,
        recover: false,
        skip_tools: false,
        wait_prepare: false,
        wait_finish: false,
        hook_failure: false,
        prepare_failure: false,
        turn_failure: false,
        replace_final: false,
        switch_model: false,
        select_in_prepare: false,
        agent: OnceLock::new(),
        entered: Notify::new(),
        stream_started: Notify::new(),
        call_streamed: Notify::new(),
        finished_results: Mutex::default(),
        finished_models: Mutex::default(),
    };
    configure(&mut recorder);
    let rec = Arc::new(recorder);
    let mut config = AgentConfig::new(api.clone(), scripted_model());
    config.tools = tools;
    config.hooks = rec.clone();
    config.runtime = ToolRuntime::new(vec![rec.clone()]);
    config.persist = Some(rec.clone());
    let agent = Agent::new(config);
    rec.agent.set(Arc::downgrade(&agent)).unwrap();
    Harness { agent, api, rec }
}

impl Harness {
    async fn prompt(&self, text: &str) -> RunOutcome {
        tokio::time::timeout(TIMEOUT, self.agent.prompt(vec![user(text).into()]))
            .await
            .expect("run settles")
            .expect("run succeeds")
    }

    fn request(&self, index: usize) -> Vec<String> {
        convo(&self.api.requests()[index].transcript)
    }
}

fn turn(calls: &[(&str, &str, Value)]) -> ScriptedTurn {
    ScriptedTurn::Reply(reply_tool_calls(calls))
}

fn text(reply: &str) -> ScriptedTurn {
    ScriptedTurn::Reply(reply_text(reply))
}

// ---------------------------------------------------------------------------------------
// Invariants
// ---------------------------------------------------------------------------------------

#[tokio::test]
async fn deferred_dispatch_preserves_inner_tool_identity_and_validation() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![
            turn(&[
                (
                    "valid",
                    "call",
                    json!({ "tool": "probe", "args": { "value": "ok" } }),
                ),
                (
                    "invalid",
                    "call",
                    json!({ "tool": "probe", "args": { "value": 42 } }),
                ),
                ("unknown", "call", json!({ "tool": "nope" })),
                ("direct", "probe", json!({ "value": "direct" })),
                (
                    "wrapper",
                    "call",
                    json!({ "tool": "probe", "args": { "value": "ok" }, "extra": true }),
                ),
            ]),
            text("done"),
        ],
        vec![Arc::new(Dispatcher {
            schema: json!({
                "type": "object",
                "properties": {
                    "tool": { "type": "string" },
                    "args": { "type": "object" }
                },
                "required": ["tool"],
                "additionalProperties": false
            }),
        })],
        |_| {},
    );
    h.agent.set_deferred(vec![Arc::new(ProbeTool {
        name: "probe",
        mode: ExecutionMode::Sequential,
        probe: probe.clone(),
        schema: json!({
            "type": "object",
            "properties": { "value": { "type": "string" } },
            "required": ["value"]
        }),
    })]);

    assert_eq!(h.prompt("go").await, RunOutcome::Done);
    assert_eq!(probe.started(), ["valid", "direct"]);
    let before = h.rec.before_calls.lock().unwrap();
    assert_eq!(before.len(), 2);
    assert_eq!(before[0].name, "probe");
    assert_eq!(
        &before[0].arguments,
        json!({ "value": "ok" }).as_object().unwrap()
    );
    assert_eq!(before[1].name, "probe");

    let valid = h.rec.result("valid");
    assert!(!valid.is_error);
    assert_eq!(valid.tool_name, "probe");
    let invalid = h.rec.result("invalid");
    assert!(invalid.is_error);
    assert_eq!(invalid.tool_name, "probe");
    assert!(first_text(&invalid.content).contains("Validation failed for tool \"probe\""));
    assert_eq!(
        first_text(&h.rec.result("unknown").content),
        "Tool nope not found"
    );
    let wrapper = h.rec.result("wrapper");
    assert!(wrapper.is_error);
    assert!(first_text(&wrapper.content).contains("Validation failed for tool \"call\""));
    assert_results_adjacent(&h.api.requests()[1].transcript);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finish_turn_runs_before_turn_end() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![turn(&[("c1", "sleep", json!({}))]), text("done")],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |_| {},
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    let names = h.rec.names();
    let turn_ends: Vec<usize> = names
        .iter()
        .enumerate()
        .filter(|(_, name)| *name == "TurnEnd")
        .map(|(index, _)| index)
        .collect();
    assert_eq!(turn_ends.len(), 2, "{names:?}");
    assert_eq!(
        names.iter().filter(|name| *name == "finish_turn").count(),
        2,
        "{names:?}"
    );
    for index in turn_ends {
        assert_eq!(names[index - 1], "finish_turn", "{names:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_preparation_runs_in_source_order() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![
            turn(&[
                ("c1", "sleep", json!({ "ms": 0 })),
                ("c2", "sleep", json!({ "ms": 0 })),
                ("c3", "sleep", json!({ "ms": 0 })),
            ]),
            text("done"),
        ],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        // Earlier calls prepare slower: concurrent preparation would finish out of order.
        |rec| rec.prep_delay_ms = vec![("c1".into(), 80), ("c2".into(), 30)],
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    let names = h.rec.names();
    let before: Vec<&String> = names.iter().filter(|n| n.starts_with("before:")).collect();
    assert_eq!(before, ["before:c1", "before:c2", "before:c3"]);
    let last_before = h.rec.position("before:c3");
    let first_end = names
        .iter()
        .position(|n| n.starts_with("exec-end:"))
        .expect("tool ends");
    assert!(
        last_before < first_end,
        "preparation finishes before any tool ends: {names:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tool_ends_in_completion_order_results_in_call_order() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![
            turn(&[
                ("c1", "sleep", json!({ "ms": 300 })),
                ("c2", "sleep", json!({ "ms": 0 })),
                ("c3", "sleep", json!({ "ms": 150 })),
            ]),
            text("done"),
        ],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |_| {},
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    let names = h.rec.names();
    let ends: Vec<&String> = names
        .iter()
        .filter(|n| n.starts_with("exec-end:"))
        .collect();
    assert_eq!(ends, ["exec-end:c2", "exec-end:c3", "exec-end:c1"]);
    let results: Vec<&String> = names
        .iter()
        .filter(|n| n.starts_with("end:result:"))
        .collect();
    assert_eq!(results, ["end:result:c1", "end:result:c2", "end:result:c3"]);
    assert_eq!(
        h.request(1),
        labels(&[
            "user:go",
            "assistant:ToolUse",
            "result:c1",
            "result:c2",
            "result:c3"
        ])
    );
    assert!(
        probe.max_running.load(Ordering::SeqCst) > 1,
        "calls overlapped"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sequential_tool_is_a_barrier_between_parallel_groups() {
    // A batched `read` then `edit` of one file relies on this: the edit's freshness
    // check must see the read's ledger record.
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![
            turn(&[
                ("c1", "sleep", json!({ "ms": 60 })),
                ("c2", "sleep", json!({ "ms": 0 })),
                ("c3", "seq", json!({ "ms": 0 })),
                ("c4", "sleep", json!({ "ms": 60 })),
                ("c5", "sleep", json!({ "ms": 0 })),
            ]),
            text("done"),
        ],
        vec![
            probe_tool("sleep", ExecutionMode::Parallel, &probe),
            probe_tool("seq", ExecutionMode::Sequential, &probe),
        ],
        |_| {},
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    assert_eq!(
        probe.max_running.load(Ordering::SeqCst),
        2,
        "parallel neighbours overlap"
    );
    assert_eq!(probe.finished(), labels(&["c2", "c1", "c3", "c5", "c4"]));
    assert_eq!(
        probe.started()[2],
        "c3",
        "barrier starts after its predecessors"
    );
    let names = h.rec.names();
    let ends: Vec<&String> = names
        .iter()
        .filter(|n| n.starts_with("exec-end:"))
        .collect();
    assert_eq!(
        ends,
        [
            "exec-end:c2",
            "exec-end:c1",
            "exec-end:c3",
            "exec-end:c5",
            "exec-end:c4"
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_run_skips_later_calls_and_ends_the_run() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![
            turn(&[
                ("a", "sleep", json!({})),
                ("stop", "stop", json!({})),
                ("b", "sleep", json!({})),
            ]),
            text("never requested"),
        ],
        vec![
            probe_tool("sleep", ExecutionMode::Parallel, &probe),
            Arc::new(StopTool {
                schema: json!({ "type": "object" }),
            }),
        ],
        |_| {},
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    assert_eq!(probe.started(), labels(&["a"]));
    let skipped = h.rec.result("b");
    assert!(skipped.is_error);
    assert_eq!(
        first_text(&skipped.content),
        "Not run: an earlier call in this step ended the run."
    );
    assert_eq!(h.api.requests().len(), 1, "the model is requested once");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn length_stop_fails_every_tool_call_without_running_it() {
    let probe = Arc::new(Probe::default());
    let mut truncated = reply_tool_calls(&[
        ("c1", "sleep", json!({ "ms": 0 })),
        ("c2", "sleep", json!({ "ms": 0 })),
    ]);
    truncated.stop_reason = StopReason::Length;
    let h = setup(
        vec![ScriptedTurn::Reply(truncated), text("done")],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |_| {},
    );
    h.prompt("go").await;

    assert!(probe.started().is_empty(), "no tool body ran");
    for id in ["c1", "c2"] {
        assert!(h.rec.result(id).is_error, "{id} result is an error");
    }
    let ends = h.rec.exec_ends.lock().unwrap().clone();
    assert_eq!(ends.len(), 2, "{ends:?}");
    assert!(ends.iter().all(|(_, is_error)| *is_error), "{ends:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steering_is_injected_after_all_tool_calls_finish() {
    let probe = Arc::new(Probe::default());
    let queue = QueueTool::new(true, false);
    let h = setup(
        vec![
            turn(&[
                ("c1", "queue", json!({})),
                ("c2", "sleep", json!({ "ms": 150 })),
            ]),
            text("done"),
        ],
        vec![
            queue.clone() as Arc<dyn Tool>,
            probe_tool("sleep", ExecutionMode::Parallel, &probe),
        ],
        |_| {},
    );
    assert!(queue.agent.set(Arc::downgrade(&h.agent)).is_ok());
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    assert_eq!(h.api.requests().len(), 2);
    assert_eq!(
        h.request(1),
        labels(&[
            "user:go",
            "assistant:ToolUse",
            "result:c1",
            "result:c2",
            "user:steered"
        ])
    );
    assert!(h.rec.position("exec-end:c2") < h.rec.position("end:user:steered"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn follow_ups_are_used_only_when_the_run_would_end() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![
            turn(&[("c1", "sleep", json!({}))]),
            text("first"),
            text("second"),
        ],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |_| {},
    );
    h.agent.follow_up(user("later").into());
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    assert_eq!(h.api.requests().len(), 3);
    assert_eq!(h.request(0), labels(&["user:go"]));
    assert_eq!(
        h.request(1),
        labels(&["user:go", "assistant:ToolUse", "result:c1"])
    );
    assert_eq!(
        h.request(2),
        labels(&[
            "user:go",
            "assistant:ToolUse",
            "result:c1",
            "assistant:Stop",
            "user:later"
        ])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_sits_between_a_tool_call_and_its_result() {
    let probe = Arc::new(Probe::default());
    let queue = QueueTool::new(true, true);
    let h = setup(
        vec![
            turn(&[
                ("c1", "queue", json!({})),
                ("c2", "sleep", json!({ "ms": 100 })),
                ("c3", "sleep", json!({ "ms": 0 })),
            ]),
            text("after steer"),
            text("after follow-up"),
        ],
        vec![
            queue.clone() as Arc<dyn Tool>,
            probe_tool("sleep", ExecutionMode::Parallel, &probe),
        ],
        |_| {},
    );
    assert!(queue.agent.set(Arc::downgrade(&h.agent)).is_ok());
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    let requests = h.api.requests();
    assert_eq!(requests.len(), 3);
    for request in &requests {
        assert_results_adjacent(&request.transcript);
    }
    assert_results_adjacent(
        &h.agent
            .messages()
            .into_iter()
            .filter_map(|message| match message {
                AgentMessage::Llm(message) => Some(message),
                AgentMessage::Custom(_) => None,
            })
            .collect::<Vec<_>>(),
    );
    let last = h.request(2);
    assert!(last.contains(&"user:steered".to_owned()), "{last:?}");
    assert!(last.contains(&"user:followed".to_owned()), "{last:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_before_tool_call_blocks_the_call() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![
            turn(&[
                ("c1", "sleep", json!({})),
                ("c2", "fail", json!({})),
                ("c3", "sleep", json!({})),
            ]),
            text("done"),
        ],
        vec![
            probe_tool("sleep", ExecutionMode::Parallel, &probe),
            Arc::new(FailTool {
                schema: json!({ "type": "object" }),
            }),
        ],
        |rec| rec.block = vec!["c1".into()],
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    assert_eq!(probe.started(), labels(&["c3"]), "blocked call never ran");
    let blocked = h.rec.result("c1");
    assert!(blocked.is_error);
    assert!(
        first_text(&blocked.content).contains("hook exploded"),
        "{blocked:?}"
    );
    let failed = h.rec.result("c2");
    assert!(failed.is_error);
    assert!(
        first_text(&failed.content).contains("tool failed"),
        "{failed:?}"
    );
    assert!(!h.rec.result("c3").is_error);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errored_turns_are_kept_but_not_sent() {
    let h = setup(
        vec![ScriptedTurn::Error("boom".into()), text("recovered")],
        Vec::new(),
        |_| {},
    );
    let outcome = h.prompt("first").await;
    assert!(
        matches!(&outcome, RunOutcome::Failed(error) if error.contains("boom")),
        "{outcome:?}"
    );
    let kept = h.agent.messages().iter().any(|message| {
        matches!(
            message,
            AgentMessage::Llm(Message::Assistant(assistant))
                if assistant.stop_reason == StopReason::Error
        )
    });
    assert!(kept, "errored assistant message stays in messages()");

    assert_eq!(h.prompt("second").await, RunOutcome::Done);
    assert_eq!(h.api.requests().len(), 2);
    assert_eq!(h.request(1), labels(&["user:first", "user:second"]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn user_cancel_mid_tool_aborts_unanswered_calls() {
    let gate = GateTool::new();
    let h = setup(
        vec![
            turn(&[("c1", "gate", json!({})), ("c2", "gate", json!({}))]),
            ScriptedTurn::HangUntilCancel,
        ],
        vec![gate.clone() as Arc<dyn Tool>],
        |_| {},
    );
    let agent = h.agent.clone();
    let run = tokio::spawn(async move { agent.prompt(vec![user("go").into()]).await });
    tokio::time::timeout(TIMEOUT, gate.started.notified())
        .await
        .expect("gate started");
    h.agent.cancel(CancelReason::User);
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("run settles")
        .expect("task joins")
        .expect("run succeeds");

    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));
    assert_eq!(gate.runs.load(Ordering::SeqCst), 1, "c2 never ran");
    for id in ["c1", "c2"] {
        assert!(h.rec.result(id).is_error, "{id}");
    }
    let aborted = h.rec.result("c2");
    assert_eq!(first_text(&aborted.content), "Operation aborted");
    assert!(h.rec.position("end:result:c2") < h.rec.position("AgentEnd"));
    let in_messages = h
        .agent
        .messages()
        .iter()
        .filter(|message| {
            matches!(
                message,
                AgentMessage::Llm(Message::ToolResult(result)) if result.tool_call_id == "c2"
            )
        })
        .count();
    assert_eq!(in_messages, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_cancel_persists_nothing_aborted() {
    // Mid-stream: the aborted assistant message is not persisted.
    let h = setup(vec![ScriptedTurn::HangUntilCancel], Vec::new(), |_| {});
    let agent = h.agent.clone();
    let run = tokio::spawn(async move { agent.prompt(vec![user("go").into()]).await });
    tokio::time::timeout(TIMEOUT, h.rec.stream_started.notified())
        .await
        .expect("stream started");
    h.agent.cancel(CancelReason::Shutdown);
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("run settles")
        .expect("task joins")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::Shutdown));
    assert!(
        h.rec
            .assistants
            .lock()
            .unwrap()
            .iter()
            .all(|assistant| assistant.stop_reason != StopReason::Aborted),
        "no aborted assistant message persisted"
    );

    // Mid-tool: no aborted results are synthesized for unanswered calls.
    let gate = GateTool::new();
    let h = setup(
        vec![
            turn(&[("c1", "gate", json!({})), ("c2", "gate", json!({}))]),
            ScriptedTurn::HangUntilCancel,
        ],
        vec![gate.clone() as Arc<dyn Tool>],
        |_| {},
    );
    let agent = h.agent.clone();
    let run = tokio::spawn(async move { agent.prompt(vec![user("go").into()]).await });
    tokio::time::timeout(TIMEOUT, gate.started.notified())
        .await
        .expect("gate started");
    h.agent.cancel(CancelReason::Shutdown);
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("run settles")
        .expect("task joins")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::Shutdown));
    assert_eq!(gate.runs.load(Ordering::SeqCst), 1);
    let results = h.rec.results.lock().unwrap().clone();
    assert!(
        results.iter().all(|result| result.tool_call_id != "c2"),
        "no result synthesized for the unanswered call: {results:?}"
    );
    assert!(
        results
            .iter()
            .all(|result| first_text(&result.content) != "Operation aborted"),
        "{results:?}"
    );
    assert!(
        h.rec
            .assistants
            .lock()
            .unwrap()
            .iter()
            .all(|assistant| assistant.stop_reason != StopReason::Aborted),
        "no aborted assistant message persisted"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continue_run_executes_only_unanswered_calls() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![text("done")],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |_| {},
    );
    let answered = ToolResultMessage {
        tool_call_id: "c1".into(),
        tool_name: "sleep".into(),
        content: vec![UserBlock::Text {
            text: "c1 done".into(),
        }],
        details: None,
        is_error: false,
        timestamp: now_ms(),
        duration_ms: None,
    };
    h.agent.set_messages(vec![
        user("go"),
        AgentMessage::Llm(Message::Assistant(reply_tool_calls(&[
            ("c1", "sleep", json!({})),
            ("c2", "sleep", json!({})),
        ]))),
        AgentMessage::Llm(Message::ToolResult(answered)),
    ]);

    let outcome = tokio::time::timeout(TIMEOUT, h.agent.continue_run())
        .await
        .expect("run settles")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Done);
    assert_eq!(probe.started(), labels(&["c2"]));
    let names = h.rec.names();
    let starts: Vec<&String> = names
        .iter()
        .filter(|n| n.starts_with("exec-start:"))
        .collect();
    assert_eq!(starts, ["exec-start:c2"]);
    assert_eq!(h.api.requests().len(), 1);
    assert_eq!(
        h.request(0),
        labels(&["user:go", "assistant:ToolUse", "result:c1", "result:c2"])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn persist_sees_message_end_before_the_next_request() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![turn(&[("c1", "sleep", json!({}))]), text("done")],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |rec| rec.slow_persist = true,
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    let log = h.rec.log.lock().unwrap().clone();
    let requests_at = |name: &str| {
        log.iter()
            .find(|(entry, _)| entry == name)
            .map(|(_, requests)| *requests)
            .unwrap_or_else(|| panic!("{name} not in {log:?}"))
    };
    assert_eq!(requests_at("end:user:go"), 0);
    assert_eq!(requests_at("end:assistant:ToolUse"), 1);
    assert_eq!(requests_at("end:result:c1"), 1);
    assert_eq!(requests_at("end:assistant:Stop"), 2);
    assert_eq!(h.api.requests().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn user_cancel_mid_stream_answers_streamed_calls() {
    let h = setup(
        vec![
            ScriptedTurn::HangAfter(reply_tool_calls(&[("c1", "sleep", json!({}))])),
            text("next"),
        ],
        Vec::new(),
        |_| {},
    );
    let agent = h.agent.clone();
    let run = tokio::spawn(async move { agent.prompt(vec![user("go").into()]).await });
    tokio::time::timeout(TIMEOUT, h.rec.call_streamed.notified())
        .await
        .expect("c1 streamed");
    h.agent.cancel(CancelReason::User);
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("run settles")
        .expect("task joins")
        .expect("run succeeds");

    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));
    let answers: Vec<ToolResultMessage> = h
        .agent
        .messages()
        .into_iter()
        .filter_map(|message| match message {
            AgentMessage::Llm(Message::ToolResult(result)) if result.tool_call_id == "c1" => {
                Some(result)
            }
            _ => None,
        })
        .collect();
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert!(answers[0].is_error);
    assert_eq!(first_text(&answers[0].content), "Operation aborted");

    // The aborted turn and its answer stay in the transcript but are never sent.
    assert_eq!(h.prompt("again").await, RunOutcome::Done);
    assert_eq!(h.request(1), labels(&["user:go", "user:again"]));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continue_run_from_a_reply_runs_queued_input() {
    let h = setup(vec![text("reply")], Vec::new(), |_| {});
    h.agent.set_messages(vec![
        user("go"),
        AgentMessage::Llm(Message::Assistant(reply_text("hi"))),
    ]);
    h.agent.steer(user("more").into());

    let outcome = tokio::time::timeout(TIMEOUT, h.agent.continue_run())
        .await
        .expect("run settles")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Done);
    assert_eq!(h.api.requests().len(), 1);
    assert_eq!(
        h.request(0),
        labels(&["user:go", "assistant:Stop", "user:more"])
    );

    // Nothing queued: the reply is settled and no request is made.
    let outcome = tokio::time::timeout(TIMEOUT, h.agent.continue_run())
        .await
        .expect("run settles")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Done);
    assert_eq!(h.api.requests().len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_started_after_shutdown_begin_cancelled() {
    let h = setup(vec![text("never")], Vec::new(), |_| {});
    h.agent.shutdown();
    assert_eq!(
        h.prompt("go").await,
        RunOutcome::Aborted(CancelReason::Shutdown)
    );
    let names = h.rec.names();
    assert!(
        names.iter().all(|name| !name.starts_with("end:")),
        "no MessageEnd persisted: {names:?}"
    );
}

#[tokio::test]
async fn failed_response_recovers_inside_one_run_after_synthetic_results() {
    let probe = Arc::new(Probe::default());
    let mut failed = reply_tool_calls(&[("c1", "sleep", json!({})), ("c2", "sleep", json!({}))]);
    failed.stop_reason = StopReason::Error;
    let h = setup(
        vec![ScriptedTurn::Reply(failed), text("done")],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |rec| rec.recover = true,
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);
    assert!(probe.started().is_empty());
    assert_eq!(h.api.requests().len(), 2);
    assert_eq!(h.request(1), labels(&["user:projected"]));
    let messages: Vec<Message> = h
        .agent
        .messages()
        .into_iter()
        .filter_map(|message| match message {
            AgentMessage::Llm(message) => Some(message),
            _ => None,
        })
        .collect();
    // Replacing the transcript drops the failed assistant and both synthetic results.
    // The loop may restore tool declarations, but only the successful reply is appended
    // to the replacement conversation.
    assert_eq!(
        convo(&messages),
        labels(&["user:projected", "assistant:Stop"])
    );
    let Some(Message::Assistant(response)) = messages.last() else {
        panic!("the recovered response must finish the public transcript");
    };
    assert!(matches!(
        response.content.as_slice(),
        [AssistantBlock::Text { text, .. }] if text == "done"
    ));
    let names = h.rec.names();
    assert_eq!(names.iter().filter(|name| *name == "AgentStart").count(), 1);
    assert_eq!(names.iter().filter(|name| *name == "AgentEnd").count(), 1);
    assert!(h.rec.position("end:result:c2") < h.rec.position("finish_turn"));
    assert!(h.rec.position("finish_turn") < h.rec.position("TurnEnd"));
    assert!(!names.contains(&"end:user:projected".to_owned()));
    for id in ["c1", "c2"] {
        assert_eq!(
            first_text(&h.rec.result(id).content),
            "Tool call was not executed because the model response could not be used."
        );
    }
}

#[tokio::test]
async fn skipped_stop_never_executes_calls_or_silently_succeeds() {
    for recover in [false, true] {
        let probe = Arc::new(Probe::default());
        let mut response = reply_tool_calls(&[("c1", "sleep", json!({}))]);
        response.stop_reason = StopReason::Stop;
        response.usage.input = scripted_model().context_window + 1;
        let h = setup(
            vec![ScriptedTurn::Reply(response), text("done")],
            vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
            |rec| {
                rec.skip_tools = true;
                rec.recover = recover;
            },
        );
        let outcome = h.prompt("go").await;
        if recover {
            assert_eq!(outcome, RunOutcome::Done);
            assert_eq!(h.api.requests().len(), 2);
        } else {
            assert!(matches!(outcome, RunOutcome::Failed(_)));
            assert_eq!(h.api.requests().len(), 1);
        }
        assert!(probe.started().is_empty());
        assert!(h.rec.result("c1").is_error);
    }
}

#[tokio::test]
async fn recovered_response_reuses_results_without_reemitting_assistant() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![text("done")],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |rec| rec.recover = true,
    );
    let mut response = reply_tool_calls(&[
        ("c1", "sleep", json!({})),
        ("c2", "sleep", json!({})),
        ("c3", "sleep", json!({})),
    ]);
    response.stop_reason = StopReason::Error;
    let result = |id: &str| ToolResultMessage {
        tool_call_id: id.into(),
        tool_name: "sleep".into(),
        content: vec![UserBlock::Text {
            text: "already completed".into(),
        }],
        details: None,
        is_error: false,
        timestamp: now_ms(),
        duration_ms: None,
    };
    let mut original_model = scripted_model();
    original_model.id = "original-request-model".into();
    h.agent.set_messages(vec![user("go")]);
    assert_eq!(
        h.agent
            .recover_response(response, original_model, vec![result("c3"), result("c1")])
            .await
            .unwrap(),
        RunOutcome::Done,
    );
    assert_eq!(h.api.requests().len(), 1);
    assert!(probe.started().is_empty());
    assert_eq!(h.rec.results.lock().unwrap().len(), 1);
    assert!(h.rec.result("c2").is_error);
    assert_eq!(
        h.rec.finished_results.lock().unwrap()[0],
        labels(&["c1", "c2", "c3"])
    );
    assert_eq!(
        h.rec.finished_models.lock().unwrap()[0],
        "original-request-model"
    );
    assert_eq!(h.rec.assistants.lock().unwrap().len(), 1);
    let names = h.rec.names();
    assert_eq!(names.iter().filter(|name| *name == "AgentStart").count(), 1);
    assert_eq!(names.iter().filter(|name| *name == "AgentEnd").count(), 1);
    assert!(h.rec.position("end:result:c2") < h.rec.position("finish_turn"));
}

#[tokio::test]
async fn cancellation_during_hooks_wins_over_errors_and_continuation() {
    for prepare in [false, true] {
        for reason in [CancelReason::User, CancelReason::Shutdown] {
            let h = setup(
                vec![ScriptedTurn::Error("transient".into()), text("never")],
                Vec::new(),
                |rec| {
                    rec.wait_prepare = prepare;
                    rec.wait_finish = !prepare;
                    rec.hook_failure = prepare;
                    rec.recover = true;
                },
            );
            let agent = h.agent.clone();
            let run = tokio::spawn(async move { agent.prompt(vec![user("go").into()]).await });
            tokio::time::timeout(TIMEOUT, h.rec.entered.notified())
                .await
                .unwrap();
            h.agent.cancel(reason);
            let outcome = tokio::time::timeout(TIMEOUT, run)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(outcome, RunOutcome::Aborted(reason));
            assert_eq!(h.api.requests().len(), usize::from(!prepare));
            let names = h.rec.names();
            assert_eq!(names.iter().filter(|name| *name == "AgentEnd").count(), 1);
            assert_eq!(
                names.iter().filter(|name| *name == "TurnEnd").count(),
                usize::from(!prepare && reason == CancelReason::User)
            );
        }
    }
}

#[tokio::test]
async fn hook_error_uses_one_persisted_terminal_event() {
    let h = setup(vec![text("done")], Vec::new(), |rec| {
        rec.hook_failure = true
    });
    assert_eq!(
        h.prompt("go").await,
        RunOutcome::Failed("maintenance failed".into())
    );
    let names = h.rec.names();
    assert_eq!(names.iter().filter(|name| *name == "AgentEnd").count(), 1);
    assert_eq!(names.iter().filter(|name| *name == "TurnEnd").count(), 1);
    assert!(h.rec.position("finish_turn") < h.rec.position("TurnEnd"));
}

#[tokio::test]
async fn preparation_failure_does_not_manufacture_a_turn() {
    let h = setup(vec![text("never")], Vec::new(), |rec| {
        rec.prepare_failure = true
    });
    assert_eq!(
        h.prompt("go").await,
        RunOutcome::Failed("preparation failed".into())
    );
    assert!(h.api.requests().is_empty());
    assert!(h.rec.assistants.lock().unwrap().is_empty());
    let names = h.rec.names();
    assert!(!names.contains(&"TurnEnd".to_owned()));
    assert_eq!(names.iter().filter(|name| *name == "AgentEnd").count(), 1);
}

#[tokio::test]
async fn a_failed_prepare_turn_still_appends_its_input() {
    let h = setup(vec![text("never")], Vec::new(), |rec| {
        rec.turn_failure = true
    });
    assert_eq!(
        h.prompt("go").await,
        RunOutcome::Failed("turn failed".into())
    );
    assert!(h.api.requests().is_empty());
    assert!(h.rec.names().contains(&"end:user:go".to_owned()));
}

#[tokio::test]
async fn final_context_replacement_is_public_without_duplicate_messages() {
    let h = setup(vec![text("done")], Vec::new(), |rec| {
        rec.replace_final = true
    });
    assert_eq!(h.prompt("go").await, RunOutcome::Done);
    assert_eq!(h.api.requests().len(), 1);
    let messages: Vec<Message> = h
        .agent
        .messages()
        .into_iter()
        .filter_map(|message| {
            if let AgentMessage::Llm(message) = message {
                Some(message)
            } else {
                None
            }
        })
        .collect();
    assert_eq!(convo(&messages), labels(&["user:final projection"]));
    assert!(
        !h.rec
            .names()
            .contains(&"end:user:final projection".to_owned())
    );
}

#[tokio::test]
async fn response_classification_uses_request_model_after_live_switch() {
    let h = setup(vec![text("done")], Vec::new(), |rec| {
        rec.switch_model = true
    });
    assert_eq!(h.prompt("go").await, RunOutcome::Done);
    assert_eq!(
        *h.rec.finished_models.lock().unwrap(),
        labels(&["scripted-model"])
    );
}

#[tokio::test]
async fn prepare_turn_precedes_every_request_and_its_selection_is_used() {
    let probe = Arc::new(Probe::default());
    let h = setup(
        vec![turn(&[("c1", "sleep", json!({}))]), text("done")],
        vec![probe_tool("sleep", ExecutionMode::Parallel, &probe)],
        |rec| rec.select_in_prepare = true,
    );
    assert_eq!(h.prompt("go").await, RunOutcome::Done);

    let names = h.rec.names();
    let turn_events: Vec<&str> = names
        .iter()
        .map(String::as_str)
        .filter(|name| {
            matches!(
                *name,
                "AgentStart" | "TurnStart" | "TurnEnd" | "end:user:go"
            ) || name.starts_with("prepare_turn:")
        })
        .collect();
    assert_eq!(
        turn_events,
        [
            "AgentStart",
            "prepare_turn:1",
            "TurnStart",
            "end:user:go",
            "TurnEnd",
            "prepare_turn:0",
            "TurnStart",
            "TurnEnd",
        ],
        "{names:?}"
    );
    let requests = h.api.requests();
    assert_eq!(requests[0].model.id, "scripted-model");
    assert_eq!(requests[1].model.id, "prepared-model");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steer_signal_is_pending_until_drained() {
    let tool = Arc::new(SteerTool {
        started: Notify::new(),
        seen: Mutex::default(),
        schema: json!({ "type": "object" }),
    });
    let h = setup(
        vec![
            turn(&[("c1", "steer", json!({ "wait": true }))]),
            turn(&[("c2", "steer", json!({}))]),
            text("done"),
        ],
        vec![tool.clone() as Arc<dyn Tool>],
        |_| {},
    );
    let agent = h.agent.clone();
    let run = tokio::spawn(async move { agent.prompt(vec![user("go").into()]).await });
    tokio::time::timeout(TIMEOUT, tool.started.notified())
        .await
        .expect("c1 started");
    h.agent.steer(user("steered").into());
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("steering releases the waiting tool")
        .expect("task joins")
        .expect("run succeeds");

    assert_eq!(outcome, RunOutcome::Done);
    // c1: idle on entry, pending after the steer; c2 runs after the steer was drained.
    assert_eq!(*tool.seen.lock().unwrap(), [false, true, false]);
    assert_eq!(
        h.request(1),
        labels(&["user:go", "assistant:ToolUse", "result:c1", "user:steered"])
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removing_the_only_steer_clears_the_signal() {
    let tool = Arc::new(SteerTool {
        started: Notify::new(),
        seen: Mutex::default(),
        schema: json!({ "type": "object" }),
    });
    let h = setup(
        vec![turn(&[("c1", "steer", json!({}))]), text("done")],
        vec![tool.clone() as Arc<dyn Tool>],
        |_| {},
    );
    h.agent.steer(QueuedMessage {
        message: user("withdrawn"),
        id: Some("s1".into()),
    });
    assert!(h.agent.remove_queued("unknown").is_none());
    let removed = h.agent.remove_queued("s1").expect("queued steer");
    assert_eq!(removed.message().id.as_deref(), Some("s1"));
    assert!(h.agent.remove_queued("s1").is_none());

    assert_eq!(h.prompt("go").await, RunOutcome::Done);
    assert_eq!(*tool.seen.lock().unwrap(), [false]);
    assert_eq!(
        h.request(1),
        labels(&["user:go", "assistant:ToolUse", "result:c1"])
    );
}

#[test]
fn rollback_after_prefix_drain_preserves_order() {
    let h = setup(Vec::new(), Vec::new(), |_| {});
    for steering in [true, false] {
        for id in ["A", "B", "C", "D"] {
            let message = QueuedMessage {
                id: Some(id.into()),
                message: user(id),
            };
            if steering {
                h.agent.steer(message);
            } else {
                h.agent.follow_up(message);
            }
        }
        let b = h.agent.remove_queued("B").unwrap();
        assert_eq!(b.message().id.as_deref(), Some("B"));
        assert_eq!(h.agent.take_next_input()[0].id.as_deref(), Some("A"));
        h.agent.restore_queued(b);
        assert_eq!(h.agent.queued_ids(), ["B", "C", "D"]);
        let (steers, follow_ups) = h.agent.queued();
        let (source, other) = if steering {
            (steers, follow_ups)
        } else {
            (follow_ups, steers)
        };
        assert_eq!(
            source
                .iter()
                .map(|message| match message {
                    AgentMessage::Llm(Message::User(user)) => first_text(&user.content),
                    other => panic!("expected queued user input, got {other:?}"),
                })
                .collect::<Vec<_>>(),
            ["B", "C", "D"]
        );
        assert!(other.is_empty());

        let b = h.agent.remove_queued("B").unwrap();
        assert_eq!(b.message().id.as_deref(), Some("B"));
        assert_eq!(h.agent.take_next_input()[0].id.as_deref(), Some("C"));
        assert_eq!(h.agent.take_next_input()[0].id.as_deref(), Some("D"));
        h.agent.restore_queued(b);
        assert_eq!(h.agent.take_next_input()[0].id.as_deref(), Some("B"));
        assert!(h.agent.queued_ids().is_empty());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn message_end_origins_follow_the_persisted_result() {
    let tool = Arc::new(OriginTool {
        agent: OnceLock::new(),
        invocations: Mutex::default(),
        started: Notify::new(),
        schema: json!({ "type": "object" }),
    });
    let h = setup(
        vec![
            turn(&[("c1", "origin", json!({ "steer": true }))]),
            turn(&[
                ("c2", "origin", json!({ "hang": true })),
                ("c3", "origin", json!({ "hang": true })),
            ]),
            ScriptedTurn::HangUntilCancel,
        ],
        vec![tool.clone() as Arc<dyn Tool>],
        |_| {},
    );
    assert!(tool.agent.set(Arc::downgrade(&h.agent)).is_ok());
    let agent = h.agent.clone();
    let run = tokio::spawn(async move { agent.prompt(vec![user("go").into()]).await });
    tokio::time::timeout(TIMEOUT, tool.started.notified())
        .await
        .expect("c2 started");
    h.agent.cancel(CancelReason::User);
    let outcome = tokio::time::timeout(TIMEOUT, run)
        .await
        .expect("run settles")
        .expect("task joins")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));

    assert_eq!(h.rec.origin("end:user:go"), MessageOrigin::Input(None));
    assert_eq!(
        h.rec.origin("end:user:steered"),
        MessageOrigin::Input(Some("s1".into()))
    );
    // Executed results carry their call's invocation, even when cancellation ended the tool.
    let (c1, c2) = (tool.invocation("c1"), tool.invocation("c2"));
    assert_ne!(c1, c2);
    assert_eq!(h.rec.origin("end:result:c1"), MessageOrigin::Tool(c1));
    assert_eq!(h.rec.origin("end:result:c2"), MessageOrigin::Tool(c2));
    // The unanswered call never ran; its synthetic aborted result belongs to the run.
    assert!(
        tool.invocations
            .lock()
            .unwrap()
            .iter()
            .all(|(id, _)| id != "c3")
    );
    assert_eq!(first_text(&h.rec.result("c3").content), "Operation aborted");
    assert_eq!(h.rec.origin("end:result:c3"), MessageOrigin::Run);
    let origins = h.rec.origins.lock().unwrap();
    assert!(
        origins
            .iter()
            .filter(|(name, _)| name.starts_with("end:assistant:"))
            .all(|(_, origin)| *origin == MessageOrigin::Run),
        "{origins:?}"
    );
}

// ---------------------------------------------------------------------------------------
// Tool calls run on their own tasks
// ---------------------------------------------------------------------------------------

/// A hang fails the test instead of stalling the suite; covers the 3 s stop grace.
const SETTLE: Duration = Duration::from_secs(10);

fn bare_agent(
    turns: Vec<ScriptedTurn>,
    tools: Vec<Arc<dyn Tool>>,
    persist: Arc<dyn Persist>,
) -> Arc<Agent> {
    let mut config = AgentConfig::new(Arc::new(ScriptedApi::new(turns)), scripted_model());
    config.tools = tools;
    config.persist = Some(persist);
    Agent::new(config)
}

/// Shared state of the lock-inversion scenario.
#[derive(Default)]
struct Inversion {
    lock: Arc<tokio::sync::Mutex<()>>,
    /// `b` is about to queue on `lock`.
    b_queued: Notify,
    /// `persist` is about to queue on `lock`.
    persist_waiting: Notify,
}

/// Persists `ToolExecutionEnd` under `lock`, like a session journal behind one mutex.
struct LockedPersist(Arc<Inversion>);

#[async_trait]
impl Persist for LockedPersist {
    async fn persist(&self, event: &AgentEvent) -> Result<(), PersistError> {
        if matches!(event, AgentEvent::ToolExecutionEnd { .. }) {
            self.0.persist_waiting.notify_one();
            let _guard = self.0.lock.lock().await;
        }
        Ok(())
    }
}

/// `{"role": "b"}` queues on the persist lock; `{"role": "a"}` returns once `b` has.
struct InversionTool {
    state: Arc<Inversion>,
    schema: Value,
}

#[async_trait]
impl Tool for InversionTool {
    fn name(&self) -> &str {
        "inversion"
    }

    fn description(&self) -> &str {
        "Waits on the persist lock."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        if cx.call.arguments.get("role").and_then(Value::as_str) == Some("b") {
            self.state.b_queued.notify_one();
            let _guard = self.state.lock.lock().await;
        } else {
            self.state.b_queued.notified().await;
        }
        Ok(ToolOutput::default())
    }
}

/// A tool queued on the lock `Persist` needs, granted it while a sibling's end
/// persists, must not wedge the run: the loop never polls tool futures itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tool_waiting_on_the_persist_lock_does_not_wedge_the_run() {
    let state = Arc::new(Inversion::default());
    let agent = bare_agent(
        vec![
            turn(&[
                ("a", "inversion", json!({ "role": "a" })),
                ("b", "inversion", json!({ "role": "b" })),
            ]),
            text("done"),
        ],
        vec![Arc::new(InversionTool {
            state: state.clone(),
            schema: json!({ "type": "object" }),
        })],
        Arc::new(LockedPersist(state.clone())),
    );
    // Hold the lock so `b` queues on it; release it once `a`'s end is persisting, so
    // the fair mutex hands the permit to `b`, ahead of `persist`.
    let held = state.lock.clone().lock_owned().await;
    let release = {
        let state = state.clone();
        tokio::spawn(async move {
            state.persist_waiting.notified().await;
            drop(held);
        })
    };
    let outcome = tokio::time::timeout(SETTLE, agent.prompt(vec![user("go").into()]))
        .await
        .expect("run settles")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Done);
    release.await.unwrap();
}

/// Never returns and ignores its cancellation token.
struct ParkedTool {
    started: Notify,
    schema: Value,
}

#[async_trait]
impl Tool for ParkedTool {
    fn name(&self) -> &str {
        "parked"
    }

    fn description(&self) -> &str {
        "Parks forever."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.started.notify_one();
        std::future::pending().await
    }
}

/// Records persisted tool events as `update:<id>` / `end:<id>`.
#[derive(Default)]
struct ToolEvents(Mutex<Vec<String>>);

impl ToolEvents {
    fn names(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

#[async_trait]
impl Persist for ToolEvents {
    async fn persist(&self, event: &AgentEvent) -> Result<(), PersistError> {
        let name = match event {
            AgentEvent::ToolExecutionUpdate { call_id, .. } => format!("update:{call_id}"),
            AgentEvent::ToolExecutionEnd { call_id, .. } => format!("end:{call_id}"),
            AgentEvent::MessageEnd {
                message: AgentMessage::Llm(Message::ToolResult(result)),
                ..
            } => format!(
                "result:{}:{}",
                result.tool_call_id,
                first_text(&result.content)
            ),
            _ => return Ok(()),
        };
        self.0.lock().unwrap().push(name);
        Ok(())
    }
}

/// Stopping a batch whose tools ignore cancellation still settles: unfinished calls
/// are aborted and answered as such.
#[tokio::test(start_paused = true)]
async fn cancel_aborts_parked_tools() {
    let tool = Arc::new(ParkedTool {
        started: Notify::new(),
        schema: json!({ "type": "object" }),
    });
    let events = Arc::new(ToolEvents::default());
    let agent = bare_agent(
        vec![turn(&[
            ("p1", "parked", json!({})),
            ("p2", "parked", json!({})),
        ])],
        vec![tool.clone() as Arc<dyn Tool>],
        events.clone(),
    );
    let run = tokio::spawn({
        let agent = agent.clone();
        async move { agent.prompt(vec![user("go").into()]).await }
    });
    for _ in 0..2 {
        tokio::time::timeout(SETTLE, tool.started.notified())
            .await
            .expect("tool started");
    }
    agent.cancel(CancelReason::User);
    let outcome = tokio::time::timeout(SETTLE, run)
        .await
        .expect("run settles")
        .expect("task joins")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Aborted(CancelReason::User));
    let names = events.names();
    for id in ["p1", "p2"] {
        assert!(names.contains(&format!("end:{id}")), "{names:?}");
        assert!(
            names.contains(&format!("result:{id}:Operation aborted")),
            "{names:?}"
        );
    }
}

/// Sends three updates, then returns.
struct ChattyTool {
    schema: Value,
}

#[async_trait]
impl Tool for ChattyTool {
    fn name(&self) -> &str {
        "chatty"
    }

    fn description(&self) -> &str {
        "Streams updates."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        for step in 0..3 {
            cx.updates.send(axo_agent::ToolUpdate {
                content: vec![UserBlock::Text {
                    text: format!("step {step}"),
                }],
                details: None,
            });
            tokio::task::yield_now().await;
        }
        Ok(ToolOutput::default())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn updates_sent_before_return_precede_the_end() {
    let events = Arc::new(ToolEvents::default());
    let agent = bare_agent(
        vec![
            turn(&[("u1", "chatty", json!({})), ("u2", "chatty", json!({}))]),
            text("done"),
        ],
        vec![Arc::new(ChattyTool {
            schema: json!({ "type": "object" }),
        })],
        events.clone(),
    );
    let outcome = tokio::time::timeout(SETTLE, agent.prompt(vec![user("go").into()]))
        .await
        .expect("run settles")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Done);
    let names = events.names();
    for id in ["u1", "u2"] {
        let end = names
            .iter()
            .position(|name| *name == format!("end:{id}"))
            .unwrap_or_else(|| panic!("no end for {id}: {names:?}"));
        let updates: Vec<usize> = names
            .iter()
            .enumerate()
            .filter(|(_, name)| **name == format!("update:{id}"))
            .map(|(index, _)| index)
            .collect();
        assert_eq!(updates.len(), 3, "{names:?}");
        assert!(updates.iter().all(|&index| index < end), "{names:?}");
    }
}

/// Returns its own result once its call is cancelled.
struct GracefulTool {
    started: Notify,
    schema: Value,
}

#[async_trait]
impl Tool for GracefulTool {
    fn name(&self) -> &str {
        "graceful"
    }

    fn description(&self) -> &str {
        "Stops cleanly when cancelled."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.started.notify_one();
        cx.cancel.cancelled().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: "stopped cleanly".into(),
            }],
            ..ToolOutput::default()
        })
    }
}

/// Stop is cooperative: a call that honors its token keeps the result it returns.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_keeps_a_cooperative_tools_own_result() {
    let tool = Arc::new(GracefulTool {
        started: Notify::new(),
        schema: json!({ "type": "object" }),
    });
    let events = Arc::new(ToolEvents::default());
    let agent = bare_agent(
        vec![turn(&[("g1", "graceful", json!({}))])],
        vec![tool.clone() as Arc<dyn Tool>],
        events.clone(),
    );
    let run = tokio::spawn({
        let agent = agent.clone();
        async move { agent.prompt(vec![user("go").into()]).await }
    });
    tokio::time::timeout(SETTLE, tool.started.notified())
        .await
        .expect("tool started");
    agent.cancel(CancelReason::User);
    tokio::time::timeout(SETTLE, run)
        .await
        .expect("run settles")
        .expect("task joins")
        .expect("run succeeds");
    let names = events.names();
    assert!(
        names.contains(&"result:g1:stopped cleanly".to_owned()),
        "{names:?}"
    );
    assert!(
        !names.contains(&"result:g1:Operation aborted".to_owned()),
        "{names:?}"
    );
}

struct ArmedTool {
    schema: Value,
    admitted: Notify,
    recovering: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Tool for ArmedTool {
    fn name(&self) -> &str {
        "armed"
    }

    fn description(&self) -> &str {
        "Parks with a mutation to settle."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let dropped = CancellationToken::new();
        let _guard = dropped.clone().drop_guard();
        let recovering = self.recovering.clone();
        let release = self.release.clone();
        cx.on_hard_stop(async move {
            assert!(dropped.is_cancelled(), "execute must be dropped first");
            recovering.notify_one();
            release.notified().await;
            Some(ToolOutput {
                content: vec![UserBlock::Text {
                    text: "Operation aborted".into(),
                }],
                is_error: true,
                details: Some(json!({ "mutation": "committed" })),
                ..Default::default()
            })
        });
        self.admitted.notify_one();
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn hard_stop_finishes_armed_mutation_before_emitting_result() {
    let tool = Arc::new(ArmedTool {
        schema: json!({ "type": "object" }),
        admitted: Notify::new(),
        recovering: Arc::default(),
        release: Arc::default(),
    });
    let events = Arc::new(ToolEvents::default());
    let agent = bare_agent(
        vec![turn(&[("a1", "armed", json!({}))])],
        vec![tool.clone()],
        events.clone(),
    );
    let run = tokio::spawn({
        let agent = agent.clone();
        async move { agent.prompt(vec![user("go").into()]).await }
    });
    tokio::time::timeout(SETTLE, async {
        tool.admitted.notified().await;
        agent.cancel(CancelReason::User);
        tool.recovering.notified().await;
        assert!(events.names().is_empty());
        tool.release.notify_one();
        assert_eq!(
            run.await.unwrap().unwrap(),
            RunOutcome::Aborted(CancelReason::User)
        );
    })
    .await
    .expect("hard stop settles");
    assert_eq!(events.names(), ["end:a1", "result:a1:Operation aborted"]);
    let messages = agent.messages();
    let Some(AgentMessage::Llm(Message::ToolResult(result))) = messages.last() else {
        panic!("missing terminal result");
    };
    assert!(result.is_error);
    assert_eq!(result.details, Some(json!({ "mutation": "committed" })));
}

/// Marks that it ran.
struct MarkTool {
    ran: Arc<AtomicBool>,
    schema: Value,
}

#[async_trait]
impl Tool for MarkTool {
    fn name(&self) -> &str {
        "mark"
    }

    fn description(&self) -> &str {
        "Marks that it ran."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, _cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.ran.store(true, Ordering::SeqCst);
        Ok(ToolOutput::default())
    }
}

/// Delays clearing call `b`, then records whether any call already ran.
struct SlowClearance {
    ran: Arc<AtomicBool>,
    seen: Mutex<Option<bool>>,
}

#[async_trait]
impl ToolHooks for SlowClearance {
    async fn before_tool_call(
        &self,
        call: BeforeToolCallContext<'_>,
        _cancel: &CancellationToken,
    ) -> Result<ToolCallDecision, ToolError> {
        if call.tool_call.id == "b" {
            tokio::time::sleep(Duration::from_millis(100)).await;
            *self.seen.lock().unwrap() = Some(self.ran.load(Ordering::SeqCst));
        }
        Ok(ToolCallDecision::Allow)
    }
}

/// A parallel batch starts executing only once every call passed `before_tool_call`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_call_starts_before_the_batch_is_cleared() {
    let ran = Arc::new(AtomicBool::new(false));
    let hooks = Arc::new(SlowClearance {
        ran: ran.clone(),
        seen: Mutex::new(None),
    });
    let mut config = AgentConfig::new(
        Arc::new(ScriptedApi::new(vec![
            turn(&[("a", "mark", json!({})), ("b", "mark", json!({}))]),
            text("done"),
        ])),
        scripted_model(),
    );
    config.tools = vec![Arc::new(MarkTool {
        ran: ran.clone(),
        schema: json!({ "type": "object" }),
    })];
    config.runtime = ToolRuntime::new(vec![hooks.clone()]);
    let agent = Agent::new(config);
    let outcome = tokio::time::timeout(SETTLE, agent.prompt(vec![user("go").into()]))
        .await
        .expect("run settles")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Done);
    assert_eq!(*hooks.seen.lock().unwrap(), Some(false));
    assert!(ran.load(Ordering::SeqCst));
}

/// Fails persisting the end of call `fast`.
struct FailFastEnd;

#[async_trait]
impl Persist for FailFastEnd {
    async fn persist(&self, event: &AgentEvent) -> Result<(), PersistError> {
        match event {
            AgentEvent::ToolExecutionEnd { call_id, .. } if call_id == "fast" => {
                Err(PersistError("disk full".into()))
            }
            _ => Ok(()),
        }
    }
}

/// `{"slow": true}` waits for its cancellation, then finishes after a delay; otherwise
/// returns at once.
struct SettleTool {
    done: AtomicBool,
    schema: Value,
}

#[async_trait]
impl Tool for SettleTool {
    fn name(&self) -> &str {
        "settle"
    }

    fn description(&self) -> &str {
        "Finishes after its cancellation when slow."
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        if cx.call.arguments.get("slow").and_then(Value::as_bool) == Some(true) {
            cx.cancel.cancelled().await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            self.done.store(true, Ordering::SeqCst);
        }
        Ok(ToolOutput::default())
    }
}

/// A persistence failure mid-batch stops the other calls and returns only after
/// every call was joined, so no tool task outlives the loop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_persist_joins_every_call_first() {
    let tool = Arc::new(SettleTool {
        done: AtomicBool::new(false),
        schema: json!({ "type": "object" }),
    });
    let agent = bare_agent(
        vec![
            turn(&[
                ("slow", "settle", json!({ "slow": true })),
                ("fast", "settle", json!({})),
            ]),
            text("done"),
        ],
        vec![tool.clone() as Arc<dyn Tool>],
        Arc::new(FailFastEnd),
    );
    let _ = tokio::time::timeout(SETTLE, agent.prompt(vec![user("go").into()]))
        .await
        .expect("run settles");
    assert!(tool.done.load(Ordering::SeqCst));
}

// ---------------------------------------------------------------------------------------
// Nested calls
// ---------------------------------------------------------------------------------------

struct ScriptTool<F> {
    name: &'static str,
    run: F,
}

#[async_trait]
impl<F, Fut> Tool for ScriptTool<F>
where
    F: Fn(ToolContext) -> Fut + Send + Sync,
    Fut: Future<Output = ToolOutput> + Send + 'static,
{
    fn name(&self) -> &str {
        self.name
    }

    fn description(&self) -> &str {
        "Runs a test script."
    }

    fn parameters(&self) -> &Value {
        static SCHEMA: OnceLock<Value> = OnceLock::new();
        SCHEMA.get_or_init(|| json!({ "type": "object" }))
    }

    fn nestable(&self) -> bool {
        self.name != "outer"
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        Ok((self.run)(cx).await)
    }
}

#[derive(Default)]
struct NestedEvents {
    events: Mutex<Vec<AgentEvent>>,
    nested_end: Notify,
}

#[async_trait]
impl Persist for NestedEvents {
    async fn persist(&self, event: &AgentEvent) -> Result<(), PersistError> {
        if matches!(
            event,
            AgentEvent::ToolExecutionStart { .. }
                | AgentEvent::ToolExecutionUpdate { .. }
                | AgentEvent::ToolExecutionEnd { .. }
        ) {
            self.events.lock().unwrap().push(event.clone());
            if matches!(
                event,
                AgentEvent::ToolExecutionEnd {
                    parent_call_id: Some(_),
                    ..
                }
            ) {
                self.nested_end.notify_one();
            }
        }
        Ok(())
    }
}

fn nested_agent<F, Fut>(mut tools: Vec<Arc<dyn Tool>>, script: F) -> (Arc<Agent>, Arc<NestedEvents>)
where
    F: Fn(ToolContext) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    tools.push(Arc::new(ScriptTool {
        name: "outer",
        run: move |cx: ToolContext| {
            assert!(cx.parent.is_none() && cx.calls.available());
            let script = script(cx);
            async move {
                script.await;
                ToolOutput::default()
            }
        },
    }));
    let events = Arc::new(NestedEvents::default());
    let agent = bare_agent(
        vec![turn(&[("outer", "outer", json!({}))]), text("done")],
        tools,
        events.clone(),
    );
    (agent, events)
}

async fn run_outer(agent: &Agent) {
    let outcome = tokio::time::timeout(TIMEOUT, agent.prompt(vec![user("go").into()]))
        .await
        .expect("outer settles")
        .expect("run succeeds");
    assert_eq!(outcome, RunOutcome::Done);
    let results: Vec<_> = agent
        .messages()
        .into_iter()
        .filter_map(|message| match message {
            AgentMessage::Llm(Message::ToolResult(result)) => Some(result),
            _ => None,
        })
        .collect();
    let [result] = results.as_slice() else {
        panic!("only the outer call belongs in the transcript: {results:?}");
    };
    assert_eq!(result.tool_call_id, "outer");
    assert!(
        !result.is_error,
        "outer failed: {}",
        first_text(&result.content)
    );
}

#[tokio::test]
async fn nested_calls_emit_start_updates_and_end_under_the_outer_id() {
    let chatty = Arc::new(ChattyTool {
        schema: json!({ "type": "object" }),
    });
    let (agent, events) = nested_agent(vec![chatty.clone()], |cx| async move {
        let tools = cx.calls.tools();
        assert_eq!(
            tools.iter().map(|tool| tool.name()).collect::<Vec<_>>(),
            ["chatty", "deferred"]
        );
        assert!(!cx.calls.call("chatty", JsonMap::new()).await.is_error);
        assert!(!cx.calls.call("deferred", JsonMap::new()).await.is_error);
    });
    agent.set_deferred(vec![
        chatty,
        Arc::new(ScriptTool {
            name: "deferred",
            run: |cx: ToolContext| async move {
                assert_eq!(cx.parent.as_deref(), Some("outer"));
                assert!(!cx.calls.available());
                assert!(!cx.steer.is_pending());
                ToolOutput::default()
            },
        }),
    ]);
    run_outer(&agent).await;
    let events = events.events.lock().unwrap();
    let mut invocations = Vec::new();
    let calls: Vec<_> = events
        .iter()
        .map(|event| match event {
            AgentEvent::ToolExecutionStart {
                call_id,
                parent_call_id,
                ..
            } => ("start", call_id.as_str(), parent_call_id.as_deref()),
            AgentEvent::ToolExecutionUpdate {
                call_id,
                parent_call_id,
                ..
            } => ("update", call_id.as_str(), parent_call_id.as_deref()),
            AgentEvent::ToolExecutionEnd {
                call_id,
                parent_call_id,
                invocation,
                duration_ms,
                ..
            } => {
                invocations.push(invocation.expect("executed call has invocation"));
                assert!(duration_ms.is_some());
                ("end", call_id.as_str(), parent_call_id.as_deref())
            }
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(
        calls,
        [
            ("start", "outer", None),
            ("start", "outer/1", Some("outer")),
            ("update", "outer/1", Some("outer")),
            ("update", "outer/1", Some("outer")),
            ("update", "outer/1", Some("outer")),
            ("end", "outer/1", Some("outer")),
            ("start", "outer/2", Some("outer")),
            ("end", "outer/2", Some("outer")),
            ("end", "outer", None),
        ]
    );
    assert_eq!(
        invocations
            .into_iter()
            .collect::<std::collections::HashSet<_>>()
            .len(),
        3
    );
}

struct NestedPolicy;

#[async_trait]
impl ToolHooks for NestedPolicy {
    async fn before_tool_call(
        &self,
        cx: BeforeToolCallContext<'_>,
        _: &CancellationToken,
    ) -> Result<ToolCallDecision, ToolError> {
        if cx.tool_call.name != "mark" {
            return Ok(ToolCallDecision::Allow);
        }
        assert_eq!(cx.parent, Some("outer"));
        let assistant_message = cx
            .assistant_message
            .expect("model-driven nested call carries assistant_message");
        let original = assistant_message.tool_calls().next().unwrap();
        assert_eq!(
            (original.id.as_str(), original.name.as_str()),
            ("outer", "outer")
        );
        assert!(cx.context.messages.iter().any(|message| {
            matches!(message, AgentMessage::Llm(Message::Assistant(assistant)) if assistant == assistant_message)
        }));
        Ok(ToolCallDecision::Block {
            reason: Some("blocked by test".into()),
            terminate: false,
            origin: Some("test".into()),
        })
    }

    async fn after_tool_call(
        &self,
        cx: AfterToolCallContext<'_>,
        _: &CancellationToken,
    ) -> Result<Option<AfterToolCallResult>, ToolError> {
        if cx.tool_call.name != "typed" {
            return Ok(None);
        }
        assert_eq!(cx.parent, Some("outer"));
        assert_eq!(cx.result.structured_content, Some(json!({ "ok": true })));
        Ok(Some(AfterToolCallResult {
            content: Some(vec![UserBlock::Text {
                text: "replaced".into(),
            }]),
            ..Default::default()
        }))
    }
}

#[tokio::test]
async fn nested_before_hook_can_block_execution() {
    let ran = Arc::new(AtomicBool::new(false));
    let (agent, _) = nested_agent(
        vec![Arc::new(MarkTool {
            ran: ran.clone(),
            schema: json!({ "type": "object" }),
        })],
        |cx| async move {
            let blocked = cx.calls.call("mark", JsonMap::new()).await;
            assert!(blocked.is_error);
            assert_eq!(first_text(&blocked.content), "blocked by test");
            assert_eq!(
                Blocked::of(blocked.details.as_ref())
                    .unwrap()
                    .origin
                    .as_deref(),
                Some("test")
            );
        },
    );
    agent.set_tool_hooks(vec![Arc::new(NestedPolicy)]);
    run_outer(&agent).await;
    assert!(!ran.load(Ordering::SeqCst));
}

#[tokio::test]
async fn any_of_errors_name_the_intended_branch() {
    let probe = Arc::new(Probe::default());
    let paths = Arc::new(ProbeTool {
        name: "paths",
        mode: ExecutionMode::Parallel,
        probe: probe.clone(),
        schema: json!({
            "type": "object",
            "properties": { "path": { "anyOf": [
                { "type": "string" },
                { "type": "array", "items": { "type": "string" }, "maxItems": 20 }
            ] } }
        }),
    });
    let (agent, _) = nested_agent(vec![paths], |cx| async move {
        let many: Vec<String> = (0..26)
            .map(|i| format!("crates/axo/src/tools/file_{i}.rs"))
            .collect();
        let result = cx
            .calls
            .call("paths", JsonMap::from_iter([("path".into(), json!(many))]))
            .await;
        let text = first_text(&result.content);
        assert!(
            text.contains("path: the value has more than 20 items"),
            "{text}"
        );
        assert!(
            !text.contains("anyOf") && !text.contains("file_25"),
            "{text}"
        );
        let result = cx
            .calls
            .call("paths", JsonMap::from_iter([("path".into(), json!(7))]))
            .await;
        let text = first_text(&result.content);
        assert!(
            text.contains("path: 7 is not valid under any of the schemas"),
            "{text}"
        );
    });
    run_outer(&agent).await;
    assert!(probe.started().is_empty());
}

#[tokio::test]
async fn nested_calls_reject_unknown_invalid_and_non_nestable_tools() {
    let probe = Arc::new(Probe::default());
    let (agent, events) = nested_agent(
        vec![probe_tool("probe", ExecutionMode::Parallel, &probe)],
        |cx| async move {
            for (name, args, expected) in [
                ("unknown", JsonMap::new(), "Tool unknown not found"),
                (
                    "probe",
                    JsonMap::from_iter([("ms".into(), json!("wrong"))]),
                    "Validation failed for tool \"probe\":",
                ),
                (
                    "outer",
                    JsonMap::new(),
                    "outer cannot be called by another tool",
                ),
            ] {
                let result = cx.calls.call(name, args).await;
                assert!(result.is_error);
                assert!(
                    first_text(&result.content).starts_with(expected),
                    "{result:?}"
                );
            }
        },
    );
    run_outer(&agent).await;
    assert!(probe.started().is_empty());
    assert_eq!(
        events
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| matches!(
                event,
                AgentEvent::ToolExecutionEnd {
                    parent_call_id: Some(_),
                    invocation: None,
                    duration_ms: None,
                    ..
                }
            ))
            .count(),
        3
    );
}

#[tokio::test]
async fn nested_sequential_tools_never_overlap_but_parallel_ones_do() {
    let sequential = Arc::new(Probe::default());
    let parallel = Arc::new(Probe::default());
    let (agent, _) = nested_agent(
        vec![
            probe_tool("serial", ExecutionMode::Sequential, &sequential),
            probe_tool("parallel", ExecutionMode::Parallel, &parallel),
        ],
        |cx| async move {
            for name in ["serial", "parallel"] {
                let args = JsonMap::from_iter([("ms".into(), json!(50))]);
                let (a, b) =
                    tokio::join!(cx.calls.call(name, args.clone()), cx.calls.call(name, args));
                assert!(!a.is_error && !b.is_error);
            }
        },
    );
    run_outer(&agent).await;
    assert_eq!(sequential.max_running.load(Ordering::SeqCst), 1);
    assert_eq!(parallel.max_running.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn nested_family_cancellation_hard_stops_and_recovers() {
    let parked = Arc::new(ParkedTool {
        started: Notify::new(),
        schema: json!({ "type": "object" }),
    });
    let armed = Arc::new(ArmedTool {
        schema: json!({ "type": "object" }),
        admitted: Notify::new(),
        recovering: Arc::default(),
        release: Arc::default(),
    });
    let (agent, _) = nested_agent(vec![parked.clone(), armed.clone()], move |cx| {
        let (parked, armed) = (parked.clone(), armed.clone());
        async move {
            let hung = cx.calls.call("parked", JsonMap::new());
            let recovering = cx.calls.call("armed", JsonMap::new());
            parked.started.notified().await;
            armed.admitted.notified().await;
            let stopped = tokio::time::Instant::now();
            cx.calls.cancel();
            armed.release.notify_one();
            let (hung, recovered) = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::join!(hung, recovering)
            })
            .await
            .expect("both calls settle within the stop grace plus slack");
            assert!(stopped.elapsed() >= Duration::from_secs(3));
            assert!(hung.is_error);
            assert_eq!(first_text(&hung.content), "Operation aborted");
            assert_eq!(recovered.details, Some(json!({ "mutation": "committed" })));
        }
    });
    run_outer(&agent).await;
}

#[tokio::test]
async fn nested_call_survives_outer_return_and_a_dropped_waiter() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let detached = Arc::new(ScriptTool {
        name: "detached",
        run: {
            let (started, release) = (started.clone(), release.clone());
            move |_: ToolContext| {
                let (started, release) = (started.clone(), release.clone());
                async move {
                    started.notify_one();
                    release.notified().await;
                    ToolOutput::default()
                }
            }
        },
    });
    let (agent, events) = nested_agent(vec![detached], move |cx| {
        let started = started.clone();
        async move {
            drop(cx.calls.call("detached", JsonMap::new()));
            started.notified().await;
        }
    });
    run_outer(&agent).await;
    assert!(
        matches!(events.events.lock().unwrap().last(), Some(AgentEvent::ToolExecutionEnd { call_id, .. }) if call_id == "outer")
    );
    release.notify_one();
    tokio::time::timeout(TIMEOUT, events.nested_end.notified())
        .await
        .expect("detached call emits end");
    assert!(
        matches!(events.events.lock().unwrap().last(), Some(AgentEvent::ToolExecutionEnd { call_id, result, .. }) if call_id == "outer/1" && !result.is_error)
    );
}

#[tokio::test]
async fn nested_tool_panic_becomes_an_error_result() {
    let panics = Arc::new(ScriptTool {
        name: "panics",
        run: |_: ToolContext| async move { panic!("kaboom") },
    });
    let (agent, _) = nested_agent(vec![panics], |cx| async move {
        let result = cx.calls.call("panics", JsonMap::new()).await;
        assert!(result.is_error);
        assert!(first_text(&result.content).starts_with("Tool panics crashed:"));
    });
    run_outer(&agent).await;
}

#[tokio::test]
async fn nested_hook_content_overrides_clear_structured_content() {
    let typed = Arc::new(ScriptTool {
        name: "typed",
        run: |_: ToolContext| async move {
            ToolOutput {
                structured_content: Some(json!({ "ok": true })),
                ..ToolOutput::default()
            }
        },
    });
    let (agent, _) = nested_agent(vec![typed], |cx| async move {
        let result = cx.calls.call("typed", JsonMap::new()).await;
        assert_eq!(first_text(&result.content), "replaced");
        assert!(result.structured_content.is_none());
    });
    agent.set_tool_hooks(vec![Arc::new(NestedPolicy)]);
    run_outer(&agent).await;
}

#[tokio::test]
async fn nested_structured_content_reaches_the_caller_but_not_events() {
    let typed = Arc::new(ScriptTool {
        name: "typed",
        run: |_: ToolContext| async move {
            ToolOutput {
                structured_content: Some(json!({ "ok": true })),
                ..ToolOutput::default()
            }
        },
    });
    let (agent, events) = nested_agent(vec![typed], |cx| async move {
        let result = cx.calls.call("typed", JsonMap::new()).await;
        assert_eq!(result.structured_content, Some(json!({ "ok": true })));
    });
    run_outer(&agent).await;
    let events = events.events.lock().unwrap();
    let nested = events
        .iter()
        .find_map(|event| match event {
            AgentEvent::ToolExecutionEnd {
                result,
                parent_call_id: Some(_),
                ..
            } => Some(result),
            _ => None,
        })
        .expect("nested end event");
    assert!(nested.structured_content.is_none());
}

#[tokio::test]
async fn shared_input_queue_tracks_steering_two_phase_ack_rollback_and_follow_up() {
    let queue = InputQueue::new(QueueMode::OneAtATime, QueueMode::OneAtATime);
    let steer_signal = queue.steer_signal();
    assert!(!steer_signal.is_pending());
    assert!(queue.is_empty());

    // Follow-ups never raise steer_pending.
    queue.follow_up(QueuedMessage {
        message: user("f1"),
        id: Some("f1".into()),
    });
    assert!(!steer_signal.is_pending());
    assert!(!queue.is_empty());

    // Steering raises steer_pending; rollback toggles it cleanly.
    queue.steer(QueuedMessage {
        message: user("s1"),
        id: Some("s1".into()),
    });
    queue.steer(QueuedMessage {
        message: user("s2"),
        id: Some("s2".into()),
    });
    assert!(steer_signal.is_pending());
    assert_eq!(queue.queued_ids(), labels(&["s1", "s2", "f1"]));

    let removed_s1 = queue.remove_queued("s1").expect("s1 present");
    assert!(steer_signal.is_pending());
    let removed_s2 = queue.remove_queued("s2").expect("s2 present");
    assert!(!steer_signal.is_pending());
    assert_eq!(queue.queued_ids(), labels(&["f1"]));

    queue.restore_queued(removed_s2);
    queue.restore_queued(removed_s1);
    assert!(steer_signal.is_pending());
    assert_eq!(queue.queued_ids(), labels(&["s1", "s2", "f1"]));

    // Two-phase peek leaves steers queued on fail-open hook failures; ack removes only matched ids.
    let peeked = queue.peek_steering();
    assert_eq!(peeked.len(), 1);
    assert_eq!(peeked[0].id.as_deref(), Some("s1"));
    assert!(steer_signal.is_pending());
    assert_eq!(queue.queued_ids(), labels(&["s1", "s2", "f1"]));

    let acked = queue.ack_steering_ids(&["s1".into()]);
    assert_eq!(acked.len(), 1);
    assert_eq!(acked[0].id.as_deref(), Some("s1"));
    assert!(steer_signal.is_pending());
    assert_eq!(queue.queued_ids(), labels(&["s2", "f1"]));

    let acked = queue.ack_steering_ids(&["s2".into()]);
    assert_eq!(acked.len(), 1);
    assert_eq!(acked[0].id.as_deref(), Some("s2"));
    assert!(!steer_signal.is_pending());
    assert_eq!(queue.queued_ids(), labels(&["f1"]));

    // QueueMode::All preserves concurrently arriving steers when earlier peeked ids are acked.
    let all_queue = InputQueue::new(QueueMode::All, QueueMode::All);
    let all_signal = all_queue.steer_signal();
    all_queue.steer(QueuedMessage {
        message: user("a"),
        id: Some("a".into()),
    });
    all_queue.steer(QueuedMessage {
        message: user("b"),
        id: Some("b".into()),
    });
    let batch = all_queue.peek_steering();
    let batch_ids: Vec<String> = batch.iter().filter_map(|m| m.id.clone()).collect();
    assert_eq!(batch_ids, labels(&["a", "b"]));
    all_queue.steer(QueuedMessage {
        message: user("c"),
        id: Some("c".into()),
    });
    let acked = all_queue.ack_steering_ids(&batch_ids);
    assert_eq!(
        acked
            .iter()
            .filter_map(|m| m.id.as_deref())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
    assert!(all_signal.is_pending());
    assert_eq!(all_queue.queued_ids(), labels(&["c"]));
    assert_eq!(all_queue.ack_steering_ids(&["c".into()]).len(), 1);
    assert!(!all_signal.is_pending());

    // Agent sharing the InputQueue drains follow-ups queued directly on the shared queue.
    let api = Arc::new(ScriptedApi::new(vec![text("first"), text("second")]));
    let agent = Agent::new(AgentConfig {
        queue: queue.clone(),
        ..AgentConfig::new(api.clone(), scripted_model())
    });
    assert!(Arc::ptr_eq(agent.queue(), &queue));
    let outcome = agent
        .prompt(vec![user("start").into()])
        .await
        .expect("prompt succeeds");
    assert_eq!(outcome, RunOutcome::Done);
    assert!(queue.is_empty());
    let requests = api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        convo(requests[1].transcript.messages()),
        labels(&["user:start", "assistant:Stop", "user:f1"])
    );
}

struct TopLevelHookCheck {
    seen_before: Mutex<Vec<(String, Option<String>)>>,
    seen_after: Mutex<Vec<(String, Option<String>)>>,
}

#[async_trait]
impl ToolHooks for TopLevelHookCheck {
    async fn before_tool_call(
        &self,
        cx: BeforeToolCallContext<'_>,
        _: &CancellationToken,
    ) -> Result<ToolCallDecision, ToolError> {
        assert!(
            cx.assistant_message.is_none(),
            "top-level and its nested calls have no assistant_message"
        );
        self.seen_before
            .lock()
            .unwrap()
            .push((cx.tool_call.name.clone(), cx.parent.map(str::to_owned)));
        Ok(ToolCallDecision::Allow)
    }

    async fn after_tool_call(
        &self,
        cx: AfterToolCallContext<'_>,
        _: &CancellationToken,
    ) -> Result<Option<AfterToolCallResult>, ToolError> {
        assert!(
            cx.assistant_message.is_none(),
            "top-level and its nested calls have no assistant_message"
        );
        self.seen_after
            .lock()
            .unwrap()
            .push((cx.tool_call.name.clone(), cx.parent.map(str::to_owned)));
        Ok(None)
    }
}

struct NonNestableSequentialCaller {
    entered: Arc<Notify>,
    schema: Value,
}

#[async_trait]
impl Tool for NonNestableSequentialCaller {
    fn name(&self) -> &str {
        "codemode"
    }

    fn description(&self) -> &str {
        "non-nestable sequential tool that runs nested calls"
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    fn nestable(&self) -> bool {
        false
    }

    fn execution_mode(&self) -> ExecutionMode {
        ExecutionMode::Sequential
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.entered.notify_one();
        // Run both sequential and parallel nested calls while holding top-level gate.write().
        let serial = cx
            .calls
            .call("serial", JsonMap::from_iter([("ms".into(), json!(10))]))
            .await;
        assert!(!serial.is_error);
        let (p1, p2) = tokio::join!(
            cx.calls
                .call("parallel", JsonMap::from_iter([("ms".into(), json!(20))])),
            cx.calls
                .call("parallel", JsonMap::from_iter([("ms".into(), json!(20))])),
        );
        assert!(!p1.is_error && !p2.is_error);
        Ok(ToolOutput {
            content: vec![UserBlock::Text {
                text: "codemode done".into(),
            }],
            structured_content: Some(json!({ "nested": "ok" })),
            ..ToolOutput::default()
        })
    }
}

#[tokio::test]
async fn top_level_call_gates_sequential_vs_parallel_and_nested_calls_never_deadlock() {
    let serial_probe = Arc::new(Probe::default());
    let parallel_probe = Arc::new(Probe::default());
    let entered = Arc::new(Notify::new());
    let events = Arc::new(NestedEvents::default());
    let hook_check = Arc::new(TopLevelHookCheck {
        seen_before: Mutex::new(Vec::new()),
        seen_after: Mutex::new(Vec::new()),
    });

    let agent = Agent::new(AgentConfig {
        tools: vec![
            probe_tool("serial", ExecutionMode::Sequential, &serial_probe),
            probe_tool("parallel", ExecutionMode::Parallel, &parallel_probe),
            Arc::new(NonNestableSequentialCaller {
                entered: entered.clone(),
                schema: json!({ "type": "object" }),
            }),
        ],
        runtime: ToolRuntime::new(vec![hook_check.clone()]),
        persist: Some(events.clone()),
        ..AgentConfig::new(Arc::new(ScriptedApi::new(Vec::new())), scripted_model())
    });

    let call_top = |id: &str, name: &str, args: JsonMap| {
        execute_top_level_call(
            agent.clone(),
            ToolCall {
                id: id.into(),
                name: name.into(),
                arguments: args,
                arguments_error: None,
                thought_signature: None,
            },
            SteerSignal::never(),
            CancellationToken::new(),
        )
    };
    let ms_args = |ms: u64| JsonMap::from_iter([("ms".into(), json!(ms))]);

    // 1. Two parallel top-level calls overlap; two sequential top-level calls never overlap.
    let (p1, p2) = tokio::join!(
        call_top("p1", "parallel", ms_args(50)),
        call_top("p2", "parallel", ms_args(50)),
    );
    assert!(!p1.output.is_error && !p2.output.is_error);
    assert_eq!(parallel_probe.max_running.load(Ordering::SeqCst), 2);
    drop((p1, p2));

    let (s1, s2) = tokio::join!(
        call_top("s1", "serial", ms_args(40)),
        call_top("s2", "serial", ms_args(40)),
    );
    assert!(!s1.output.is_error && !s2.output.is_error);
    assert_eq!(serial_probe.max_running.load(Ordering::SeqCst), 1);
    drop((s1, s2));

    // 2. Sequential non-nestable tool holding top-level gate.write() invokes nested Calls
    //    without self-deadlocking, while blocking another top-level call on the same gate.
    events.events.lock().unwrap().clear();
    let cm_future = call_top("cm", "codemode", JsonMap::new());
    let waiter_future = async {
        entered.notified().await;
        call_top("after_cm", "parallel", ms_args(5)).await
    };
    let (cm_res, after_res) =
        tokio::time::timeout(TIMEOUT, async { tokio::join!(cm_future, waiter_future) })
            .await
            .expect("sequential tool with nested calls must not deadlock on top-level gate");

    assert!(!cm_res.output.is_error);
    assert_eq!(cm_res.name, "codemode");
    assert_eq!(
        cm_res.output.structured_content,
        Some(json!({ "nested": "ok" }))
    );
    assert!(!after_res.output.is_error);

    // Events: cm starts and finishes before after_cm starts; cm end strips structured_content
    // and carries cm's invocation id.
    let cm_guard_id = cm_res
        .guard
        .as_ref()
        .expect("executed call holds guard")
        .id();
    let recorded = events.events.lock().unwrap();
    let cm_end_pos = recorded
        .iter()
        .position(|event| {
            matches!(
                event,
                AgentEvent::ToolExecutionEnd {
                    call_id,
                    parent_call_id: None,
                    result,
                    invocation,
                    ..
                } if call_id == "cm"
                    && result.structured_content.is_none()
                    && *invocation == Some(cm_guard_id)
            )
        })
        .expect("cm ToolExecutionEnd with stripped structured_content and matching invocation");
    let after_start_pos = recorded
        .iter()
        .position(|event| {
            matches!(
                event,
                AgentEvent::ToolExecutionStart {
                    call_id,
                    parent_call_id: None,
                    ..
                } if call_id == "after_cm"
            )
        })
        .expect("after_cm ToolExecutionStart");
    assert!(
        cm_end_pos < after_start_pos,
        "after_cm must wait until sequential cm finishes"
    );
    assert!(recorded.iter().any(|event| matches!(
        event,
        AgentEvent::ToolExecutionEnd {
            parent_call_id: Some(parent),
            ..
        } if parent == "cm"
    )));
    drop(recorded);

    // Hooks observed assistant_message == None for both top-level and nested calls.
    let before = hook_check.seen_before.lock().unwrap();
    assert!(before.contains(&("codemode".into(), None)));
    assert!(before.contains(&("serial".into(), Some("cm".into()))));
    assert!(before.contains(&("parallel".into(), Some("cm".into()))));
    let after = hook_check.seen_after.lock().unwrap();
    assert!(after.contains(&("codemode".into(), None)));
    assert!(after.contains(&("serial".into(), Some("cm".into()))));
}

struct WaitCancelTool {
    name: &'static str,
    started: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
    schema: Value,
}

#[async_trait]
impl Tool for WaitCancelTool {
    fn name(&self) -> &str {
        self.name
    }

    fn description(&self) -> &str {
        "waits until cancelled"
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        self.started.notify_one();
        cx.cancel.cancelled().await;
        self.cancelled.store(true, Ordering::SeqCst);
        Err(ToolError("cancelled".into()))
    }
}

struct SpawnNestedAndWaitTool {
    outer_started: Arc<Notify>,
    outer_cancelled: Arc<AtomicBool>,
    schema: Value,
}

#[async_trait]
impl Tool for SpawnNestedAndWaitTool {
    fn name(&self) -> &str {
        "outer_wait"
    }

    fn description(&self) -> &str {
        "spawns nested wait tool and waits for cancel"
    }

    fn parameters(&self) -> &Value {
        &self.schema
    }

    async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
        let nested = cx.calls.call("inner_wait", JsonMap::new());
        self.outer_started.notify_one();
        cx.cancel.cancelled().await;
        self.outer_cancelled.store(true, Ordering::SeqCst);
        let nested_out = nested.await;
        assert!(nested_out.is_error);
        Err(ToolError("outer cancelled".into()))
    }
}

#[tokio::test]
async fn independent_guard_lifetime_and_runtime_stop_cancels_top_level_and_nested_calls() {
    let runtime = ToolRuntime::new(Vec::new());
    let inner_started = Arc::new(Notify::new());
    let inner_cancelled = Arc::new(AtomicBool::new(false));
    let outer_started = Arc::new(Notify::new());
    let outer_cancelled = Arc::new(AtomicBool::new(false));
    let probe = Arc::new(Probe::default());

    let agent = Agent::new(AgentConfig {
        runtime: runtime.clone(),
        tools: vec![
            probe_tool("quick", ExecutionMode::Parallel, &probe),
            Arc::new(WaitCancelTool {
                name: "inner_wait",
                started: inner_started.clone(),
                cancelled: inner_cancelled.clone(),
                schema: json!({ "type": "object" }),
            }),
            Arc::new(SpawnNestedAndWaitTool {
                outer_started: outer_started.clone(),
                outer_cancelled: outer_cancelled.clone(),
                schema: json!({ "type": "object" }),
            }),
        ],
        ..AgentConfig::new(Arc::new(ScriptedApi::new(Vec::new())), scripted_model())
    });
    assert!(Arc::ptr_eq(agent.runtime(), &runtime));

    let make_call = |id: &str, name: &str| ToolCall {
        id: id.into(),
        name: name.into(),
        arguments: JsonMap::new(),
        arguments_error: None,
        thought_signature: None,
    };

    // 1. IndependentGuard keeps the invocation active until explicitly dropped.
    let result = execute_top_level_call(
        agent.clone(),
        make_call("q1", "quick"),
        SteerSignal::never(),
        CancellationToken::new(),
    )
    .await;
    assert!(!result.output.is_error);
    let guard = result.guard.expect("executed call holds guard");
    let id = guard.id();
    assert!(runtime.is_independent_active(id));
    drop(guard);
    assert!(!runtime.is_independent_active(id));

    // 2. ToolRuntime::stop() cancels both active top-level and nested calls even when
    //    the caller's CancellationToken is never cancelled.
    let stop_token = runtime.stop_token();
    assert!(!runtime.is_stopped());
    assert!(!stop_token.is_cancelled());

    let caller_cancel = CancellationToken::new();
    let call_fut = execute_top_level_call(
        agent.clone(),
        make_call("o1", "outer_wait"),
        SteerSignal::never(),
        caller_cancel.clone(),
    );
    let stop_fut = async {
        outer_started.notified().await;
        inner_started.notified().await;
        runtime.stop();
    };
    let (res, ()) = tokio::time::timeout(TIMEOUT, async { tokio::join!(call_fut, stop_fut) })
        .await
        .expect("ToolRuntime::stop() cancels active top-level and nested calls");

    assert!(runtime.is_stopped());
    assert!(stop_token.is_cancelled());
    assert!(!caller_cancel.is_cancelled());
    assert!(outer_cancelled.load(Ordering::SeqCst));
    assert!(inner_cancelled.load(Ordering::SeqCst));
    assert!(res.output.is_error);
    drop(res.guard);

    // Subsequent calls and prompts after runtime.stop() abort immediately.
    let before_count = probe.started().len();
    let aborted = execute_top_level_call(
        agent.clone(),
        make_call("q2", "quick"),
        SteerSignal::never(),
        CancellationToken::new(),
    )
    .await;
    assert!(aborted.output.is_error);
    assert!(aborted.guard.is_none());
    assert_eq!(first_text(&aborted.output.content), "Operation aborted");
    assert_eq!(probe.started().len(), before_count);

    let prompt_outcome = agent
        .prompt(vec![user("after stop").into()])
        .await
        .expect("prompt returns cancelled outcome");
    assert_eq!(prompt_outcome, RunOutcome::Aborted(CancelReason::Shutdown));
}

#[tokio::test]
async fn top_level_nested_calls_survive_outer_caller_cancel() {
    let runtime = ToolRuntime::new(Vec::new());
    let (tx, rx) = tokio::sync::oneshot::channel();
    struct ExportCalls(
        Mutex<Option<tokio::sync::oneshot::Sender<axo_agent::Calls>>>,
        Value,
    );
    #[async_trait]
    impl Tool for ExportCalls {
        fn name(&self) -> &str {
            "export"
        }
        fn description(&self) -> &str {
            "exports nested calls handle"
        }
        fn parameters(&self) -> &Value {
            &self.1
        }
        async fn execute(&self, cx: ToolContext) -> Result<ToolOutput, ToolError> {
            let _ = self.0.lock().unwrap().take().unwrap().send(cx.calls);
            Ok(ToolOutput::default())
        }
    }
    let probe = Arc::new(Probe::default());
    let agent = Agent::new(AgentConfig {
        runtime: runtime.clone(),
        tools: vec![
            Arc::new(ExportCalls(
                Mutex::new(Some(tx)),
                json!({ "type": "object" }),
            )),
            probe_tool("quick", ExecutionMode::Parallel, &probe),
        ],
        ..AgentConfig::new(Arc::new(ScriptedApi::new(Vec::new())), scripted_model())
    });
    let caller_cancel = CancellationToken::new();
    let res = execute_top_level_call(
        agent.clone(),
        ToolCall {
            id: "exp".into(),
            name: "export".into(),
            arguments: JsonMap::new(),
            arguments_error: None,
            thought_signature: None,
        },
        SteerSignal::never(),
        caller_cancel.clone(),
    )
    .await;
    assert!(!res.output.is_error);
    let calls = rx.await.expect("calls handle");
    caller_cancel.cancel();
    let nested = calls.call("quick", JsonMap::new()).await;
    assert!(!nested.is_error, "{}", first_text(&nested.content));
    assert_eq!(probe.started().len(), 1);
    drop(agent);
}
