//! MCP server exposing an [`axo::Session`] or [`axo::DriverInitContext`] over `rmcp`.

use std::fmt;
use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use axo::{
    DeliveryMode, DriverInitContext, GuidanceOptions, Session, SessionEvent, SessionGuidance,
    SessionToolInfo, ToolInvocationStyle,
};
use axo_agent::ToolOutput;
use axo_ai::{JsonMap, UserBlock};
use rmcp::ErrorData as McpError;
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, Implementation,
    InitializeRequestParams, InitializeResult, ListToolsResult, PaginatedRequestParams,
    ProgressNotificationParam, ProgressToken, ServerCapabilities, ServerConfig, Tool,
    ToolAnnotations,
};
use rmcp::service::{NotificationContext, Peer, RequestContext, RoleServer};
use serde_json::{Value, json};
use tokio::sync::broadcast;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub use crate::transport::{
    LoopbackMcpServer, router, router_with_cancel, serve_io, serve_io_with_cancel, serve_loopback,
    serve_stdio,
};

const DEFAULT_GUIDE_TOOL_NAME: &str = "guide";
const DEFAULT_PROGRESS_INTERVAL: Duration = Duration::from_secs(5);
const MAX_SCHEMA_DEPTH: usize = 16;

/// Target session surface served by [`SessionMcpServer`].
///
/// Implemented for both [`axo::Session`] (standalone `Driven` sessions and live hosts)
/// and [`axo::DriverInitContext`] (external harness drivers created during
/// `SessionDriverFactory::create` before `Arc<Session>` exists).
#[async_trait]
pub trait McpSessionTarget: Send + Sync {
    fn tools_for(&self, delivery: DeliveryMode) -> Vec<SessionToolInfo>;
    fn guidance(&self, opts: GuidanceOptions) -> SessionGuidance;
    fn subscribe_events(&self) -> broadcast::Receiver<Arc<SessionEvent>>;
    async fn execute_tool(
        &self,
        call_id: Option<String>,
        name: String,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<ToolOutput, axo::Error>;
}

#[async_trait]
impl McpSessionTarget for Session {
    fn tools_for(&self, delivery: DeliveryMode) -> Vec<SessionToolInfo> {
        Session::tools_for(self, delivery)
    }

    fn guidance(&self, opts: GuidanceOptions) -> SessionGuidance {
        Session::guidance(self, opts)
    }

    fn subscribe_events(&self) -> broadcast::Receiver<Arc<SessionEvent>> {
        self.subscribe()
    }

    async fn execute_tool(
        &self,
        call_id: Option<String>,
        name: String,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<ToolOutput, axo::Error> {
        let outcome = Session::execute_tool(self, call_id, name, arguments, cancel).await?;
        Ok(outcome.output)
    }
}

#[async_trait]
impl McpSessionTarget for DriverInitContext {
    fn tools_for(&self, delivery: DeliveryMode) -> Vec<SessionToolInfo> {
        self.tool_catalog_for(delivery)
    }

    fn guidance(&self, opts: GuidanceOptions) -> SessionGuidance {
        DriverInitContext::guidance(self, opts)
    }

    fn subscribe_events(&self) -> broadcast::Receiver<Arc<SessionEvent>> {
        DriverInitContext::subscribe_events(self).unwrap_or_else(|| broadcast::channel(1).1)
    }

    async fn execute_tool(
        &self,
        call_id: Option<String>,
        name: String,
        arguments: JsonMap,
        cancel: CancellationToken,
    ) -> Result<ToolOutput, axo::Error> {
        let outcome =
            DriverInitContext::execute_tool(self, call_id, name, arguments, cancel).await?;
        Ok(outcome.output)
    }
}

/// Resolves an external call identifier (such as an ACP `PreToolUse` `toolCallId`) right
/// before [`SessionMcpServer`] executes a tool.
pub trait CallIdResolver: Send + Sync {
    fn resolve(&self, tool_name: &str, arguments: &JsonMap) -> Option<String>;
}

/// Configuration for [`SessionMcpServer`] and the HTTP/stdio transports.
#[derive(Clone)]
pub struct McpServerOptions {
    pub delivery: DeliveryMode,
    pub invocation: ToolInvocationStyle,
    /// Expose a read-only `guide` tool returning the rendered session guidance.
    pub expose_guide_tool: bool,
    /// Name of the guidance tool when [`Self::expose_guide_tool`] is enabled.
    /// When a session tool has the same name, the guidance tool takes precedence and
    /// shadows the session tool in `tools/list` (logging a warning).
    pub guide_tool_name: String,
    /// Append each tool's `prompt_guidelines` onto its MCP tool description.
    pub fold_guidelines: bool,
    /// Omit tools where `SessionToolInfo::allowed_in_mode` is `false` from `tools/list`.
    pub filter_disallowed_in_mode: bool,
    /// Include `Exposure::Hidden` tools in `tools/list` (default `false`: keep them behind
    /// `tool://<group>/` and `call`).
    pub include_hidden_tools: bool,
    /// Interval for `notifications/progress` keepalives when a caller sends `_meta.progressToken`.
    /// Set to `Duration::ZERO` to disable heartbeats.
    pub progress_interval: Duration,
    /// Optional hook to attach a harness-provided call id right before executing a tool.
    pub call_id_resolver: Option<Arc<dyn CallIdResolver>>,
}

impl fmt::Debug for McpServerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("McpServerOptions")
            .field("delivery", &self.delivery)
            .field("invocation", &self.invocation)
            .field("expose_guide_tool", &self.expose_guide_tool)
            .field("guide_tool_name", &self.guide_tool_name)
            .field("fold_guidelines", &self.fold_guidelines)
            .field("filter_disallowed_in_mode", &self.filter_disallowed_in_mode)
            .field("include_hidden_tools", &self.include_hidden_tools)
            .field("progress_interval", &self.progress_interval)
            .field("has_call_id_resolver", &self.call_id_resolver.is_some())
            .finish()
    }
}

impl Default for McpServerOptions {
    fn default() -> Self {
        Self::driven()
    }
}

impl McpServerOptions {
    /// Defaults for standalone `Driven` sessions (remote/local MCP clients without an axo turn loop).
    pub fn driven() -> Self {
        Self {
            delivery: DeliveryMode::PullOnly,
            invocation: ToolInvocationStyle::Direct,
            expose_guide_tool: true,
            guide_tool_name: DEFAULT_GUIDE_TOOL_NAME.to_owned(),
            fold_guidelines: true,
            filter_disallowed_in_mode: false,
            include_hidden_tools: false,
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
            call_id_resolver: None,
        }
    }

    /// Defaults for external session drivers where the driver injects guidance and tool catalogs directly.
    pub fn driver() -> Self {
        Self {
            delivery: DeliveryMode::Push,
            invocation: ToolInvocationStyle::Direct,
            expose_guide_tool: false,
            guide_tool_name: DEFAULT_GUIDE_TOOL_NAME.to_owned(),
            fold_guidelines: false,
            filter_disallowed_in_mode: false,
            include_hidden_tools: false,
            progress_interval: DEFAULT_PROGRESS_INTERVAL,
            call_id_resolver: None,
        }
    }

    pub fn guidance_options(&self) -> GuidanceOptions {
        GuidanceOptions {
            delivery: self.delivery,
            invocation: self.invocation,
            include_tools: true,
            include_system: true,
        }
    }
}

struct TaskGuard {
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl Drop for TaskGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
    }
}

/// `rmcp::ServerHandler` serving one [`McpSessionTarget`].
pub struct SessionMcpServer<T: McpSessionTarget> {
    target: Arc<T>,
    opts: McpServerOptions,
    forwarder: Mutex<Option<TaskGuard>>,
}

impl<T: McpSessionTarget> SessionMcpServer<T> {
    pub fn new(target: Arc<T>, opts: McpServerOptions) -> Self {
        Self {
            target,
            opts,
            forwarder: Mutex::new(None),
        }
    }

    pub fn target(&self) -> &Arc<T> {
        &self.target
    }

    pub fn options(&self) -> &McpServerOptions {
        &self.opts
    }

    fn guide_tool(&self) -> Tool {
        let schema = match json!({
            "type": "object",
            "properties": {},
            "additionalProperties": false
        }) {
            Value::Object(map) => map,
            _ => unreachable!("static JSON object"),
        };
        Tool::new(
            self.opts.guide_tool_name.clone(),
            "Read this session's project rules, persona, active mode, skills, and URL schemes. Call this first before using other tools when your client does not surface server instructions.",
            Arc::new(schema),
        )
        .with_annotations(
            ToolAnnotations::new()
                .read_only(true)
                .idempotent(true)
                .open_world(false),
        )
    }

    fn map_tool(&self, info: SessionToolInfo) -> Tool {
        let mut description = info.description;
        if self.opts.fold_guidelines && !info.prompt_guidelines.is_empty() {
            if !description.is_empty() {
                description.push_str("\n\n");
            }
            description.push_str("Guidelines:");
            for line in &info.prompt_guidelines {
                description.push_str("\n- ");
                description.push_str(line);
            }
        }
        let input_schema = match info.parameters {
            Value::Object(map) => map,
            _ => {
                let mut map = JsonMap::new();
                map.insert("type".to_owned(), Value::String("object".to_owned()));
                map
            }
        };
        let mut tool = Tool::new(info.name, description, Arc::new(input_schema));
        // CRITICAL: only forward top-level `output_schema`, never `nested_output_schema`.
        // Built-ins (`read`, `bash`, `grep`, `find`, `wait`, `spawn`) leave `output_schema`
        // as `None` because they only return structured output on nested `codemode` calls.
        if let Some(Value::Object(schema)) = info.output_schema {
            tool = tool.with_raw_output_schema(Arc::new(schema));
        }
        tool
    }

    fn list_mcp_tools(&self) -> Vec<Tool> {
        let session_tools = self.target.tools_for(self.opts.delivery);
        let mut out =
            Vec::with_capacity(session_tools.len() + usize::from(self.opts.expose_guide_tool));
        if self.opts.expose_guide_tool {
            out.push(self.guide_tool());
        }
        for info in session_tools {
            if self.opts.expose_guide_tool && info.name == self.opts.guide_tool_name {
                tracing::warn!(
                    tool = %info.name,
                    "guide tool shadows session tool with the same name"
                );
                continue;
            }
            if self.opts.filter_disallowed_in_mode && !info.allowed_in_mode {
                continue;
            }
            if info.exposure == axo::Exposure::Hidden && !self.opts.include_hidden_tools {
                continue;
            }
            out.push(self.map_tool(info));
        }
        out
    }

    fn start_event_forwarder(&self, peer: Peer<RoleServer>) {
        let mut slot = self
            .forwarder
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if slot.is_some() {
            return;
        }
        let mut rx = self.target.subscribe_events();
        let cancel = CancellationToken::new();
        let task_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = task_cancel.cancelled() => break,
                    received = rx.recv() => match received {
                        Ok(event) => {
                            if matches!(&*event, SessionEvent::ToolsChanged)
                                && (peer.is_transport_closed()
                                    || peer.notify_tool_list_changed().await.is_err())
                            {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(skipped)) => {
                            tracing::debug!(skipped, "MCP event forwarder lagged; refreshing tool list");
                            if peer.is_transport_closed()
                                || peer.notify_tool_list_changed().await.is_err()
                            {
                                break;
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        });
        *slot = Some(TaskGuard { cancel, task });
    }
}

impl<T: McpSessionTarget + 'static> ServerHandler for SessionMcpServer<T> {
    fn get_info(&self) -> ServerConfig {
        let capabilities = ServerCapabilities::builder()
            .enable_tools()
            .enable_tool_list_changed()
            .build();
        let instructions = self.target.guidance(self.opts.guidance_options()).render();
        let mut info = ServerConfig::new(capabilities)
            .with_server_info(Implementation::new("axo", env!("CARGO_PKG_VERSION")));
        if !instructions.is_empty() {
            info = info.with_instructions(instructions);
        }
        info
    }

    fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<InitializeResult, McpError>> + Send + '_ {
        context.peer.set_peer_info(request.clone());
        let result = self.negotiate_initialize(&request);
        if result.is_ok() {
            self.start_event_forwarder(context.peer);
        }
        std::future::ready(result)
    }

    fn on_initialized(
        &self,
        context: NotificationContext<RoleServer>,
    ) -> impl Future<Output = ()> + Send + '_ {
        self.start_event_forwarder(context.peer);
        std::future::ready(())
    }

    fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> impl Future<Output = Result<ListToolsResult, McpError>> + Send + '_ {
        std::future::ready(Ok(ListToolsResult::with_all_items(self.list_mcp_tools())))
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        if self.opts.expose_guide_tool && name == self.opts.guide_tool_name {
            return Some(self.guide_tool());
        }
        self.target
            .tools_for(self.opts.delivery)
            .into_iter()
            .find(|info| {
                info.name == name
                    && (!self.opts.filter_disallowed_in_mode || info.allowed_in_mode)
                    && (self.opts.include_hidden_tools || info.exposure != axo::Exposure::Hidden)
            })
            .map(|info| self.map_tool(info))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        let name = request.name.into_owned();
        if self.opts.expose_guide_tool && name == self.opts.guide_tool_name {
            let text = self.target.guidance(self.opts.guidance_options()).render();
            return Ok(CallToolResult::success(vec![ContentBlock::text(text)]).into());
        }

        let tool_info = self
            .target
            .tools_for(self.opts.delivery)
            .into_iter()
            .find(|info| info.name == name);

        let mut arguments = request.arguments.unwrap_or_default();
        if let Some(info) = &tool_info {
            coerce_stringified_args(&mut arguments, &info.parameters);
        }

        let call_id = self
            .opts
            .call_id_resolver
            .as_ref()
            .and_then(|resolver| resolver.resolve(&name, &arguments));

        let tool_cancel = context.ct.child_token();
        let cancel_on_drop = tool_cancel.clone().drop_guard();

        let progress_token = context.meta.get_progress_token().or_else(|| {
            request
                .meta
                .as_ref()
                .and_then(|meta| meta.get_progress_token())
        });
        let progress_guard = progress_token
            .filter(|_| !self.opts.progress_interval.is_zero())
            .map(|token| {
                spawn_progress_heartbeat(
                    context.peer.clone(),
                    token,
                    name.clone(),
                    self.opts.progress_interval,
                    tool_cancel.child_token(),
                )
            });

        let execution = self
            .target
            .execute_tool(call_id, name, arguments, tool_cancel)
            .await;

        drop(progress_guard);
        cancel_on_drop.disarm();

        match execution {
            Ok(output) => Ok(tool_output_to_call_result(output).into()),
            Err(error @ axo::Error::SessionClosed) => {
                Err(McpError::internal_error(error.to_string(), None))
            }
            Err(error) => {
                Ok(CallToolResult::error(vec![ContentBlock::text(error.to_string())]).into())
            }
        }
    }
}

fn spawn_progress_heartbeat(
    peer: Peer<RoleServer>,
    token: ProgressToken,
    tool_name: String,
    interval: Duration,
    cancel: CancellationToken,
) -> TaskGuard {
    let task_cancel = cancel.clone();
    let task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Skip the immediate initial tick so fast tools emit no progress noise.
        ticker.tick().await;
        let mut step: u64 = 0;
        loop {
            tokio::select! {
                () = task_cancel.cancelled() => break,
                _ = ticker.tick() => {
                    step += 1;
                    let param = ProgressNotificationParam::new(token.clone(), step as f64)
                        .with_message(format!("Running {tool_name}..."));
                    if peer.notify_progress(param).await.is_err() {
                        break;
                    }
                }
            }
        }
    });
    TaskGuard { cancel, task }
}

fn tool_output_to_call_result(output: ToolOutput) -> CallToolResult {
    let mut content: Vec<ContentBlock> = output
        .content
        .into_iter()
        .map(|block| match block {
            UserBlock::Text { text } => ContentBlock::text(text),
            UserBlock::Image { data, mime_type } => ContentBlock::image(data.as_ref(), mime_type),
        })
        .collect();
    if content.is_empty()
        && let Some(structured) = &output.structured_content
    {
        content.push(ContentBlock::text(structured.to_string()));
    }
    let mut result = if output.is_error {
        CallToolResult::error(content)
    } else {
        CallToolResult::success(content)
    };
    result.structured_content = output.structured_content;
    result
}

/// Defensively parses JSON-encoded strings into JSON objects or arrays when the tool's
/// parameter schema declares that field as an object or array (and not a string).
fn coerce_stringified_args(arguments: &mut JsonMap, root_schema: &Value) {
    coerce_args_with_root(arguments, root_schema, root_schema, 0);
}

fn coerce_args_with_root(arguments: &mut JsonMap, schema: &Value, root: &Value, depth: usize) {
    if depth >= MAX_SCHEMA_DEPTH {
        return;
    }
    let Some(schema) = resolve_schema(schema, root, depth) else {
        return;
    };
    if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
        for (key, value) in arguments.iter_mut() {
            if let Some(prop_schema) = properties.get(key) {
                coerce_value(value, prop_schema, root, depth);
            }
        }
    }
    if let Some(all_of) = schema.get("allOf").and_then(Value::as_array) {
        for subschema in all_of {
            coerce_args_with_root(arguments, subschema, root, depth + 1);
        }
    }
}

fn coerce_value(value: &mut Value, schema: &Value, root: &Value, depth: usize) {
    if depth >= MAX_SCHEMA_DEPTH {
        return;
    }
    let Some(schema) = resolve_schema(schema, root, depth) else {
        return;
    };

    if let Value::String(raw) = value {
        let allows_string = schema_allows_type(schema, root, "string", depth);
        if !allows_string {
            let allows_object = schema_allows_type(schema, root, "object", depth);
            let allows_array = schema_allows_type(schema, root, "array", depth);
            if (allows_object || allows_array)
                && let Ok(parsed) = serde_json::from_str::<Value>(raw)
            {
                let matches =
                    (allows_object && parsed.is_object()) || (allows_array && parsed.is_array());
                if matches {
                    *value = parsed;
                }
            }
        }
    }

    // Iterate ALL `allOf` subschemas (intersection); never iterate multiple `anyOf`/`oneOf`
    // branches so discriminated unions cannot corrupt valid JSON string fields.
    if let Some(all_of) = schema.get("allOf").and_then(Value::as_array) {
        for branch in all_of {
            coerce_value(value, branch, root, depth + 1);
        }
    }

    match value {
        Value::Object(map) => {
            if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
                for (key, child) in map.iter_mut() {
                    if let Some(prop_schema) = properties.get(key) {
                        coerce_value(child, prop_schema, root, depth + 1);
                    }
                }
            } else if let Some(branches) = union_branches(schema) {
                for branch in branches {
                    if schema_allows_type(branch, root, "object", depth + 1) {
                        coerce_value(value, branch, root, depth + 1);
                        break;
                    }
                }
            }
        }
        Value::Array(items) => {
            if let Some(item_schema) = schema.get("items") {
                for item in items.iter_mut() {
                    coerce_value(item, item_schema, root, depth + 1);
                }
            } else if let Some(branches) = union_branches(schema) {
                for branch in branches {
                    if schema_allows_type(branch, root, "array", depth + 1) {
                        coerce_value(value, branch, root, depth + 1);
                        break;
                    }
                }
            }
        }
        _ => {}
    }
}

fn resolve_schema<'a>(schema: &'a Value, root: &'a Value, depth: usize) -> Option<&'a Value> {
    if depth >= MAX_SCHEMA_DEPTH {
        return None;
    }
    if let Some(reference) = schema.get("$ref").and_then(Value::as_str)
        && let Some(pointer) = reference.strip_prefix('#')
        && let Some(target) = root.pointer(pointer)
    {
        return resolve_schema(target, root, depth + 1);
    }
    Some(schema)
}

fn union_branches(schema: &Value) -> Option<&[Value]> {
    schema
        .get("anyOf")
        .or_else(|| schema.get("oneOf"))
        .and_then(Value::as_array)
        .map(Vec::as_slice)
}

fn schema_allows_type(schema: &Value, root: &Value, expected: &str, depth: usize) -> bool {
    if depth >= MAX_SCHEMA_DEPTH {
        return false;
    }
    let Some(schema) = resolve_schema(schema, root, depth) else {
        return false;
    };
    if let Some(kind) = schema.get("type") {
        match kind {
            Value::String(name) => return name == expected,
            Value::Array(names) => return names.iter().any(|item| item.as_str() == Some(expected)),
            _ => {}
        }
    }
    if expected == "object" && schema.get("properties").is_some() {
        return true;
    }
    if expected == "array" && schema.get("items").is_some() {
        return true;
    }
    for key in ["allOf", "anyOf", "oneOf"] {
        if let Some(branches) = schema.get(key).and_then(Value::as_array)
            && branches
                .iter()
                .any(|branch| schema_allows_type(branch, root, expected, depth + 1))
        {
            return true;
        }
    }
    false
}
