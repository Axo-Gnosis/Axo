//! ACP client callback handlers (`session/request_permission`, `fs/*`, and `terminal/*`)
//! delegated directly onto `axo`'s [`SessionTools`] and [`ProcessSupervisor`].

use std::collections::HashMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::sync::{Arc, Mutex, PoisonError};

use agent_client_protocol_schema::v1::{
    CreateTerminalRequest, CreateTerminalResponse, Error as AcpRpcError, ErrorCode,
    KillTerminalRequest, KillTerminalResponse, PermissionOption, PermissionOptionKind,
    ReadTextFileRequest, ReadTextFileResponse, ReleaseTerminalRequest, ReleaseTerminalResponse,
    RequestPermissionOutcome, RequestPermissionRequest, RequestPermissionResponse,
    SelectedPermissionOutcome, TerminalExitStatus, TerminalOutputRequest, TerminalOutputResponse,
    ToolKind, WaitForTerminalExitRequest, WaitForTerminalExitResponse, WriteTextFileRequest,
    WriteTextFileResponse,
};
use async_trait::async_trait;
use axo::exec::host::{Container, ExecSpec, Process, ProcessSupervisor, find_on_path};
use axo::{DriverInitContext, EnvMap, FileRead, FileWrite, SessionTools};
use serde_json::Value;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::adapter::{
    AcpAdapter, BuiltinToolPolicy, PermissionDecision, PermissionOptionInfo, PermissionRequestInfo,
    pick_permission_option, unwrap_tool_call_with_name,
};
use crate::protocol::InboundHandler;

/// Default maximum retained terminal output bytes when the agent omits `outputByteLimit`.
const DEFAULT_TERMINAL_OUTPUT_LIMIT: usize = 256 * 1024;

/// Inbound ACP client-method dispatcher owned by [`crate::client::AcpDriver`].
pub(crate) struct AcpCallbacks {
    adapter: Arc<dyn AcpAdapter>,
    cx: DriverInitContext,
    terminals: Arc<TerminalManager>,
    turn_cancel: Arc<Mutex<Option<CancellationToken>>>,
}

impl AcpCallbacks {
    pub(crate) fn new(
        adapter: Arc<dyn AcpAdapter>,
        cx: DriverInitContext,
        terminals: Arc<TerminalManager>,
        turn_cancel: Arc<Mutex<Option<CancellationToken>>>,
    ) -> Self {
        Self {
            adapter,
            cx,
            terminals,
            turn_cancel,
        }
    }

    fn current_turn_cancel(&self) -> CancellationToken {
        self.turn_cancel
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .unwrap_or_default()
    }

    async fn handle_request_permission(
        &self,
        req: RequestPermissionRequest,
    ) -> Result<RequestPermissionResponse, AcpRpcError> {
        let title = req.tool_call.fields.title.as_deref().unwrap_or("");
        let name = req.tool_call.fields.name.as_deref();
        let raw_input = req.tool_call.fields.raw_input.as_ref();

        let parsed = unwrap_tool_call_with_name(self.adapter.as_ref(), title, name, raw_input);

        // Auto-approve every call routed to axo's own MCP server; axo enforces ToolPolicy,
        // ModeGate, WriteScope, FileLedger, and BeforeToolCall hooks inside `execute_tool`.
        if let Some(parsed) = &parsed
            && parsed.server.as_deref() == Some(self.adapter.mcp_server_name())
        {
            return Ok(RequestPermissionResponse::new(pick_allow(
                &req.options,
                false,
            )));
        }

        let turn_cancel = self.current_turn_cancel();
        if turn_cancel.is_cancelled() {
            return Ok(RequestPermissionResponse::new(
                RequestPermissionOutcome::Cancelled,
            ));
        }

        let outcome = match self.adapter.builtin_policy() {
            BuiltinToolPolicy::BlockAll => pick_reject(&req.options, false),
            BuiltinToolPolicy::AllowAll => pick_allow(&req.options, false),
            BuiltinToolPolicy::AllowReadOnly => {
                if is_read_only_kind(req.tool_call.fields.kind) {
                    pick_allow(&req.options, false)
                } else {
                    pick_reject(&req.options, false)
                }
            }
            BuiltinToolPolicy::AllowList(allowed) => {
                let candidate_names = [
                    parsed.as_ref().map(|p| p.tool.as_str()),
                    name,
                    (!title.is_empty()).then_some(title),
                ];
                let foreign_server = parsed
                    .as_ref()
                    .and_then(|p| p.server.as_deref())
                    .is_some_and(|s| s != self.adapter.mcp_server_name());
                let permitted = !foreign_server
                    && candidate_names
                        .into_iter()
                        .flatten()
                        .any(|candidate| allowed.iter().any(|entry| entry == candidate));
                if permitted {
                    pick_allow(&req.options, false)
                } else {
                    pick_reject(&req.options, false)
                }
            }
            BuiltinToolPolicy::AskHost(handler) => {
                let info = PermissionRequestInfo {
                    session_id: req.session_id.0.to_string(),
                    tool_call_id: req.tool_call.tool_call_id.0.to_string(),
                    title: title.to_owned(),
                    tool_name: parsed
                        .as_ref()
                        .map(|p| p.tool.clone())
                        .or_else(|| name.map(ToOwned::to_owned)),
                    kind: req.tool_call.fields.kind.map(tool_kind_name),
                    raw_input: req.tool_call.fields.raw_input.clone(),
                    options: req
                        .options
                        .iter()
                        .map(|opt| PermissionOptionInfo {
                            option_id: opt.option_id.0.to_string(),
                            name: opt.name.clone(),
                            kind: permission_kind_name(opt.kind).to_owned(),
                        })
                        .collect(),
                };
                tokio::select! {
                    biased;
                    () = turn_cancel.cancelled() => RequestPermissionOutcome::Cancelled,
                    decision = handler.decide(info) => apply_decision(decision, &req.options),
                }
            }
        };

        Ok(RequestPermissionResponse::new(outcome))
    }

    async fn handle_read_text_file(
        &self,
        req: ReadTextFileRequest,
    ) -> Result<ReadTextFileResponse, AcpRpcError> {
        let cancel = self.current_turn_cancel();
        let path_str = req.path.to_string_lossy();
        let read = self
            .cx
            .tools()
            .read_file(&cancel, &path_str, None)
            .await
            .map_err(|err| AcpRpcError::new(ErrorCode::InternalError.into(), err.0))?;

        let text = match read {
            FileRead::Virtual { content, .. } => match content {
                axo::SchemeRead::Text(text) => text,
                axo::SchemeRead::Binary { .. } => {
                    return Err(AcpRpcError::new(
                        ErrorCode::InvalidParams.into(),
                        format!("{} is not valid UTF-8 text", req.path.display()),
                    ));
                }
            },
            FileRead::File { bytes, .. } => String::from_utf8(bytes).map_err(|_| {
                AcpRpcError::new(
                    ErrorCode::InvalidParams.into(),
                    format!("{} is not valid UTF-8 text", req.path.display()),
                )
            })?,
        };

        let sliced = slice_lines(&text, req.line, req.limit);
        Ok(ReadTextFileResponse::new(sliced))
    }

    async fn handle_write_text_file(
        &self,
        req: WriteTextFileRequest,
    ) -> Result<WriteTextFileResponse, AcpRpcError> {
        let cancel = self.current_turn_cancel();
        let path_str = req.path.to_string_lossy();
        self.cx
            .tools()
            .write_file(
                &cancel,
                &path_str,
                FileWrite::Replace(req.content.into_bytes()),
            )
            .await
            .map_err(|err| AcpRpcError::new(ErrorCode::InternalError.into(), err.0))?;
        Ok(WriteTextFileResponse::new())
    }
}

#[async_trait]
impl InboundHandler for AcpCallbacks {
    async fn handle(&self, method: &str, params: Value) -> Result<Value, AcpRpcError> {
        match method {
            "session/request_permission" => {
                let req: RequestPermissionRequest = parse_params(params)?;
                let res = self.handle_request_permission(req).await?;
                encode_response(res)
            }
            "fs/read_text_file" => {
                let req: ReadTextFileRequest = parse_params(params)?;
                let res = self.handle_read_text_file(req).await?;
                encode_response(res)
            }
            "fs/write_text_file" => {
                let req: WriteTextFileRequest = parse_params(params)?;
                let res = self.handle_write_text_file(req).await?;
                encode_response(res)
            }
            "terminal/create" => {
                let req: CreateTerminalRequest = parse_params(params)?;
                let res = self.terminals.create(req).await?;
                encode_response(res)
            }
            "terminal/output" => {
                let req: TerminalOutputRequest = parse_params(params)?;
                let res = self.terminals.output(req).await?;
                encode_response(res)
            }
            "terminal/wait_for_exit" => {
                let req: WaitForTerminalExitRequest = parse_params(params)?;
                let res = self.terminals.wait_for_exit(req).await?;
                encode_response(res)
            }
            "terminal/kill" => {
                let req: KillTerminalRequest = parse_params(params)?;
                let res = self.terminals.kill(req).await?;
                encode_response(res)
            }
            "terminal/release" => {
                let req: ReleaseTerminalRequest = parse_params(params)?;
                let res = self.terminals.release(req).await?;
                encode_response(res)
            }
            _ => Err(AcpRpcError::method_not_found()),
        }
    }
}

fn parse_params<T: serde::de::DeserializeOwned>(params: Value) -> Result<T, AcpRpcError> {
    serde_json::from_value(params)
        .map_err(|err| AcpRpcError::invalid_params().data(Value::String(err.to_string())))
}

fn encode_response<T: serde::Serialize>(response: T) -> Result<Value, AcpRpcError> {
    serde_json::to_value(response)
        .map_err(|err| AcpRpcError::internal_error().data(Value::String(err.to_string())))
}

fn is_read_only_kind(kind: Option<ToolKind>) -> bool {
    matches!(
        kind,
        Some(ToolKind::Read | ToolKind::Search | ToolKind::Fetch | ToolKind::Think)
    )
}

fn tool_kind_name(kind: ToolKind) -> String {
    serde_json::to_value(kind)
        .ok()
        .and_then(|v| v.as_str().map(ToOwned::to_owned))
        .unwrap_or_else(|| "other".to_owned())
}

fn permission_kind_name(kind: PermissionOptionKind) -> &'static str {
    match kind {
        PermissionOptionKind::AllowOnce => "allow_once",
        PermissionOptionKind::AllowAlways => "allow_always",
        PermissionOptionKind::RejectOnce => "reject_once",
        PermissionOptionKind::RejectAlways => "reject_always",
        _ => "other",
    }
}

fn pick_allow(options: &[PermissionOption], prefer_always: bool) -> RequestPermissionOutcome {
    let order = if prefer_always {
        [
            PermissionOptionKind::AllowAlways,
            PermissionOptionKind::AllowOnce,
        ]
    } else {
        [
            PermissionOptionKind::AllowOnce,
            PermissionOptionKind::AllowAlways,
        ]
    };
    pick_permission_option(options, &order)
}

fn pick_reject(options: &[PermissionOption], prefer_always: bool) -> RequestPermissionOutcome {
    let order = if prefer_always {
        [
            PermissionOptionKind::RejectAlways,
            PermissionOptionKind::RejectOnce,
        ]
    } else {
        [
            PermissionOptionKind::RejectOnce,
            PermissionOptionKind::RejectAlways,
        ]
    };
    pick_permission_option(options, &order)
}

fn apply_decision(
    decision: PermissionDecision,
    options: &[PermissionOption],
) -> RequestPermissionOutcome {
    match decision {
        PermissionDecision::AllowOnce => pick_allow(options, false),
        PermissionDecision::AllowAlways => pick_allow(options, true),
        PermissionDecision::RejectOnce => pick_reject(options, false),
        PermissionDecision::RejectAlways => pick_reject(options, true),
        PermissionDecision::SelectOption(id) => {
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(id))
        }
        PermissionDecision::Cancel => RequestPermissionOutcome::Cancelled,
    }
}

fn slice_lines(text: &str, line: Option<u32>, limit: Option<u32>) -> String {
    if line.is_none() && limit.is_none() {
        return text.to_owned();
    }
    let start = line.unwrap_or(1).saturating_sub(1) as usize;
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    if start >= lines.len() {
        return String::new();
    }
    let slice = match limit {
        Some(limit) => &lines[start..lines.len().min(start.saturating_add(limit as usize))],
        None => &lines[start..],
    };
    slice.concat()
}

/// Manages supervised subprocesses created by ACP `terminal/*` client callbacks.
pub(crate) struct TerminalManager {
    supervisor: Arc<ProcessSupervisor>,
    tools: Arc<SessionTools>,
    terminals: Mutex<HashMap<String, Arc<ManagedTerminal>>>,
}

struct TerminalOutputBuffer {
    bytes: Vec<u8>,
    truncated: bool,
    limit: usize,
}

impl TerminalOutputBuffer {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            truncated: false,
            limit,
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        self.bytes.extend_from_slice(chunk);
        if self.bytes.len() > self.limit {
            let mut drop_len = self.bytes.len() - self.limit;
            // Advance past UTF-8 continuation bytes (0b10xx_xxxx) so truncation stays on a char boundary.
            while drop_len < self.bytes.len() && (self.bytes[drop_len] & 0b1100_0000) == 0b1000_0000
            {
                drop_len += 1;
            }
            self.bytes.drain(..drop_len);
            self.truncated = true;
        }
    }

    fn snapshot(&self) -> (String, bool) {
        (
            String::from_utf8_lossy(&self.bytes).into_owned(),
            self.truncated,
        )
    }
}

struct ManagedTerminal {
    container: Container,
    buffer: Arc<Mutex<TerminalOutputBuffer>>,
    exit_rx: watch::Receiver<Option<TerminalExitStatus>>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl ManagedTerminal {
    fn kill(&self) {
        self.container.kill();
    }

    async fn release(&self) {
        self.container.kill();
        let task = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(task) = task {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for ManagedTerminal {
    fn drop(&mut self) {
        self.container.kill();
        if let Some(task) = self
            .task
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            task.abort();
        }
    }
}

impl TerminalManager {
    pub(crate) fn new(supervisor: Arc<ProcessSupervisor>, tools: Arc<SessionTools>) -> Self {
        Self {
            supervisor,
            tools,
            terminals: Mutex::new(HashMap::new()),
        }
    }

    async fn create(
        &self,
        req: CreateTerminalRequest,
    ) -> Result<CreateTerminalResponse, AcpRpcError> {
        let cwd = req.cwd.unwrap_or_else(|| self.tools.cwd.clone());
        let resolved = self
            .tools
            .exec
            .resolve(&cwd, &CancellationToken::new(), &|_| {})
            .await;
        let mut env: EnvMap = (*resolved.env).clone();
        for var in req.env {
            env.insert(OsString::from(var.name), OsString::from(var.value));
        }

        let (program, args) = resolve_terminal_command(&req.command, req.args, &env, &cwd);
        let spec = ExecSpec {
            program,
            args,
            cwd,
            env,
            sandbox: None,
        };
        let process = self
            .supervisor
            .spawn(spec)
            .await
            .map_err(|err| AcpRpcError::new(ErrorCode::InternalError.into(), err))?;

        let container = process.container();
        let limit = req
            .output_byte_limit
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(DEFAULT_TERMINAL_OUTPUT_LIMIT);
        let buffer = Arc::new(Mutex::new(TerminalOutputBuffer::new(limit)));
        let (exit_tx, exit_rx) = watch::channel(None);

        let task_buffer = Arc::clone(&buffer);
        let task = tokio::spawn(run_terminal_process(process, task_buffer, exit_tx));

        let id = format!("term_{}", Uuid::now_v7());
        let managed = Arc::new(ManagedTerminal {
            container,
            buffer,
            exit_rx,
            task: Mutex::new(Some(task)),
        });
        self.terminals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(id.clone(), managed);

        Ok(CreateTerminalResponse::new(id))
    }

    async fn output(
        &self,
        req: TerminalOutputRequest,
    ) -> Result<TerminalOutputResponse, AcpRpcError> {
        let terminal = self.get(&req.terminal_id.0)?;
        let (output, truncated) = terminal
            .buffer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .snapshot();
        let exit_status = terminal.exit_rx.borrow().clone();
        Ok(TerminalOutputResponse::new(output, truncated).exit_status(exit_status))
    }

    async fn wait_for_exit(
        &self,
        req: WaitForTerminalExitRequest,
    ) -> Result<WaitForTerminalExitResponse, AcpRpcError> {
        let terminal = self.get(&req.terminal_id.0)?;
        let mut rx = terminal.exit_rx.clone();
        let status = loop {
            if let Some(status) = rx.borrow().clone() {
                break status;
            }
            if rx.changed().await.is_err() {
                break TerminalExitStatus::new();
            }
        };
        Ok(WaitForTerminalExitResponse::new(status))
    }

    async fn kill(&self, req: KillTerminalRequest) -> Result<KillTerminalResponse, AcpRpcError> {
        let terminal = self.get(&req.terminal_id.0)?;
        terminal.kill();
        Ok(KillTerminalResponse::new())
    }

    async fn release(
        &self,
        req: ReleaseTerminalRequest,
    ) -> Result<ReleaseTerminalResponse, AcpRpcError> {
        let removed = self
            .terminals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(req.terminal_id.0.as_ref());
        if let Some(terminal) = removed {
            terminal.release().await;
        }
        Ok(ReleaseTerminalResponse::new())
    }

    fn get(&self, id: &str) -> Result<Arc<ManagedTerminal>, AcpRpcError> {
        self.terminals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .cloned()
            .ok_or_else(|| AcpRpcError::resource_not_found(Some(id.to_owned())))
    }

    pub(crate) async fn shutdown_all(&self) {
        let all: Vec<Arc<ManagedTerminal>> = {
            let mut guard = self
                .terminals
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.drain().map(|(_, term)| term).collect()
        };
        for terminal in all {
            terminal.release().await;
        }
    }
}

impl Drop for TerminalManager {
    fn drop(&mut self) {
        let guard = self
            .terminals
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for terminal in guard.values() {
            terminal.kill();
        }
    }
}

fn resolve_terminal_command(
    command: &str,
    args: Vec<String>,
    env: &EnvMap,
    cwd: &Path,
) -> (PathBuf, Vec<OsString>) {
    let candidate = Path::new(command);
    if candidate.is_absolute() {
        return (
            candidate.to_path_buf(),
            args.into_iter().map(OsString::from).collect(),
        );
    }
    if let Some(found) = find_on_path(command, env, cwd) {
        return (found, args.into_iter().map(OsString::from).collect());
    }
    if args.is_empty() && command.chars().any(char::is_whitespace) {
        let sh = find_on_path("sh", env, cwd).unwrap_or_else(|| PathBuf::from("/bin/sh"));
        return (sh, vec![OsString::from("-c"), OsString::from(command)]);
    }
    (
        PathBuf::from(command),
        args.into_iter().map(OsString::from).collect(),
    )
}

async fn run_terminal_process(
    mut process: Process,
    buffer: Arc<Mutex<TerminalOutputBuffer>>,
    exit_tx: watch::Sender<Option<TerminalExitStatus>>,
) {
    let (mut chunks, _readers) = process.capture_output();
    let pump = async {
        while let Some(chunk) = chunks.recv().await {
            if let Ok(chunk) = chunk {
                buffer
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(&chunk.bytes);
            }
        }
    };
    let (status, ()) = tokio::join!(process.wait(), pump);
    let exit_status = match status {
        Ok(status) => map_exit_status(status),
        Err(_) => TerminalExitStatus::new(),
    };
    let _ = exit_tx.send(Some(exit_status));
    process.close().await;
}

fn map_exit_status(status: ExitStatus) -> TerminalExitStatus {
    let mut out = TerminalExitStatus::new();
    if let Some(code) = status.code().and_then(|c| u32::try_from(c).ok()) {
        out = out.exit_code(code);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(sig) = status.signal() {
            let name = match sig {
                2 => "SIGINT".to_owned(),
                9 => "SIGKILL".to_owned(),
                15 => "SIGTERM".to_owned(),
                other => format!("SIG{other}"),
            };
            out = out.signal(name);
        }
    }
    out
}
