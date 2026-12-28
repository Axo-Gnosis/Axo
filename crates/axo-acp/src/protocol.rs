//! Newline-delimited JSON-RPC 2.0 stdio transport for ACP v1.
//!
//! Keeps 100% control over `ProcessSupervisor`-managed stdio pipes, `_meta` and top-level
//! vendor extension fields (such as `PromptResponse.usage`), concurrent inbound client
//! callbacks (`session/request_permission`, `fs/*`, `terminal/*`), per-session ordered
//! `session/update` routing with synchronization barriers, and clean stdin-EOF shutdown.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use agent_client_protocol_schema::v1::{
    CloseSessionRequest, CloseSessionResponse, Error as AcpRpcError, JsonRpcMessage, Notification,
    Request, RequestId, Response, SessionNotification,
};
use async_trait::async_trait;
use axo::exec::host::Process;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

use crate::Error;

const STDERR_TAIL_LIMIT: usize = 4096;

/// Default timeout for non-prompt ACP control RPCs (`initialize`, `session/new`, `session/resume`,
/// `session/load`, `session/fork`, `session/set_config_option`). Never applied to `session/prompt`.
pub const CONTROL_RPC_TIMEOUT: Duration = Duration::from_secs(30);

/// Inbound ACP notification or synchronization barrier delivered in strict FIFO order per session.
pub enum SessionStreamItem {
    Update(Box<SessionNotification>),
    Barrier(oneshot::Sender<()>),
}

/// Handles inbound JSON-RPC requests initiated by the ACP agent (such as
/// `session/request_permission`, `fs/*`, and `terminal/*`).
#[async_trait]
pub trait InboundHandler: Send + Sync + 'static {
    async fn handle(&self, method: &str, params: Value) -> Result<Value, AcpRpcError>;
}

type PendingMap = HashMap<RequestId, oneshot::Sender<Result<Value, Error>>>;

/// Synchronous pre-enqueue hook invoked on the reader loop before a `session/update`
/// notification enters a session's FIFO queue.
pub type OnNotificationHook = Arc<dyn Fn(&SessionNotification) + Send + Sync>;

struct SessionRoute {
    tx: mpsc::UnboundedSender<SessionStreamItem>,
    on_update: Option<OnNotificationHook>,
}

type SessionRouter = HashMap<String, SessionRoute>;

struct SharedState {
    next_id: AtomicI64,
    closed: AtomicBool,
    writer: Mutex<Option<mpsc::UnboundedSender<String>>>,
    pending: Mutex<PendingMap>,
    sessions: Mutex<SessionRouter>,
    stderr_tail: Mutex<VecDeque<u8>>,
}

impl SharedState {
    fn send_line(&self, line: String) -> Result<(), Error> {
        let guard = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(tx) = guard.as_ref() else {
            return Err(self.closed_error());
        };
        tx.send(line).map_err(|_| self.closed_error())
    }

    fn closed_error(&self) -> Error {
        let tail = self.stderr_snapshot();
        let detail = if tail.is_empty() {
            String::new()
        } else {
            format!(": {tail}")
        };
        Error::Closed { detail }
    }

    fn stderr_snapshot(&self) -> String {
        let guard = self
            .stderr_tail
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let bytes: Vec<u8> = guard.iter().copied().collect();
        String::from_utf8_lossy(&bytes).trim().to_owned()
    }

    fn mark_closed_and_fail_pending(&self) {
        self.closed.store(true, Ordering::Release);
        let pending = {
            let mut guard = self.pending.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for (_, tx) in pending {
            let _ = tx.send(Err(self.closed_error()));
        }
    }
}

/// Removes an in-flight RPC waiter if the caller's future is dropped or times out.
struct PendingGuard<'a> {
    shared: &'a SharedState,
    id: RequestId,
    active: bool,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.shared
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&self.id);
        }
    }
}

/// Active bidirectional JSON-RPC 2.0 connection to one ACP agent subprocess.
pub struct AcpConnection {
    shared: Arc<SharedState>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl AcpConnection {
    pub fn spawn<W, R, E>(
        stdin: W,
        stdout: R,
        stderr: Option<E>,
        handler: Arc<dyn InboundHandler>,
    ) -> Arc<Self>
    where
        W: AsyncWrite + Unpin + Send + 'static,
        R: AsyncRead + Unpin + Send + 'static,
        E: AsyncRead + Unpin + Send + 'static,
    {
        let (writer_tx, writer_rx) = mpsc::unbounded_channel::<String>();
        let shared = Arc::new(SharedState {
            next_id: AtomicI64::new(1),
            closed: AtomicBool::new(false),
            writer: Mutex::new(Some(writer_tx)),
            pending: Mutex::new(HashMap::new()),
            sessions: Mutex::new(HashMap::new()),
            stderr_tail: Mutex::new(VecDeque::new()),
        });

        let mut tasks = Vec::with_capacity(3);
        tasks.push(tokio::spawn(writer_loop(
            stdin,
            writer_rx,
            Arc::clone(&shared),
        )));
        tasks.push(tokio::spawn(reader_loop(
            stdout,
            Arc::clone(&shared),
            handler,
        )));
        if let Some(stderr) = stderr {
            tasks.push(tokio::spawn(stderr_loop(stderr, Arc::clone(&shared))));
        }

        Arc::new(Self {
            shared,
            tasks: Mutex::new(tasks),
        })
    }

    /// Whether the underlying transport has hit stdout EOF, a read error, or a write error.
    pub fn is_closed(&self) -> bool {
        self.shared.closed.load(Ordering::Acquire)
    }

    /// Registers a per-session FIFO channel for inbound `session/update` notifications,
    /// with an optional non-blocking pre-enqueue hook run immediately on the reader loop
    /// before notifications queue behind async disk commits.
    pub fn register_session(
        &self,
        session_id: String,
        on_update: Option<OnNotificationHook>,
    ) -> mpsc::UnboundedReceiver<SessionStreamItem> {
        let (tx, rx) = mpsc::unbounded_channel();
        self.shared
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(session_id, SessionRoute { tx, on_update });
        rx
    }

    /// Removes a session's notification receiver from the router.
    pub fn unregister_session(&self, session_id: &str) {
        self.shared
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(session_id);
    }

    /// Waits until every `session/update` received for `session_id` prior to this call has
    /// been processed by that session's consumer task.
    pub async fn barrier(&self, session_id: &str) {
        let rx = {
            let sessions = self
                .shared
                .sessions
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let Some(route) = sessions.get(session_id) else {
                return;
            };
            let (ack_tx, ack_rx) = oneshot::channel();
            if route.tx.send(SessionStreamItem::Barrier(ack_tx)).is_err() {
                return;
            }
            ack_rx
        };
        let _ = rx.await;
    }

    /// Sends a JSON-RPC request and returns the raw `result` JSON value (preserving fields
    /// omitted by strict schema structs, such as `PromptResponse.usage`).
    pub async fn request_raw<Req: Serialize>(
        &self,
        method: &str,
        params: &Req,
    ) -> Result<Value, Error> {
        let id = RequestId::Number(self.shared.next_id.fetch_add(1, Ordering::Relaxed));
        let msg = JsonRpcMessage::wrap(Request {
            id: id.clone(),
            method: Arc::from(method),
            params: Some(serde_json::to_value(params)?),
        });
        let line = serde_json::to_string(&msg)?;
        let (tx, rx) = oneshot::channel();
        {
            self.shared
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(id.clone(), tx);
        }
        let mut guard = PendingGuard {
            shared: &self.shared,
            id,
            active: true,
        };
        self.shared.send_line(line)?;
        let result = rx.await.unwrap_or_else(|_| Err(self.shared.closed_error()));
        guard.active = false;
        result
    }

    /// Sends a typed JSON-RPC request and deserializes its response.
    pub async fn request<Req, Res>(&self, method: &str, params: &Req) -> Result<Res, Error>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let raw = self.request_raw(method, params).await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Sends a JSON-RPC request bounded by `timeout` and an optional `cancel` token.
    pub async fn request_raw_with_timeout<Req: Serialize>(
        &self,
        method: &str,
        params: &Req,
        timeout: Duration,
        cancel: Option<&CancellationToken>,
    ) -> Result<Value, Error> {
        if cancel.is_some_and(CancellationToken::is_cancelled) {
            return Err(Error::Cancelled);
        }
        let fut = self.request_raw(method, params);
        match cancel {
            Some(token) => tokio::select! {
                biased;
                () = token.cancelled() => Err(Error::Cancelled),
                res = tokio::time::timeout(timeout, fut) => match res {
                    Ok(inner) => inner,
                    Err(_) => Err(Error::Timeout {
                        method: method.to_owned(),
                        secs: timeout.as_secs(),
                    }),
                },
            },
            None => match tokio::time::timeout(timeout, fut).await {
                Ok(inner) => inner,
                Err(_) => Err(Error::Timeout {
                    method: method.to_owned(),
                    secs: timeout.as_secs(),
                }),
            },
        }
    }

    /// Sends a typed JSON-RPC request bounded by `timeout` and an optional `cancel` token.
    pub async fn request_with_timeout<Req, Res>(
        &self,
        method: &str,
        params: &Req,
        timeout: Duration,
        cancel: Option<&CancellationToken>,
    ) -> Result<Res, Error>
    where
        Req: Serialize,
        Res: DeserializeOwned,
    {
        let raw = self
            .request_raw_with_timeout(method, params, timeout, cancel)
            .await?;
        Ok(serde_json::from_value(raw)?)
    }

    /// Sends a typed JSON-RPC notification (no response expected).
    pub fn notify<Notif: Serialize>(&self, method: &str, params: &Notif) -> Result<(), Error> {
        let msg = JsonRpcMessage::wrap(Notification {
            method: Arc::from(method),
            params: Some(serde_json::to_value(params)?),
        });
        let line = serde_json::to_string(&msg)?;
        self.shared.send_line(line)
    }

    /// Drops the stdin writer channel so the writer task flushes and closes the child's stdin
    /// pipe (EOF), signaling graceful shutdown before waiting for child exit.
    pub fn close_stdin(&self) {
        self.shared
            .writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
    }

    /// Stops all transport tasks and clears session channels.
    pub async fn shutdown(&self) {
        self.close_stdin();
        self.shared
            .sessions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        let tasks = {
            let mut guard = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
        self.shared.mark_closed_and_fail_pending();
    }
}

impl Drop for AcpConnection {
    fn drop(&mut self) {
        self.close_stdin();
        let tasks = {
            let mut guard = self.tasks.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut *guard)
        };
        for task in tasks {
            task.abort();
        }
    }
}

/// Sends a best-effort `session/close` RPC bounded by `timeout`.
pub async fn close_session(conn: &AcpConnection, session_id: &str, timeout: Duration) {
    let close_req = CloseSessionRequest::new(session_id.to_owned());
    let _ = tokio::time::timeout(
        timeout,
        conn.request::<_, CloseSessionResponse>("session/close", &close_req),
    )
    .await;
}

/// Closes stdin, waits up to `grace` for child exit (escalating to container terminate if
/// needed), closes process handles, and shuts down the connection tasks.
pub async fn shutdown_stdio_child(mut process: Process, conn: Arc<AcpConnection>, grace: Duration) {
    conn.close_stdin();
    if tokio::time::timeout(grace, process.wait()).await.is_err() {
        process.container().terminate().await;
    }
    process.close().await;
    conn.shutdown().await;
}

async fn writer_loop<W: AsyncWrite + Unpin>(
    mut stdin: W,
    mut rx: mpsc::UnboundedReceiver<String>,
    shared: Arc<SharedState>,
) {
    let mut write_failed = false;
    while let Some(line) = rx.recv().await {
        if stdin.write_all(line.as_bytes()).await.is_err()
            || stdin.write_all(b"\n").await.is_err()
            || stdin.flush().await.is_err()
        {
            write_failed = true;
            break;
        }
    }
    let _ = stdin.shutdown().await;
    // Fail pending RPCs ONLY on write/flush failure, NOT on normal close_stdin() EOF
    // so in-flight responses can still drain until stdout reaches EOF.
    if write_failed {
        shared.mark_closed_and_fail_pending();
    }
}

async fn reader_loop<R: AsyncRead + Unpin>(
    stdout: R,
    shared: Arc<SharedState>,
    handler: Arc<dyn InboundHandler>,
) {
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line).await {
            Ok(0) => break,
            Ok(_) => {}
            Err(err) => {
                debug!(%err, "ACP stdout read failed");
                break;
            }
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let value: Value = match serde_json::from_str(trimmed) {
            Ok(value) => value,
            Err(err) => {
                debug!(%err, line = trimmed, "ignoring non-JSON line from ACP stdout");
                continue;
            }
        };
        let Some(obj) = value.as_object() else {
            debug!(
                line = trimmed,
                "ignoring non-object JSON frame from ACP stdout"
            );
            continue;
        };
        handle_frame(obj, &shared, &handler);
    }
    shared.mark_closed_and_fail_pending();
}

fn parse_request_id(obj: &Map<String, Value>) -> Option<RequestId> {
    obj.get("id")
        .cloned()
        .map(serde_json::from_value)
        .transpose()
        .ok()
        .flatten()
}

fn handle_frame(
    obj: &Map<String, Value>,
    shared: &Arc<SharedState>,
    handler: &Arc<dyn InboundHandler>,
) {
    let has_id = obj.contains_key("id");
    let method = obj.get("method").and_then(Value::as_str);
    match (has_id, method) {
        (true, None) => handle_response(obj, shared),
        (true, Some(method)) => handle_inbound_request(obj, method, shared, handler),
        (false, Some(method)) => handle_notification(obj, method, shared),
        (false, None) => {
            debug!("ignoring malformed JSON-RPC frame missing both id and method");
        }
    }
}

fn handle_response(obj: &Map<String, Value>, shared: &SharedState) {
    let Some(id) = parse_request_id(obj) else {
        return;
    };
    let waiter = shared
        .pending
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(&id);
    let Some(waiter) = waiter else {
        debug!(%id, "received ACP response for unknown request id");
        return;
    };
    let outcome = if let Some(err_val) = obj.get("error") {
        match serde_json::from_value::<AcpRpcError>(err_val.clone()) {
            Ok(rpc_err) => Err(Error::Rpc {
                code: i32::from(rpc_err.code),
                message: rpc_err.message,
                data: rpc_err.data,
            }),
            Err(_) => Err(Error::Rpc {
                code: -32603,
                message: err_val.to_string(),
                data: Some(err_val.clone()),
            }),
        }
    } else {
        Ok(obj.get("result").cloned().unwrap_or(Value::Null))
    };
    let _ = waiter.send(outcome);
}

fn handle_inbound_request(
    obj: &Map<String, Value>,
    method: &str,
    shared: &Arc<SharedState>,
    handler: &Arc<dyn InboundHandler>,
) {
    let Some(id) = parse_request_id(obj) else {
        return;
    };
    let method = method.to_owned();
    let params = obj.get("params").cloned().unwrap_or(Value::Null);
    let shared = Arc::clone(shared);
    let handler = Arc::clone(handler);
    tokio::spawn(async move {
        let outcome = handler.handle(&method, params).await;
        let response = JsonRpcMessage::wrap(Response::new(id, outcome));
        match serde_json::to_string(&response) {
            Ok(encoded) => {
                if let Err(err) = shared.send_line(encoded) {
                    debug!(%err, method, "failed to send ACP callback response");
                }
            }
            Err(err) => {
                warn!(%err, method, "failed to serialize ACP callback response");
            }
        }
    });
}

fn handle_notification(obj: &Map<String, Value>, method: &str, shared: &SharedState) {
    if method != "session/update" {
        debug!(method, "ignoring unhandled ACP notification");
        return;
    }
    let Some(params) = obj.get("params").cloned() else {
        return;
    };
    match serde_json::from_value::<SessionNotification>(params) {
        Ok(notification) => {
            let session_id = notification.session_id.0.as_ref();
            let (tx, hook) = {
                let sessions = shared
                    .sessions
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                match sessions.get(session_id) {
                    Some(route) => (Some(route.tx.clone()), route.on_update.clone()),
                    None => (None, None),
                }
            };
            if let Some(hook) = hook {
                hook(&notification);
            }
            if let Some(tx) = tx {
                let _ = tx.send(SessionStreamItem::Update(Box::new(notification)));
            }
        }
        Err(err) => {
            debug!(%err, "failed to deserialize ACP session/update notification");
        }
    }
}

async fn stderr_loop<E: AsyncRead + Unpin>(mut stderr: E, shared: Arc<SharedState>) {
    let mut buf = [0u8; 4096];
    loop {
        match stderr.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let chunk = &buf[..n];
                let text = String::from_utf8_lossy(chunk);
                for line in text.lines() {
                    if !line.trim().is_empty() {
                        debug!(target: "axo_acp::stderr", "{line}");
                    }
                }
                let mut tail = shared
                    .stderr_tail
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                let keep = &chunk[n.saturating_sub(STDERR_TAIL_LIMIT)..];
                let overflow = (tail.len() + keep.len()).saturating_sub(STDERR_TAIL_LIMIT);
                if overflow > 0 {
                    tail.drain(..overflow);
                }
                tail.extend(keep.iter().copied());
            }
        }
    }
}
