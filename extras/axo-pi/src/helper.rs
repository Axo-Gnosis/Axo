//! The Bun helper process: spawn, handshake, restart, frame I/O and call routing.

use std::collections::HashMap;
use std::ffi::OsString;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axo::ProcessSupervisor;
use axo::exec::host::{ExecSpec, Process};
use axo_ai::{DeviceCode, Error, LoginInteraction, LoginPrompt, LoginSelect};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::HelperState;
use crate::wire::{AskProgress, AskUrl, Hello, Incoming, Opened, is_terminal};

/// The bundle's file name under `Options::dir`.
pub const BUNDLE: &str = "pi-helper.js";
/// pi's package manifest's file name, beside the bundle.
pub const BUNDLE_PACKAGE: &str = "package.json";
const MAX_FRAME: usize = 64 << 20;
const MAX_SOCKET_PATH: usize = 107;
const HANDSHAKE: Duration = Duration::from_secs(15);
const EXITED: &str = "pi helper exited";

/// What every helper start needs.
pub struct Config {
    pub bun: PathBuf,
    /// Absolute.
    pub dir: PathBuf,
    pub env: axo::EnvMap,
    /// The `open` call's arguments.
    pub open: Value,
}

/// The helper as a single restartable connection.
pub struct Helper {
    config: Config,
    supervisor: Arc<ProcessSupervisor>,
    /// The connection and its reader task, from the moment the helper is spawned; held across
    /// a start, so concurrent callers share one, and a dead entry is reaped before the next.
    slot: tokio::sync::Mutex<Option<(Arc<Connection>, JoinHandle<()>)>>,
    state: Arc<Mutex<HelperState>>,
    set_up: AtomicBool,
    /// Whether a connection has opened before: a later one reports a change, since pi's files
    /// went unwatched in between.
    opened: AtomicBool,
    changed: mpsc::UnboundedSender<()>,
    /// Fired by `shutdown` and on drop: no further starts, and every connection (whose
    /// `closed` is a child token) closes.
    stop: CancellationToken,
}

impl Helper {
    /// The helper, not started yet, and the receiver of its `changed` notifications.
    pub fn new(
        config: Config,
        supervisor: Arc<ProcessSupervisor>,
        set_up: bool,
    ) -> (Self, mpsc::UnboundedReceiver<()>) {
        let (changed, notifications) = mpsc::unbounded_channel();
        let helper = Self {
            config,
            supervisor,
            slot: tokio::sync::Mutex::new(None),
            state: Arc::new(Mutex::new(HelperState::Starting)),
            set_up: AtomicBool::new(set_up),
            opened: AtomicBool::new(false),
            changed,
            stop: CancellationToken::new(),
        };
        (helper, notifications)
    }

    /// Whether `shutdown` (or a drop) has stopped it for good.
    pub fn stopped(&self) -> bool {
        self.stop.is_cancelled()
    }

    pub fn state(&self) -> HelperState {
        if self.stopped() {
            return HelperState::Stopped;
        }
        self.state.lock().unwrap().clone()
    }

    pub fn set_up(&self) -> bool {
        self.set_up.load(Ordering::Relaxed)
    }

    pub fn set_set_up(&self, set_up: bool) {
        self.set_up.store(set_up, Ordering::Relaxed);
    }

    /// Runs call `name` to its `ok` value, answering its login requests through `interaction`.
    pub async fn call(
        &self,
        name: &str,
        args: Value,
        interaction: Option<&dyn LoginInteraction>,
    ) -> Result<Value, Error> {
        let mut call = self.start_call(name, args).await?;
        drive(&mut call, interaction).await
    }

    /// Starts call `name`, starting the helper first when it is down.
    pub async fn start_call(&self, name: &str, args: Value) -> Result<Call, Error> {
        self.connect().await?.start(name, args)
    }

    /// Closes the connection, kills the helper and waits for it; no call starts it again.
    pub async fn shutdown(&self) {
        self.stop.cancel();
        let mut slot = self.slot.lock().await;
        if let Some((_, reader)) = slot.as_mut() {
            let _ = reader.await;
        }
        *slot = None;
    }

    async fn connect(&self) -> Result<Arc<Connection>, Error> {
        let mut slot = self.slot.lock().await;
        if let Some((connection, reader)) = slot.as_mut() {
            if !connection.closed.is_cancelled() {
                return Ok(connection.clone());
            }
            // Awaited in place, so the handle stays in the slot if this future is dropped.
            let _ = reader.await;
            *slot = None;
        }
        if self.stop.is_cancelled() {
            return Err(shut_down());
        }
        *self.state.lock().unwrap() = HelperState::Starting;
        let connection = match self.spawn().await {
            Ok((connection, reader)) => slot.insert((connection, reader)).0.clone(),
            Err(error) => {
                *self.state.lock().unwrap() = HelperState::Failed(error.to_string());
                return Err(error);
            }
        };
        // Closes the connection unless `open` succeeds, also when this future is dropped.
        let unopened = connection.closed.clone().drop_guard();
        let opened = async {
            let mut call = connection.start("open", self.config.open.clone())?;
            let value = drive(&mut call, None).await?;
            Ok::<_, Error>(serde_json::from_value::<Opened>(value)?)
        };
        let opened = match opened.await {
            Ok(opened) => opened,
            Err(error) => {
                drop(unopened);
                *self.state.lock().unwrap() = HelperState::Failed(error.to_string());
                return Err(error);
            }
        };
        unopened.disarm();
        {
            // Checked under the state lock `serve` reads after closing the connection, so an
            // exit is never overwritten by `Running`.
            let mut state = self.state.lock().unwrap();
            if connection.closed.is_cancelled() {
                *state = HelperState::Failed(EXITED.into());
                return Err(exited());
            }
            *state = HelperState::Running;
        }
        self.set_set_up(opened.set_up);
        if self.opened.swap(true, Ordering::Relaxed) {
            let _ = self.changed.send(());
        }
        Ok(connection)
    }

    /// Starts the helper and completes its handshake; returns the connection and its reader.
    async fn spawn(&self) -> Result<(Arc<Connection>, JoinHandle<()>), Error> {
        let failed = |what: String| Error::Auth(format!("cannot start the pi helper: {what}"));
        let dir = tempfile::Builder::new()
            .prefix("run-")
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir_in(&self.config.dir)
            .map_err(|error| {
                failed(format!(
                    "cannot create a private directory in {}: {error}",
                    self.config.dir.display()
                ))
            })?;
        let socket = dir.path().join("s");
        if socket.as_os_str().len() > MAX_SOCKET_PATH {
            return Err(failed(format!(
                "socket path {} is longer than the Unix limit of {MAX_SOCKET_PATH} bytes; choose a shorter dir",
                socket.display()
            )));
        }
        let listener = UnixListener::bind(&socket)
            .map_err(|error| failed(format!("cannot bind {}: {error}", socket.display())))?;
        let nonce: String = rand::random::<[u8; 32]>()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        let mut env = self.config.env.clone();
        env.insert("AXO_PI_SOCKET".into(), socket.clone().into());
        env.insert("AXO_PI_NONCE".into(), nonce.clone().into());
        let spec = ExecSpec {
            program: self.config.bun.clone(),
            args: vec![OsString::from("run"), self.config.dir.join(BUNDLE).into()],
            cwd: self.config.dir.clone(),
            env,
            sandbox: None,
        };
        let mut process = tokio::select! {
            spawned = self.supervisor.spawn(spec) => spawned.map_err(failed)?,
            () = self.stop.cancelled() => return Err(shut_down()),
        };
        let (mut output, readers) = process.capture_output();
        let drain = tokio::spawn(async move {
            let _readers = readers;
            while let Some(chunk) = output.recv().await {
                if let Ok(chunk) = chunk {
                    let text = String::from_utf8_lossy(&chunk.bytes);
                    tracing::debug!(pipe = ?chunk.pipe, "pi helper: {}", text.trim_end());
                }
            }
        });

        let handshake = async {
            let (mut stream, _) = listener
                .accept()
                .await
                .map_err(|error| format!("accept failed: {error}"))?;
            let hello = read_frame(&mut stream)
                .await?
                .ok_or_else(|| "closed before its hello".to_owned())?;
            let hello: Hello =
                serde_json::from_value(hello).map_err(|error| format!("bad hello: {error}"))?;
            if !same(&hello.hello, &nonce) {
                return Err("wrong nonce".to_owned());
            }
            tracing::debug!("pi helper connected, pi {}", hello.pi);
            Ok(stream)
        };
        let outcome = tokio::select! {
            outcome = tokio::time::timeout(HANDSHAKE, handshake) => match outcome {
                Ok(Ok(stream)) => Ok(stream),
                Ok(Err(error)) => Err(failed(format!("handshake failed: {error}"))),
                Err(_) => Err(failed(format!("no handshake within {} s", HANDSHAKE.as_secs()))),
            },
            status = process.wait() => Err(failed(match status {
                Ok(status) => format!("it exited during start-up ({status})"),
                Err(error) => format!("it failed during start-up: {error}"),
            })),
            () = self.stop.cancelled() => Err(shut_down()),
        };
        drop(listener);
        drop(dir);
        let stream = match outcome {
            Ok(stream) => stream,
            Err(error) => {
                reap(process, drain).await;
                return Err(error);
            }
        };

        let (read, mut write) = stream.into_split();
        let (out, mut frames) = mpsc::unbounded_channel::<Vec<u8>>();
        let connection = Arc::new(Connection {
            out,
            calls: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
            closed: self.stop.child_token(),
        });
        let closed = connection.closed.clone();
        tokio::spawn(async move {
            loop {
                let frame = tokio::select! {
                    frame = frames.recv() => frame,
                    () = closed.cancelled() => None,
                };
                let Some(frame) = frame else { break };
                if write.write_all(&frame).await.is_err() {
                    closed.cancel();
                    break;
                }
            }
        });
        let reader = tokio::spawn(serve(
            connection.clone(),
            read,
            process,
            drain,
            self.state.clone(),
            self.changed.clone(),
        ));
        Ok((connection, reader))
    }
}

impl Drop for Helper {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Reads the helper's frames until the socket closes, the process exits, or the connection
/// is closed; then fails every pending call and kills the helper.
async fn serve(
    connection: Arc<Connection>,
    mut read: tokio::net::unix::OwnedReadHalf,
    mut process: Process,
    drain: JoinHandle<()>,
    state: Arc<Mutex<HelperState>>,
    changed: mpsc::UnboundedSender<()>,
) {
    loop {
        tokio::select! {
            frame = read_frame(&mut read) => match frame {
                Ok(Some(frame)) => connection.route(frame, &changed),
                Ok(None) => break,
                Err(error) => {
                    tracing::warn!("pi helper connection: {error}");
                    break;
                }
            },
            status = process.wait() => {
                tracing::debug!("pi helper exited: {status:?}");
                break;
            }
            () = connection.closed.cancelled() => break,
        }
    }
    connection.closed.cancel();
    connection.calls.lock().unwrap().clear();
    // A helper that never opened is reported by `connect`, with its more specific error.
    {
        let mut state = state.lock().unwrap();
        if *state == HelperState::Running {
            *state = HelperState::Failed(EXITED.into());
        }
    }
    reap(process, drain).await;
}

async fn reap(process: Process, drain: JoinHandle<()>) {
    process.container().kill();
    process.close().await;
    drain.abort();
}

/// One helper connection.
pub struct Connection {
    out: mpsc::UnboundedSender<Vec<u8>>,
    /// Each call in flight, by id.
    calls: Mutex<HashMap<u64, mpsc::UnboundedSender<Routed>>>,
    next: AtomicU64,
    /// A child of the helper's `stop`.
    closed: CancellationToken,
}

/// What reaches one call.
pub enum Routed {
    Done(Result<Value, String>),
    Event(Value),
    Ask { ask: u64, ui: String, args: Value },
    Withdraw(u64),
}

impl Connection {
    fn start(self: &Arc<Self>, name: &str, args: Value) -> Result<Call, Error> {
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        let frame = encode(&json!({ "id": id, "call": name, "args": args }))?;
        let (tx, rx) = mpsc::unbounded_channel();
        {
            let mut calls = self.calls.lock().unwrap();
            // Checked under the lock `serve` clears the calls under, so no route outlives
            // the connection.
            if self.closed.is_cancelled() {
                return Err(exited());
            }
            calls.insert(id, tx);
        }
        let _ = self.out.send(frame);
        Ok(Call {
            id,
            connection: self.clone(),
            rx,
        })
    }

    fn send(&self, frame: &Value) {
        match encode(frame) {
            Ok(frame) => {
                let _ = self.out.send(frame);
            }
            Err(error) => tracing::warn!("pi helper frame not sent: {error}"),
        }
    }

    fn route(&self, frame: Value, changed: &mpsc::UnboundedSender<()>) {
        let Some(incoming) = Incoming::parse(frame) else {
            tracing::warn!("pi helper sent a frame outside the protocol");
            return;
        };
        let mut calls = self.calls.lock().unwrap();
        let (call, routed, finished) = match incoming {
            Incoming::Ok { id, value } => (id, Routed::Done(Ok(value)), true),
            Incoming::Error { id, message } => (id, Routed::Done(Err(message)), true),
            Incoming::Event { id, event } => {
                let finished = is_terminal(&event);
                (id, Routed::Event(event), finished)
            }
            Incoming::Ask {
                ask,
                call,
                ui,
                args,
            } => (call, Routed::Ask { ask, ui, args }, false),
            Incoming::Withdraw { call, ask } => (call, Routed::Withdraw(ask), false),
            Incoming::Changed => {
                let _ = changed.send(());
                return;
            }
        };
        // A frame for a call that has ended, or was dropped, has no route and is dropped.
        let sender = if finished {
            calls.remove(&call)
        } else {
            calls.get(&call).cloned()
        };
        if let Some(sender) = sender {
            let _ = sender.send(routed);
        }
    }

    /// Removes call `call`'s route; whether it was still routed, that is, not yet finished.
    fn forget(&self, call: u64) -> bool {
        self.calls.lock().unwrap().remove(&call).is_some()
    }
}

/// One call in flight. Dropping it before it finished cancels it in the helper.
pub struct Call {
    id: u64,
    connection: Arc<Connection>,
    rx: mpsc::UnboundedReceiver<Routed>,
}

impl Call {
    /// The call's next frame; `None` once the helper is lost.
    pub async fn next(&mut self) -> Option<Routed> {
        self.rx.recv().await
    }

    /// Replies to ask `ask`.
    pub fn answer(&self, ask: u64, result: Result<Value, Error>) {
        self.connection.send(&answer_frame(ask, result));
    }
}

impl Drop for Call {
    fn drop(&mut self) {
        if self.connection.forget(self.id) {
            self.connection.send(&json!({ "cancel": self.id }));
        }
    }
}

/// The error for a call whose helper went away.
pub fn exited() -> Error {
    Error::Auth(EXITED.into())
}

/// The error for a call after `shutdown`.
pub fn shut_down() -> Error {
    Error::Auth("pi is shut down".into())
}

/// Runs `call` to its `ok` value. Each login request runs as its own future, dropped when the
/// helper withdraws it.
async fn drive(
    call: &mut Call,
    interaction: Option<&dyn LoginInteraction>,
) -> Result<Value, Error> {
    let mut asks = FuturesUnordered::new();
    let mut open: HashMap<u64, CancellationToken> = HashMap::new();
    loop {
        tokio::select! {
            routed = call.next() => match routed {
                None => return Err(exited()),
                Some(Routed::Done(result)) => return result.map_err(Error::Auth),
                Some(Routed::Event(_)) => {}
                Some(Routed::Ask { ask, ui, args }) => {
                    let withdrawn = CancellationToken::new();
                    open.insert(ask, withdrawn.clone());
                    asks.push(async move {
                        let answer = async {
                            match interaction {
                                Some(interaction) => answer(interaction, &ui, args).await,
                                None => Err(Error::Auth("this call takes no sign-in input".into())),
                            }
                        };
                        tokio::select! {
                            result = answer => Some((ask, result)),
                            () = withdrawn.cancelled() => None,
                        }
                    });
                }
                Some(Routed::Withdraw(ask)) => {
                    if let Some(withdrawn) = open.remove(&ask) {
                        withdrawn.cancel();
                    }
                }
            },
            Some(answered) = asks.next(), if !asks.is_empty() => {
                if let Some((ask, result)) = answered {
                    open.remove(&ask);
                    call.answer(ask, result);
                }
            }
        }
    }
}

/// Puts one login request to the host UI.
async fn answer(interaction: &dyn LoginInteraction, ui: &str, args: Value) -> Result<Value, Error> {
    match ui {
        "openUrl" => {
            let args: AskUrl = serde_json::from_value(args)?;
            interaction
                .open_url(&args.url, args.instructions.as_deref())
                .await;
            Ok(Value::Null)
        }
        "deviceCode" => {
            let code: DeviceCode = serde_json::from_value(args)?;
            interaction.device_code(&code).await;
            Ok(Value::Null)
        }
        "progress" => {
            let args: AskProgress = serde_json::from_value(args)?;
            interaction.progress(&args.message).await;
            Ok(Value::Null)
        }
        "prompt" => {
            let prompt: LoginPrompt = serde_json::from_value(args)?;
            interaction.prompt(&prompt).await.map(Value::String)
        }
        "select" => {
            let select: LoginSelect = serde_json::from_value(args)?;
            interaction.select(&select).await.map(Value::String)
        }
        other => Err(Error::Auth(format!("unknown sign-in request: {other}"))),
    }
}

fn answer_frame(ask: u64, result: Result<Value, Error>) -> Value {
    match result {
        Ok(value) => json!({ "answer": ask, "ok": value }),
        Err(error) => {
            let code = match error {
                Error::InputUnavailable => "input_unavailable",
                _ => "failed",
            };
            json!({ "answer": ask, "error": { "code": code, "message": error.to_string() } })
        }
    }
}

/// One frame: a 4-byte big-endian length, then that many bytes of JSON.
fn encode(value: &Value) -> Result<Vec<u8>, Error> {
    let body = serde_json::to_vec(value)?;
    if body.len() > MAX_FRAME {
        return Err(Error::Auth("pi helper frame exceeds 64 MiB".into()));
    }
    let mut frame = Vec::with_capacity(4 + body.len());
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Reads one frame, checking the length before allocating. `Ok(None)` is a clean EOF at a
/// frame boundary.
async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<Option<Value>, String> {
    let mut len = [0u8; 4];
    match reader.read(&mut len[..1]).await {
        Ok(0) => return Ok(None),
        Ok(_) => {}
        Err(error) => return Err(format!("read failed: {error}")),
    }
    reader
        .read_exact(&mut len[1..])
        .await
        .map_err(|_| "truncated frame".to_owned())?;
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_FRAME {
        return Err("frame exceeds 64 MiB".into());
    }
    let mut body = vec![0u8; len];
    reader
        .read_exact(&mut body)
        .await
        .map_err(|_| "truncated frame".to_owned())?;
    match serde_json::from_slice(&body) {
        Ok(value @ Value::Object(_)) => Ok(Some(value)),
        Ok(_) => Err("frame is not an object".into()),
        Err(_) => Err("frame is not UTF-8 JSON".into()),
    }
}

/// Compares nonces without an early exit on the first differing byte.
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len()
        && a.bytes()
            .zip(b.bytes())
            .fold(0u8, |acc, (x, y)| acc | (x ^ y))
            == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frames_round_trip_and_oversized_lengths_are_refused() {
        let value = json!({ "id": 7, "ok": { "setUp": true } });
        let mut bytes = encode(&value).unwrap();
        bytes.extend(encode(&json!({ "changed": true })).unwrap());
        let mut reader = bytes.as_slice();
        assert_eq!(read_frame(&mut reader).await.unwrap(), Some(value));
        assert_eq!(
            read_frame(&mut reader).await.unwrap(),
            Some(json!({ "changed": true }))
        );
        assert_eq!(read_frame(&mut reader).await.unwrap(), None);

        let mut oversized = ((MAX_FRAME + 1) as u32).to_be_bytes().to_vec();
        oversized.extend_from_slice(b"{}");
        assert!(read_frame(&mut oversized.as_slice()).await.is_err());
        let mut truncated = encode(&json!({})).unwrap();
        truncated.pop();
        assert!(read_frame(&mut truncated.as_slice()).await.is_err());
    }

    #[test]
    fn nonces_compare_whole() {
        assert!(same("abcd", "abcd"));
        assert!(!same("abcd", "abce"));
        assert!(!same("abc", "abcd"));
    }
}
