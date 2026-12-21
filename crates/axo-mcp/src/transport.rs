//! Streamable HTTP and stdio/async-I/O transports for [`SessionMcpServer`].

use std::fmt;
use std::net::Ipv4Addr;
use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use rmcp::service::serve_server_with_ct;
use rmcp::transport::io::stdio_pipes;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::Error;
use crate::server::{McpServerOptions, McpSessionTarget, SessionMcpServer};

/// Builds a Streamable HTTP MCP [`axum::Router`] mounted at `/`.
///
/// Hosts (such as a remote HTTPS/OAuth/Tailscale server) can mount this with
/// `app.nest_service("/mcp", router(target, opts))` behind their own auth and
/// host/origin policy. `Host` allowlisting is left to the embedding host; use
/// [`serve_loopback`] for an authenticated loopback listener with DNS-rebinding
/// protection enabled.
pub fn router<T: McpSessionTarget + 'static>(target: Arc<T>, opts: McpServerOptions) -> Router {
    router_with_cancel(target, opts, CancellationToken::new())
}

/// Like [`router`], cancelling all active Streamable HTTP MCP sessions and SSE streams
/// when `cancel` is triggered.
pub fn router_with_cancel<T: McpSessionTarget + 'static>(
    target: Arc<T>,
    opts: McpServerOptions,
    cancel: CancellationToken,
) -> Router {
    let config = StreamableHttpServerConfig::default()
        .disable_allowed_hosts()
        .with_cancellation_token(cancel);
    build_http_router(target, opts, config)
}

fn build_http_router<T: McpSessionTarget + 'static>(
    target: Arc<T>,
    opts: McpServerOptions,
    config: StreamableHttpServerConfig,
) -> Router {
    let session_manager = Arc::new(LocalSessionManager::default());
    let service = StreamableHttpService::new(
        move || Ok(SessionMcpServer::new(Arc::clone(&target), opts.clone())),
        session_manager,
        config,
    );
    Router::new().route_service("/", service)
}

/// Running authenticated loopback Streamable HTTP MCP server bound to `127.0.0.1:0`.
pub struct LoopbackMcpServer {
    url: String,
    token: String,
    port: u16,
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl LoopbackMcpServer {
    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// Gracefully shuts down the listener and terminates active MCP sessions and SSE streams.
    pub async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl fmt::Debug for LoopbackMcpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoopbackMcpServer")
            .field("url", &self.url)
            .field("port", &self.port)
            .field("token", &"<redacted>")
            .finish()
    }
}

impl Drop for LoopbackMcpServer {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// Starts a loopback Streamable HTTP MCP server on `127.0.0.1:0` mounted at `/mcp`,
/// protected by a random 32-byte URL-safe bearer token (`Authorization: Bearer <token>`).
pub async fn serve_loopback<T: McpSessionTarget + 'static>(
    target: Arc<T>,
    opts: McpServerOptions,
) -> Result<LoopbackMcpServer, Error> {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let port = listener.local_addr()?.port();
    let raw: [u8; 32] = rand::random();
    let token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw);
    let url = format!("http://127.0.0.1:{port}/mcp");

    let cancel = CancellationToken::new();
    let config = StreamableHttpServerConfig::default()
        .enforce_origin_validation()
        .with_cancellation_token(cancel.clone());
    let mcp_router = build_http_router(target, opts, config);
    let expected: Arc<str> = Arc::from(token.as_str());
    let app = Router::new()
        .nest_service("/mcp", mcp_router)
        .layer(middleware::from_fn_with_state(expected, bearer_auth));

    let shutdown_cancel = cancel.clone();
    let task = tokio::spawn(async move {
        if let Err(error) = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                shutdown_cancel.cancelled().await;
            })
            .await
        {
            tracing::warn!(%error, "loopback MCP HTTP server exited with error");
        }
    });

    Ok(LoopbackMcpServer {
        url,
        token,
        port,
        cancel,
        task: Some(task),
    })
}

async fn bearer_auth(State(expected): State<Arc<str>>, req: Request, next: Next) -> Response {
    let mut headers = req.headers().get_all(header::AUTHORIZATION).iter();
    let authorized = match (headers.next(), headers.next()) {
        (Some(value), None) => value
            .to_str()
            .ok()
            .and_then(|raw| raw.split_once(' '))
            .is_some_and(|(scheme, provided)| {
                scheme.eq_ignore_ascii_case("bearer") && constant_time_eq(provided, &expected)
            }),
        _ => false,
    };
    if !authorized {
        return (
            StatusCode::UNAUTHORIZED,
            [(header::WWW_AUTHENTICATE, "Bearer")],
            "Unauthorized",
        )
            .into_response();
    }
    next.run(req).await
}

fn constant_time_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&a, &b) in left.iter().zip(right.iter()) {
        diff |= a ^ b;
    }
    diff == 0
}

/// Serves `target` over process stdio until EOF or peer disconnect.
pub async fn serve_stdio<T: McpSessionTarget + 'static>(
    target: Arc<T>,
    opts: McpServerOptions,
) -> Result<(), Error> {
    let (reader, writer) = stdio_pipes();
    serve_io(target, opts, reader, writer).await
}

/// Serves `target` over an arbitrary async byte stream pair (useful for stdio bridges
/// and deterministic in-memory duplex tests).
pub async fn serve_io<T, R, W>(
    target: Arc<T>,
    opts: McpServerOptions,
    read: R,
    write: W,
) -> Result<(), Error>
where
    T: McpSessionTarget + 'static,
    R: AsyncRead + Send + Unpin + 'static,
    W: AsyncWrite + Send + Unpin + 'static,
{
    serve_io_with_cancel(target, opts, read, write, CancellationToken::new()).await
}

/// Like [`serve_io`], cancelling the server when `cancel` is triggered.
pub async fn serve_io_with_cancel<T, R, W>(
    target: Arc<T>,
    opts: McpServerOptions,
    read: R,
    write: W,
    cancel: CancellationToken,
) -> Result<(), Error>
where
    T: McpSessionTarget + 'static,
    R: AsyncRead + Send + Unpin + 'static,
    W: AsyncWrite + Send + Unpin + 'static,
{
    let server = SessionMcpServer::new(target, opts);
    let running = serve_server_with_ct(server, (read, write), cancel)
        .await
        .map_err(Box::new)?;
    let _ = running.waiting().await?;
    Ok(())
}
