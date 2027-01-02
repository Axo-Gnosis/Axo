//! SSRF-safe Streamable HTTP MCP transport with protocol negotiation and legacy fallback.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axo::EnvMap;
use futures::stream::BoxStream;
use indexmap::IndexMap;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::{HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use rmcp::model::{ClientJsonRpcMessage, ProtocolVersion};
use rmcp::service::{
    ClientInitializeError, ClientLifecycleMode, RoleClient, RunningService,
    serve_client_with_lifecycle_and_ct,
};
use rmcp::transport::auth::AuthError;
use rmcp::transport::streamable_http_client::{
    SseError, StreamableHttpClient, StreamableHttpClientTransport,
    StreamableHttpClientTransportConfig, StreamableHttpError, StreamableHttpPostResponse,
    StreamableHttpResponseLimits,
};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;

use crate::Error;

use super::auth::OAuthBearerProvider;
use super::config::{DEFAULT_CONNECT_TIMEOUT_SECS, McpProtocolMode, expand_env_vars, hex_prefix};
use super::pool::McpClientHandler;

/// Maximum redirects followed for same-origin redirects.
const MAX_SAME_ORIGIN_REDIRECTS: usize = 5;

/// SSRF classification for an IP address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IpClass {
    /// Globally routable public address.
    Public,
    /// RFC1918, CGNAT (`100.64.0.0/10`), or IPv6 ULA (`fc00::/7`).
    Private,
    /// Loopback (`127.0.0.0/8`, `::1`, or embedded loopback IPv4).
    Loopback,
    /// Always blocked even when `allow_private_http` is true (link-local/metadata,
    /// unspecified, `0.0.0.0/8`, multicast, documentation, reserved, Teredo, etc.).
    Blocked,
}

/// Returns true when `host` is an explicit loopback hostname or IP literal.
pub(crate) fn is_explicit_loopback_host(host: &str) -> bool {
    let trimmed = host.trim_matches(['[', ']']);
    trimmed.eq_ignore_ascii_case("localhost") || trimmed == "127.0.0.1" || trimmed == "::1"
}

/// Classifies an IP address for SSRF enforcement, unwrapping embedded IPv4 addresses.
pub(crate) fn classify_ip(ip: IpAddr) -> IpClass {
    match ip {
        IpAddr::V4(v4) => classify_v4(v4),
        IpAddr::V6(v6) => classify_v6(v6),
    }
}

fn classify_v4(v4: Ipv4Addr) -> IpClass {
    let o = v4.octets();
    if v4.is_loopback() {
        return IpClass::Loopback;
    }
    if v4.is_unspecified()
        || o[0] == 0
        || v4.is_link_local()
        || v4.is_broadcast()
        || v4.is_documentation()
        || v4.is_multicast()
        // 192.0.0.0/24 (IETF protocol assignments), 198.18.0.0/15 (benchmarking), 240.0.0.0/4 (reserved)
        || (o[0] == 192 && o[1] == 0 && o[2] == 0)
        || (o[0] == 198 && (o[1] == 18 || o[1] == 19))
        || o[0] >= 240
    {
        return IpClass::Blocked;
    }
    // RFC1918 private and 100.64.0.0/10 (CGNAT)
    if v4.is_private() || (o[0] == 100 && (o[1] & 0b1100_0000) == 64) {
        return IpClass::Private;
    }
    IpClass::Public
}

fn extract_embedded_v4(v6: Ipv6Addr) -> Option<Ipv4Addr> {
    // IPv4-mapped: ::ffff:a.b.c.d
    if let Some(mapped) = v6.to_ipv4_mapped() {
        return Some(mapped);
    }
    let segs = v6.segments();
    // IPv4-compatible: ::a.b.c.d (excluding :: and ::1)
    if segs[..6] == [0; 6] && !v6.is_unspecified() && !v6.is_loopback() {
        return Some(Ipv4Addr::from([
            (segs[6] >> 8) as u8,
            segs[6] as u8,
            (segs[7] >> 8) as u8,
            segs[7] as u8,
        ]));
    }
    // NAT64 well-known prefix: 64:ff9b::/96
    if segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2..6] == [0; 4] {
        return Some(Ipv4Addr::from([
            (segs[6] >> 8) as u8,
            segs[6] as u8,
            (segs[7] >> 8) as u8,
            segs[7] as u8,
        ]));
    }
    // 6to4: 2002::/16 (embeds IPv4 in segments 1 and 2)
    if segs[0] == 0x2002 {
        return Some(Ipv4Addr::from([
            (segs[1] >> 8) as u8,
            segs[1] as u8,
            (segs[2] >> 8) as u8,
            segs[2] as u8,
        ]));
    }
    None
}

fn classify_v6(v6: Ipv6Addr) -> IpClass {
    if v6.is_loopback() {
        return IpClass::Loopback;
    }
    if let Some(embedded) = extract_embedded_v4(v6) {
        return classify_v4(embedded);
    }
    let segs = v6.segments();
    if v6.is_unspecified()
        || v6.is_multicast()
        // fe80::/10 (link-local), fec0::/10 (deprecated site-local)
        || (segs[0] & 0xffc0) == 0xfe80
        || (segs[0] & 0xffc0) == 0xfec0
        // 64:ff9b:1::/48 (NAT64 local-use)
        || (segs[0] == 0x0064 && segs[1] == 0xff9b && segs[2] == 0x0001)
        // 2001:db8::/32 (documentation), 2001:0000::/32 (Teredo)
        || (segs[0] == 0x2001 && segs[1] == 0x0db8)
        || (segs[0] == 0x2001 && segs[1] == 0x0000)
    {
        return IpClass::Blocked;
    }
    // fc00::/7 (ULA)
    if (segs[0] & 0xfe00) == 0xfc00 {
        return IpClass::Private;
    }
    IpClass::Public
}

fn is_ip_allowed(ip: IpAddr, explicit_loopback: bool, allow_private_http: bool) -> bool {
    match classify_ip(ip) {
        IpClass::Public => true,
        IpClass::Private => allow_private_http,
        IpClass::Loopback => explicit_loopback,
        IpClass::Blocked => false,
    }
}

/// Validates an MCP HTTP URL against SSRF and scheme rules before any socket opens.
pub(crate) fn validate_mcp_http_url(
    raw: &str,
    allow_private_http: bool,
) -> Result<url::Url, Error> {
    let parsed = url::Url::parse(raw)
        .map_err(|err| Error::Config(format!("invalid MCP HTTP URL '{raw}': {err}")))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| Error::Config(format!("MCP HTTP URL '{raw}' missing host")))?;
    let is_loopback = is_explicit_loopback_host(host);
    match parsed.scheme() {
        "https" => {}
        "http" if is_loopback || allow_private_http => {}
        other => {
            return Err(Error::Config(format!(
                "MCP HTTP URL '{raw}' uses disallowed scheme '{other}' (HTTPS required except for explicit loopback)"
            )));
        }
    }
    if !is_loopback
        && let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>()
        && !is_ip_allowed(ip, false, allow_private_http)
    {
        return Err(Error::Transport(format!(
            "blocked MCP HTTP connection to disallowed IP address '{ip}'"
        )));
    }
    Ok(parsed)
}

/// DNS resolver that rejects blocked IPs and DNS-rebound loopback even when
/// `allow_private_http` is enabled, and rejects private IPs unless allowed.
#[derive(Debug, Clone)]
pub(crate) struct SsrfSafeResolver {
    allow_private_http: Arc<AtomicBool>,
}

impl SsrfSafeResolver {
    pub(crate) fn new(allow_private_http: Arc<AtomicBool>) -> Self {
        Self { allow_private_http }
    }
}

impl Resolve for SsrfSafeResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let allow_private = self.allow_private_http.load(Ordering::Acquire);
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let explicit_loopback = is_explicit_loopback_host(&host);
            let addrs = tokio::net::lookup_host((host.as_str(), 0)).await?;
            let mut filtered: Vec<SocketAddr> = Vec::new();
            for addr in addrs {
                let ip = addr.ip();
                if explicit_loopback {
                    if classify_ip(ip) == IpClass::Loopback {
                        filtered.push(addr);
                    }
                    continue;
                }
                if !is_ip_allowed(ip, false, allow_private) {
                    return Err(Box::new(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        format!("SSRF guard blocked resolution of '{host}' to disallowed IP {ip}"),
                    ))
                        as Box<dyn std::error::Error + Send + Sync>);
                }
                filtered.push(addr);
            }
            if filtered.is_empty() {
                return Err(Box::new(std::io::Error::new(
                    std::io::ErrorKind::AddrNotAvailable,
                    format!("no permitted IP addresses resolved for '{host}'"),
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }
            let iter: Addrs = Box::new(filtered.into_iter());
            Ok(iter)
        })
    }
}

/// Builds a dedicated `reqwest::Client` with connect timeouts, SSRF DNS filtering, and
/// same-origin redirect enforcement (preventing custom headers/tokens from leaking cross-origin).
pub(crate) fn build_safe_http_client(
    allow_private_http: Arc<AtomicBool>,
    connect_timeout: Duration,
) -> Result<reqwest::Client, Error> {
    let redirect = Policy::custom(|attempt| {
        if attempt.previous().len() >= MAX_SAME_ORIGIN_REDIRECTS {
            return attempt.error("too many redirects");
        }
        let Some(orig) = attempt.previous().first() else {
            return attempt.stop();
        };
        if orig.origin() == attempt.url().origin() {
            attempt.follow()
        } else {
            attempt.stop()
        }
    });

    reqwest::Client::builder()
        .connect_timeout(connect_timeout)
        .dns_resolver(Arc::new(SsrfSafeResolver::new(allow_private_http)))
        .redirect(redirect)
        .build()
        .map_err(|err| Error::Transport(format!("failed to construct HTTP client: {err}")))
}

/// `StreamableHttpClient` wrapper around our SSRF-safe `reqwest::Client` that supports
/// optional dynamic bearer auth (OAuth 2.1).
#[derive(Clone)]
pub(crate) struct AxoStreamableHttpClient {
    client: reqwest::Client,
    dynamic_auth: Option<Arc<OAuthBearerProvider>>,
}

impl AxoStreamableHttpClient {
    pub(crate) fn new(
        client: reqwest::Client,
        dynamic_auth: Option<Arc<OAuthBearerProvider>>,
    ) -> Self {
        Self {
            client,
            dynamic_auth,
        }
    }

    async fn resolve_auth(
        &self,
        static_auth: Option<String>,
        custom_headers: &HashMap<HeaderName, HeaderValue>,
    ) -> Result<Option<String>, StreamableHttpError<reqwest::Error>> {
        if custom_headers.contains_key(&reqwest::header::AUTHORIZATION) {
            return Ok(None);
        }
        if let Some(provider) = &self.dynamic_auth
            && let Some(token) = provider
                .bearer_token()
                .await
                .map_err(StreamableHttpError::Auth)?
        {
            return Ok(Some(token));
        }
        Ok(static_auth)
    }
}

impl StreamableHttpClient for AxoStreamableHttpClient {
    type Error = reqwest::Error;

    async fn post_message(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let auth = self.resolve_auth(auth_header, &custom_headers).await?;
        self.client
            .post_message(uri, message, session_id, auth, custom_headers)
            .await
    }

    async fn post_message_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let auth = self.resolve_auth(auth_header, &custom_headers).await?;
        self.client
            .post_message_with_max_sse_event_size(
                uri,
                message,
                session_id,
                auth,
                custom_headers,
                max_sse_event_size,
            )
            .await
    }

    async fn post_message_with_response_limits(
        &self,
        uri: Arc<str>,
        message: ClientJsonRpcMessage,
        session_id: Option<Arc<str>>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        limits: StreamableHttpResponseLimits,
    ) -> Result<StreamableHttpPostResponse, StreamableHttpError<Self::Error>> {
        let auth = self.resolve_auth(auth_header, &custom_headers).await?;
        self.client
            .post_message_with_response_limits(
                uri,
                message,
                session_id,
                auth,
                custom_headers,
                limits,
            )
            .await
    }

    async fn delete_session(
        &self,
        uri: Arc<str>,
        session_id: Arc<str>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<(), StreamableHttpError<Self::Error>> {
        let auth = self.resolve_auth(auth_header, &custom_headers).await?;
        self.client
            .delete_session(uri, session_id, auth, custom_headers)
            .await
    }

    async fn get_stream(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
    ) -> Result<
        BoxStream<'static, Result<sse_stream::Sse, SseError>>,
        StreamableHttpError<Self::Error>,
    > {
        let auth = self.resolve_auth(auth_header, &custom_headers).await?;
        self.client
            .get_stream(uri, session_id, last_event_id, auth, custom_headers)
            .await
    }

    async fn get_stream_with_max_sse_event_size(
        &self,
        uri: Arc<str>,
        session_id: Option<Arc<str>>,
        last_event_id: Option<String>,
        auth_header: Option<String>,
        custom_headers: HashMap<HeaderName, HeaderValue>,
        max_sse_event_size: usize,
    ) -> Result<
        BoxStream<'static, Result<sse_stream::Sse, SseError>>,
        StreamableHttpError<Self::Error>,
    > {
        let auth = self.resolve_auth(auth_header, &custom_headers).await?;
        self.client
            .get_stream_with_max_sse_event_size(
                uri,
                session_id,
                last_event_id,
                auth,
                custom_headers,
                max_sse_event_size,
            )
            .await
    }
}

/// Resolved remote HTTP endpoint after env expansion and header splitting.
#[derive(Clone)]
pub(crate) struct ResolvedHttpTarget {
    pub(crate) url: String,
    pub(crate) auth_token: Option<String>,
    pub(crate) custom_headers: HashMap<HeaderName, HeaderValue>,
    pub(crate) headers_digest: String,
}

/// Expands `${VAR}` in URL/headers with sensitive host env scrubbing, validates the URL,
/// extracts any case-insensitive `Authorization: Bearer <tok>` header into `auth_token`
/// (without the `"Bearer "` prefix), and preserves non-Bearer `Authorization` headers verbatim
/// in `custom_headers`.
pub(crate) fn resolve_http_target(
    server_name: &str,
    raw_url: &str,
    raw_headers: &IndexMap<String, String>,
    base_env: &EnvMap,
    allow_private_http: bool,
) -> Result<ResolvedHttpTarget, Error> {
    let url = expand_env_vars(raw_url, base_env, true)
        .map_err(|msg| Error::Config(format!("server '{server_name}' url: {msg}")))?;
    let parsed = validate_mcp_http_url(&url, allow_private_http)?;
    let url = parsed.to_string();

    let mut auth_token: Option<String> = None;
    let mut custom_headers: HashMap<HeaderName, HeaderValue> = HashMap::new();
    let mut digest_hasher = Sha256::new();

    for (raw_key, raw_val) in raw_headers {
        let expanded = expand_env_vars(raw_val, base_env, true).map_err(|msg| {
            Error::Config(format!("server '{server_name}' header '{raw_key}': {msg}"))
        })?;
        let key_lower = raw_key.to_ascii_lowercase();
        digest_hasher.update(key_lower.as_bytes());
        digest_hasher.update(b":");
        digest_hasher.update(expanded.as_bytes());
        digest_hasher.update(b"\0");

        if key_lower == "authorization" {
            let trimmed = expanded.trim();
            if trimmed.len() > 7 && trimmed[..7].eq_ignore_ascii_case("bearer ") {
                auth_token = Some(trimmed[7..].trim().to_owned());
                custom_headers.remove(&reqwest::header::AUTHORIZATION);
                continue;
            }
            // Non-Bearer Authorization replaces any earlier Bearer token.
            auth_token = None;
        }
        let header_name = HeaderName::from_bytes(raw_key.as_bytes()).map_err(|err| {
            Error::Config(format!(
                "server '{server_name}' invalid header name '{raw_key}': {err}"
            ))
        })?;
        let header_val = HeaderValue::from_str(&expanded).map_err(|err| {
            Error::Config(format!(
                "server '{server_name}' invalid header value for '{raw_key}': {err}"
            ))
        })?;
        custom_headers.insert(header_name, header_val);
    }

    Ok(ResolvedHttpTarget {
        url,
        auth_token,
        custom_headers,
        headers_digest: hex_prefix(&digest_hasher.finalize(), 16),
    })
}

/// A live Streamable HTTP MCP connection.
pub(crate) struct HttpConnection {
    service: Option<RunningService<RoleClient, McpClientHandler>>,
    pub(crate) protocol_version: ProtocolVersion,
}

impl HttpConnection {
    pub(crate) fn service(&self) -> Option<&RunningService<RoleClient, McpClientHandler>> {
        self.service.as_ref()
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.service.as_ref().is_none_or(|s| s.is_closed())
    }

    pub(crate) fn is_stateless_2026(&self) -> bool {
        self.protocol_version >= ProtocolVersion::V_2026_07_28
    }

    pub(crate) async fn close(mut self) {
        if let Some(mut service) = self.service.take() {
            let _ = service.close_with_timeout(Duration::from_secs(2)).await;
        }
    }
}

/// Result of attempting an HTTP MCP connection, distinguishing auth challenges cleanly.
pub(crate) enum HttpConnectOutcome {
    Connected(HttpConnection),
    AuthRequired {
        www_authenticate: Option<String>,
        message: String,
    },
}

/// Connects to a remote Streamable HTTP MCP server using the selected protocol mode.
/// In `Auto` mode, probes `server/discover` (`2026-07-28`) and falls back to legacy
/// `initialize` (`2025-11-25`) on protocol/HTTP-status errors (excluding 429, auth, and
/// transport/network errors).
pub(crate) async fn connect_http(
    target: &ResolvedHttpTarget,
    protocol: McpProtocolMode,
    cached_protocol: Option<&str>,
    http_client: AxoStreamableHttpClient,
    make_handler: impl Fn() -> McpClientHandler,
    connect_timeout: Duration,
) -> Result<HttpConnectOutcome, Error> {
    let timeout = if connect_timeout.is_zero() {
        Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS)
    } else {
        connect_timeout
    };

    let mode = match (protocol, cached_protocol) {
        (McpProtocolMode::Legacy, _) => McpProtocolMode::Legacy,
        (McpProtocolMode::V20260728, _) => McpProtocolMode::V20260728,
        (McpProtocolMode::Default | McpProtocolMode::Auto, Some("2025-11-25")) => {
            McpProtocolMode::Legacy
        }
        (McpProtocolMode::Default | McpProtocolMode::Auto, Some("2026-07-28")) => {
            McpProtocolMode::V20260728
        }
        (McpProtocolMode::Default | McpProtocolMode::Auto, _) => McpProtocolMode::Auto,
    };

    let primary_lifecycle = super::lifecycle_for_mode(mode);

    match attempt_http_connect(
        target,
        http_client.clone(),
        make_handler(),
        primary_lifecycle,
        timeout,
    )
    .await
    {
        Ok(conn) => Ok(HttpConnectOutcome::Connected(conn)),
        Err(AttemptError::AuthRequired {
            www_authenticate,
            message,
        }) => Ok(HttpConnectOutcome::AuthRequired {
            www_authenticate,
            message,
        }),
        Err(AttemptError::ProtocolFallback(primary_err)) => {
            if matches!(protocol, McpProtocolMode::Default | McpProtocolMode::Auto)
                && !matches!(mode, McpProtocolMode::Legacy)
            {
                match attempt_http_connect(
                    target,
                    http_client,
                    make_handler(),
                    ClientLifecycleMode::Initialize,
                    timeout,
                )
                .await
                {
                    Ok(conn) => return Ok(HttpConnectOutcome::Connected(conn)),
                    Err(AttemptError::AuthRequired {
                        www_authenticate,
                        message,
                    }) => {
                        return Ok(HttpConnectOutcome::AuthRequired {
                            www_authenticate,
                            message,
                        });
                    }
                    Err(AttemptError::ProtocolFallback(_) | AttemptError::Fatal(_)) => {}
                }
            }
            Err(primary_err)
        }
        Err(AttemptError::Fatal(primary_err)) => Err(primary_err),
    }
}

enum AttemptError {
    AuthRequired {
        www_authenticate: Option<String>,
        message: String,
    },
    ProtocolFallback(Error),
    Fatal(Error),
}

fn is_non_fallback_init_error(err: &ClientInitializeError) -> bool {
    match err {
        ClientInitializeError::LegacyFallbackFailed { .. } | ClientInitializeError::Cancelled => {
            true
        }
        ClientInitializeError::TransportError { error, .. } => {
            let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(error.error.as_ref());
            while let Some(source) = cur {
                if let Some(http_err) = source.downcast_ref::<StreamableHttpError<reqwest::Error>>()
                {
                    return match http_err {
                        StreamableHttpError::Auth(_)
                        | StreamableHttpError::AuthRequired(_)
                        | StreamableHttpError::InsufficientScope(_) => true,
                        StreamableHttpError::HttpStatus(s) => s.status == 429,
                        StreamableHttpError::Client(req_err) => {
                            req_err.status().is_none()
                                || req_err.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS)
                        }
                        _ => false,
                    };
                }
                if source.downcast_ref::<AuthError>().is_some() {
                    return true;
                }
                if let Some(req_err) = source.downcast_ref::<reqwest::Error>() {
                    return req_err.status().is_none()
                        || req_err.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS);
                }
                cur = source.source();
            }
            false
        }
        _ => false,
    }
}

async fn attempt_http_connect(
    target: &ResolvedHttpTarget,
    http_client: AxoStreamableHttpClient,
    handler: McpClientHandler,
    lifecycle: ClientLifecycleMode,
    timeout: Duration,
) -> Result<HttpConnection, AttemptError> {
    let mut cfg = StreamableHttpClientTransportConfig::with_uri(target.url.as_str())
        .custom_headers(target.custom_headers.clone())
        .reinit_on_expired_session(true);
    if let Some(token) = &target.auth_token {
        cfg = cfg.auth_header(token.clone());
    }
    let transport = StreamableHttpClientTransport::with_client(http_client, cfg);
    let ct = CancellationToken::new();
    let res = tokio::time::timeout(
        timeout,
        serve_client_with_lifecycle_and_ct(handler, transport, lifecycle, ct.clone()),
    )
    .await;

    match res {
        Ok(Ok(service)) => {
            let protocol_version = service
                .peer_info()
                .map(|info| info.protocol_version.clone())
                .unwrap_or(ProtocolVersion::V_2025_11_25);
            Ok(HttpConnection {
                service: Some(service),
                protocol_version,
            })
        }
        Ok(Err(err)) => {
            ct.cancel();
            if err.is_authorization_required() || err.auth_challenge().is_some() {
                return Err(AttemptError::AuthRequired {
                    www_authenticate: err.auth_challenge().map(str::to_owned),
                    message: err.to_string(),
                });
            }
            let msg = err.to_string();
            if is_non_fallback_init_error(&err) {
                Err(AttemptError::Fatal(Error::ClientInit(msg)))
            } else {
                Err(AttemptError::ProtocolFallback(Error::ClientInit(msg)))
            }
        }
        Err(_) => {
            ct.cancel();
            Err(AttemptError::Fatal(Error::ClientInit(format!(
                "timed out after {}s connecting to MCP HTTP server {}",
                timeout.as_secs(),
                target.url
            ))))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::TypeId;
    use std::borrow::Cow;

    use rmcp::transport::DynamicTransportError;
    use rmcp::transport::streamable_http_client::HttpStatusError;

    use super::*;

    fn wrap_http_err(err: StreamableHttpError<reqwest::Error>) -> ClientInitializeError {
        ClientInitializeError::TransportError {
            error: DynamicTransportError::from_parts("test", TypeId::of::<()>(), Box::new(err)),
            context: Cow::Borrowed("test"),
        }
    }

    #[test]
    fn ip_class_and_ssrf_rules_block_metadata_and_embedded_addresses() {
        assert_eq!(
            classify_ip("93.184.216.34".parse().unwrap()),
            IpClass::Public
        );
        assert_eq!(classify_ip("10.0.0.5".parse().unwrap()), IpClass::Private);
        assert_eq!(classify_ip("100.64.0.1".parse().unwrap()), IpClass::Private);
        assert_eq!(classify_ip("fd00::1".parse().unwrap()), IpClass::Private);
        assert_eq!(classify_ip("127.0.0.1".parse().unwrap()), IpClass::Loopback);
        assert_eq!(classify_ip("::1".parse().unwrap()), IpClass::Loopback);
        assert_eq!(
            classify_ip("::ffff:127.0.0.1".parse().unwrap()),
            IpClass::Loopback
        );
        assert_eq!(
            classify_ip("::127.0.0.1".parse().unwrap()),
            IpClass::Loopback
        );
        assert_eq!(
            classify_ip("64:ff9b::7f00:1".parse().unwrap()),
            IpClass::Loopback
        );
        assert_eq!(
            classify_ip("2002:7f00:1::1".parse().unwrap()),
            IpClass::Loopback
        );
        assert_eq!(
            classify_ip("169.254.169.254".parse().unwrap()),
            IpClass::Blocked
        );
        assert_eq!(
            classify_ip("::ffff:169.254.169.254".parse().unwrap()),
            IpClass::Blocked
        );
        assert_eq!(
            classify_ip("::169.254.169.254".parse().unwrap()),
            IpClass::Blocked
        );
        assert_eq!(
            classify_ip("64:ff9b::a9fe:a9fe".parse().unwrap()),
            IpClass::Blocked
        );
        assert_eq!(
            classify_ip("2002:a9fe:a9fe::1".parse().unwrap()),
            IpClass::Blocked
        );
        assert_eq!(classify_ip("fe80::1".parse().unwrap()), IpClass::Blocked);
        assert_eq!(classify_ip("0.0.0.0".parse().unwrap()), IpClass::Blocked);
        assert_eq!(
            classify_ip("2001:0000::1".parse().unwrap()),
            IpClass::Blocked
        );
        assert_eq!(classify_ip("ff02::1".parse().unwrap()), IpClass::Blocked);

        // DNS-rebound loopback is rejected even when allow_private_http = true.
        assert!(!is_ip_allowed("127.0.0.1".parse().unwrap(), false, true));
        assert!(is_ip_allowed("127.0.0.1".parse().unwrap(), true, false));
        // Blocked addresses are always rejected even when allow_private_http = true.
        assert!(!is_ip_allowed(
            "169.254.169.254".parse().unwrap(),
            false,
            true
        ));
        assert!(!is_ip_allowed("fe80::1".parse().unwrap(), false, true));
        // Private allowed only when allow_private_http = true.
        assert!(!is_ip_allowed("10.0.0.5".parse().unwrap(), false, false));
        assert!(is_ip_allowed("10.0.0.5".parse().unwrap(), false, true));
    }

    #[test]
    fn validate_url_enforces_ssrf_under_both_modes() {
        assert!(validate_mcp_http_url("http://169.254.169.254/latest/meta-data", false).is_err());
        assert!(validate_mcp_http_url("https://169.254.169.254/mcp", false).is_err());
        assert!(validate_mcp_http_url("https://169.254.169.254/mcp", true).is_err());
        assert!(validate_mcp_http_url("https://[::ffff:169.254.169.254]/mcp", true).is_err());
        assert!(validate_mcp_http_url("https://[64:ff9b::a9fe:a9fe]/mcp", true).is_err());
        assert!(validate_mcp_http_url("https://[2002:a9fe:a9fe::1]/mcp", true).is_err());
        assert!(validate_mcp_http_url("https://[::ffff:127.0.0.1]/mcp", true).is_err());
        assert!(validate_mcp_http_url("https://[fe80::1]/mcp", true).is_err());
        assert!(validate_mcp_http_url("http://0.0.0.0:8080/mcp", true).is_err());
        assert!(validate_mcp_http_url("http://example.com/mcp", false).is_err());
        assert!(validate_mcp_http_url("http://127.0.0.1:8080/mcp", false).is_ok());
        assert!(validate_mcp_http_url("http://10.0.0.5:8080/mcp", false).is_err());
        assert!(validate_mcp_http_url("http://10.0.0.5:8080/mcp", true).is_ok());
    }

    #[tokio::test]
    async fn non_fallback_init_error_is_typed() {
        let legacy_failed = ClientInitializeError::LegacyFallbackFailed {
            discover: Box::new(ClientInitializeError::Cancelled),
            fallback: Box::new(ClientInitializeError::Cancelled),
        };
        assert!(is_non_fallback_init_error(&legacy_failed));
        assert!(is_non_fallback_init_error(
            &ClientInitializeError::Cancelled
        ));
        assert!(is_non_fallback_init_error(&wrap_http_err(
            StreamableHttpError::HttpStatus(HttpStatusError::new(429, None)),
        )));
        assert!(is_non_fallback_init_error(&wrap_http_err(
            StreamableHttpError::Auth(AuthError::AuthorizationRequired),
        )));
        let req_err = reqwest::Client::new()
            .get("://bad")
            .send()
            .await
            .unwrap_err();
        assert!(req_err.status().is_none());
        assert!(is_non_fallback_init_error(&wrap_http_err(
            StreamableHttpError::Client(req_err),
        )));
        // 500/501 still allow legacy fallback.
        assert!(!is_non_fallback_init_error(&wrap_http_err(
            StreamableHttpError::HttpStatus(HttpStatusError::new(500, None)),
        )));
        assert!(!is_non_fallback_init_error(&wrap_http_err(
            StreamableHttpError::HttpStatus(HttpStatusError::new(501, None)),
        )));
    }

    #[test]
    fn resolve_http_target_clears_conflicting_mixed_case_authorization() {
        let env = EnvMap::new();
        let mut headers = IndexMap::new();
        headers.insert("Authorization".into(), "Basic abc".into());
        headers.insert("authorization".into(), "Bearer tok".into());
        let target =
            resolve_http_target("s", "https://example.com/mcp", &headers, &env, false).unwrap();
        assert_eq!(target.auth_token.as_deref(), Some("tok"));
        assert!(
            !target
                .custom_headers
                .contains_key(&reqwest::header::AUTHORIZATION)
        );

        let mut headers = IndexMap::new();
        headers.insert("AUTHORIZATION".into(), "Bearer tok".into());
        headers.insert("Authorization".into(), "Basic abc".into());
        let target =
            resolve_http_target("s", "https://example.com/mcp", &headers, &env, false).unwrap();
        assert_eq!(target.auth_token, None);
        assert_eq!(
            target
                .custom_headers
                .get(&reqwest::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
            Some("Basic abc")
        );

        // Single-header Basic preservation and case-insensitive Bearer extraction.
        let mut basic = IndexMap::new();
        basic.insert("Authorization".into(), "Basic dXNlcjpwYXNz".into());
        let basic_target =
            resolve_http_target("basic", "http://127.0.0.1:8080/mcp", &basic, &env, false).unwrap();
        assert!(basic_target.auth_token.is_none());
        assert_eq!(
            basic_target
                .custom_headers
                .get(&reqwest::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok()),
            Some("Basic dXNlcjpwYXNz")
        );

        let mut bearer = IndexMap::new();
        bearer.insert("authorization".into(), "bEaReR my-tok-123".into());
        let bearer_target =
            resolve_http_target("bearer", "http://127.0.0.1:8080/mcp", &bearer, &env, false)
                .unwrap();
        assert_eq!(bearer_target.auth_token.as_deref(), Some("my-tok-123"));
        assert!(
            !bearer_target
                .custom_headers
                .contains_key(&reqwest::header::AUTHORIZATION)
        );
    }

    #[tokio::test]
    async fn cross_origin_redirect_does_not_leak_custom_headers() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        use axum::Router;
        use axum::extract::State;
        use axum::http::{HeaderMap, StatusCode};
        use axum::response::{IntoResponse, Redirect};
        use axum::routing::any;

        let leaked = Arc::new(AtomicUsize::new(0));
        let leaked_c = Arc::clone(&leaked);
        let target_app = Router::new().route(
            "/secret",
            any(move |headers: HeaderMap| {
                let leaked_c = Arc::clone(&leaked_c);
                async move {
                    if headers.contains_key("x-custom-secret") {
                        leaked_c.fetch_add(1, Ordering::SeqCst);
                    }
                    (StatusCode::OK, "ok")
                }
            }),
        );
        let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_port = target_listener.local_addr().unwrap().port();
        let target_task = tokio::spawn(async move {
            let _ = axum::serve(target_listener, target_app).await;
        });

        let redirect_app = Router::new()
            .route(
                "/mcp",
                any(move |State(port): State<u16>| async move {
                    Redirect::temporary(&format!("http://127.0.0.1:{port}/secret")).into_response()
                }),
            )
            .with_state(target_port);
        let redir_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redir_port = redir_listener.local_addr().unwrap().port();
        let redir_task = tokio::spawn(async move {
            let _ = axum::serve(redir_listener, redirect_app).await;
        });

        let client =
            build_safe_http_client(Arc::new(AtomicBool::new(false)), Duration::from_secs(5))
                .unwrap();
        let resp = client
            .post(format!("http://127.0.0.1:{redir_port}/mcp"))
            .header("x-custom-secret", "top-secret")
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::TEMPORARY_REDIRECT,
            "cross-origin (different port) redirect must be stopped, not followed"
        );
        assert_eq!(leaked.load(Ordering::SeqCst), 0);
        target_task.abort();
        redir_task.abort();
    }
}
