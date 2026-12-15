//! The Codex exchange: a plain Responses request, sent to the ChatGPT backend's Codex path
//! with Codex headers and body defaults. Port of pi `api/openai-codex-responses.ts`
//! (`buildRequestBody`, `parseErrorResponse` and the request headers).
//!
//! [`CodexRewrite`] shapes every request, over HTTP or axo's WebSocket mode (Codex models set
//! `compat.websocket`); [`CodexTransport`] sends the HTTP ones and explains their failures.

use async_trait::async_trait;
use axo_ai::{
    Error, Model, ProviderRequest, ProviderResponse, ProviderTransport, RequestContext,
    RequestRewrite, now_ms,
};
use futures::StreamExt;
use reqwest::header::{CONTENT_LENGTH, HeaderMap, HeaderValue};
use serde_json::{Value, json};

/// pi `OPENAI_PROMPT_CACHE_KEY_MAX_LENGTH`.
const SESSION_ID_MAX_CHARS: usize = 64;
/// The beta a Codex WebSocket handshake carries (pi `OPENAI_BETA_RESPONSES_WEBSOCKETS`).
const WEBSOCKET_BETA: &str = "responses_websockets=2026-02-06";
const HTTP_BETA: &str = "responses=experimental";
/// Request headers that carry the session id.
const SESSION_HEADERS: [&str; 2] = ["session-id", "x-client-request-id"];

/// The Codex URL, headers and body defaults on a Responses request.
pub(crate) struct CodexRewrite;

#[async_trait]
impl RequestRewrite for CodexRewrite {
    async fn rewrite(
        &self,
        _model: &Model,
        mut request: ProviderRequest,
    ) -> Result<ProviderRequest, Error> {
        let websocket = request.url.starts_with("ws");
        codex_headers(&mut request.headers, websocket)?;
        request.url = codex_url(&request.url);
        request.body = codex_body(request.body);
        Ok(request)
    }
}

pub(crate) struct CodexTransport {
    pub(crate) http: reqwest::Client,
}

#[async_trait]
impl ProviderTransport for CodexTransport {
    async fn send(
        &self,
        _model: &Model,
        request: &ProviderRequest,
        _context: &RequestContext,
    ) -> Result<ProviderResponse, Error> {
        let response = self
            .http
            .post(&request.url)
            .headers(request.headers.clone())
            .json(&request.body)
            .send()
            .await?;
        if response.status().is_success() {
            return Ok(response.into());
        }
        let status = response.status().as_u16();
        let mut headers = response.headers().clone();
        headers.remove(CONTENT_LENGTH);
        let raw = response.text().await?;
        let parsed: Option<Value> = serde_json::from_str(&raw).ok();
        let message = parse_error_response(status, &raw, parsed.as_ref());
        // Keep the original error object so axo still classifies its `code`.
        let mut body = parsed.filter(Value::is_object).unwrap_or_else(|| json!({}));
        if !body["error"].is_object() {
            body["error"] = json!({});
        }
        body["error"]["message"] = json!(message);
        let body = serde_json::to_vec(&body)?;
        Ok(ProviderResponse {
            status,
            headers,
            body: futures::stream::once(async { Ok(body.into()) }).boxed(),
        })
    }
}

/// The Codex endpoint for a Responses request URL (`{base}/responses`): bases ending in
/// `/codex` or `/codex/responses` are used as given, others gain `/codex/responses`.
fn codex_url(url: &str) -> String {
    let base = url.strip_suffix("/responses").unwrap_or(url);
    if base.ends_with("/codex/responses") {
        base.to_owned()
    } else if base.ends_with("/codex") {
        format!("{base}/responses")
    } else {
        format!("{base}/codex/responses")
    }
}

/// Codex protocol headers: the beta of the transport and the `originator` unless one is
/// set. The adapter decides which session headers a request carries; a UTF-8 one is cut to
/// 64 characters and other bytes pass as they are. The `chatgpt-account-id` header comes
/// from `CodexLogin::auth`.
fn codex_headers(headers: &mut HeaderMap, websocket: bool) -> Result<(), Error> {
    let beta = if websocket { WEBSOCKET_BETA } else { HTTP_BETA };
    headers.insert("openai-beta", HeaderValue::from_static(beta));
    headers
        .entry("originator")
        .or_insert(HeaderValue::from_static("axo"));
    for name in SESSION_HEADERS {
        let Some(value) = headers.get_mut(name) else {
            continue;
        };
        let Ok(id) = std::str::from_utf8(value.as_bytes()) else {
            continue;
        };
        let Some((cut, _)) = id.char_indices().nth(SESSION_ID_MAX_CHARS) else {
            continue;
        };
        let sensitive = value.is_sensitive();
        *value = HeaderValue::from_bytes(&value.as_bytes()[..cut])
            .map_err(|_| Error::Config(format!("cannot shorten the Codex {name} header")))?;
        value.set_sensitive(sensitive);
    }
    Ok(())
}

/// Codex body defaults on top of the plain Responses body.
fn codex_body(mut body: Value) -> Value {
    if let Some(object) = body.as_object_mut() {
        object.insert("text".into(), json!({ "verbosity": "low" }));
        object
            .entry("instructions")
            .or_insert_with(|| json!("You are a helpful assistant."));
        object.remove("max_output_tokens");
    }
    body
}

/// pi `parseErrorResponse`: the provider's error message, or a friendly usage-limit
/// message.
fn parse_error_response(status: u16, raw: &str, body: Option<&Value>) -> String {
    let mut message = if raw.is_empty() {
        reqwest::StatusCode::from_u16(status)
            .ok()
            .and_then(|status| status.canonical_reason())
            .unwrap_or("Request failed")
            .to_owned()
    } else {
        raw.to_owned()
    };
    let mut friendly = None;
    if let Some(error) = body
        .and_then(|body| body.get("error"))
        .filter(|error| error.is_object())
    {
        let field = |key: &str| {
            error
                .get(key)
                .and_then(Value::as_str)
                .filter(|text| !text.is_empty())
        };
        let code = field("code")
            .or_else(|| field("type"))
            .unwrap_or_default()
            .to_ascii_lowercase();
        if [
            "usage_limit_reached",
            "usage_not_included",
            "rate_limit_exceeded",
        ]
        .iter()
        .any(|pattern| code.contains(pattern))
            || status == 429
        {
            let plan = field("plan_type")
                .map(|plan| format!(" ({} plan)", plan.to_lowercase()))
                .unwrap_or_default();
            let when = error
                .get("resets_at")
                .and_then(Value::as_f64)
                .filter(|resets_at| *resets_at != 0.0)
                .map(|resets_at| {
                    // Math.round: halves round up.
                    let minutes = ((resets_at * 1000.0 - now_ms() as f64) / 60_000.0 + 0.5).floor();
                    format!(" Try again in ~{} min.", minutes.max(0.0) as i64)
                })
                .unwrap_or_default();
            friendly = Some(
                format!("You have hit your ChatGPT usage limit{plan}.{when}")
                    .trim()
                    .to_owned(),
            );
        }
        message = field("message")
            .map(str::to_owned)
            .or_else(|| friendly.clone())
            .unwrap_or(message);
    }
    match friendly {
        Some(friendly) => format!("{friendly}\n{raw}"),
        None => message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn rewritten(url: &str, headers: HeaderMap) -> ProviderRequest {
        let request = ProviderRequest {
            url: url.into(),
            headers,
            body: json!({"max_output_tokens": 1}),
        };
        let model = axo_ai::testing::fixture_model(
            crate::PROVIDER,
            "gpt",
            "GPT",
            axo_ai::ApiKind::OpenAiResponses,
            crate::BASE_URL.into(),
            1,
        );
        CodexRewrite.rewrite(&model, request).await.unwrap()
    }

    #[tokio::test]
    async fn the_rewrite_tells_the_socket_from_http() {
        let header = |bytes: &[u8]| HeaderValue::from_bytes(bytes).unwrap();
        let mut headers = HeaderMap::new();
        // 80 three-byte characters: cut at the 65th character, not the 65th byte.
        headers.insert("session-id", header("é".repeat(80).as_bytes()));
        // Opaque bytes (invalid UTF-8) are not Codex's to reinterpret.
        let opaque = [[b'a'; 70].as_slice(), &[0xff]].concat();
        headers.insert("x-client-request-id", header(&opaque));
        let socket = rewritten("wss://chatgpt.com/backend-api/responses", headers).await;
        assert_eq!(socket.url, "wss://chatgpt.com/backend-api/codex/responses");
        assert_eq!(
            socket.headers["openai-beta"],
            "responses_websockets=2026-02-06"
        );
        assert_eq!(socket.headers["originator"], "axo");
        assert_eq!(
            socket.headers["session-id"].as_bytes(),
            "é".repeat(64).as_bytes()
        );
        assert_eq!(socket.headers["x-client-request-id"].as_bytes(), opaque);
        assert!(socket.body.get("max_output_tokens").is_none());

        // Exactly 64 characters stays as it is; absent session headers stay absent; an
        // explicit originator wins.
        let mut headers = HeaderMap::new();
        headers.insert("session-id", header("é".repeat(64).as_bytes()));
        headers.insert("originator", header(b"host"));
        let http = rewritten("https://chatgpt.com/backend-api/responses", headers).await;
        assert_eq!(http.url, "https://chatgpt.com/backend-api/codex/responses");
        assert_eq!(http.headers["openai-beta"], "responses=experimental");
        assert_eq!(http.headers["originator"], "host");
        assert_eq!(
            http.headers["session-id"].as_bytes(),
            "é".repeat(64).as_bytes()
        );
        assert!(!http.headers.contains_key("x-client-request-id"));
    }
}
