//! OpenAI Codex (ChatGPT) OAuth: browser login with PKCE, device-code login, and token refresh.
//!
//! Port of pi `auth/oauth/openai-codex.ts` and `device-code.ts`; the loopback redirect and
//! PKCE live in `axo-oauth`.

use std::collections::BTreeMap;
use std::time::Duration;

use async_trait::async_trait;
use axo_oauth::{Callback, Received, redirect_or_paste};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_PAD_INDIFFERENT;
use serde_json::{Map, Value, json};
use tokio::time::Instant;
use url::Url;

use axo_ai::{
    Credential, DeviceCode, Error, LoginInteraction, LoginOption, LoginPrompt, LoginSelect,
    ModelAuth, ProviderLogin, login_auth, now_ms,
};

/// The OpenAI auth server.
pub(crate) const AUTH_BASE: &str = "https://auth.openai.com";
const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
const REDIRECT_URI: &str = "http://localhost:1455/auth/callback";
const CALLBACK_PORT: u16 = 1455;
const CALLBACK_PATH: &str = "/auth/callback";
const SCOPE: &str = "openid profile email offline_access";
const JWT_CLAIM_PATH: &str = "https://api.openai.com/auth";
const ORIGINATOR: &str = "axo";
const ACCOUNT_HEADER: &str = "chatgpt-account-id";
const PROVIDER_NAME: &str = "OpenAI";
const REFRESH_TIMEOUT: Duration = Duration::from_secs(15); // pi DEFAULT_OAUTH_REFRESH_TIMEOUT_MS
const BROWSER: &str = "browser";
const DEVICE_CODE: &str = "device_code";
const DEVICE_CODE_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const MINIMUM_INTERVAL: Duration = Duration::from_secs(1);
/// RFC 8628 section 3.5: `slow_down` lengthens the polling interval by 5 seconds.
const SLOW_DOWN_STEP: Duration = Duration::from_secs(5);
const TIMEOUT_MESSAGE: &str = "Device flow timed out";
const SLOW_DOWN_TIMEOUT_MESSAGE: &str = "Device flow timed out after one or more slow_down responses. This is often caused by clock drift in WSL or VM environments. Please sync or restart the VM clock and try again.";

/// OpenAI Codex login and refresh, the [`ProviderLogin`] for `openai-codex`.
pub(crate) struct CodexLogin {
    pub(crate) http: reqwest::Client,
    /// [`AUTH_BASE`]; tests point it at a local server.
    pub(crate) auth_base: String,
}

#[async_trait]
impl ProviderLogin for CodexLogin {
    /// Asks for the login method, then runs the browser or the device-code login.
    async fn login(&self, interaction: &dyn LoginInteraction) -> Result<Credential, Error> {
        let option = |id: &str, label: &str| LoginOption {
            id: id.into(),
            label: label.into(),
        };
        let method = interaction
            .select(&LoginSelect {
                message: "Select OpenAI Codex login method:".into(),
                options: vec![
                    option(BROWSER, "Browser login (default)"),
                    option(DEVICE_CODE, "Device code login (headless)"),
                ],
                default: Some(BROWSER.into()),
            })
            .await?;
        match method.as_str() {
            BROWSER => self.browser(interaction).await,
            DEVICE_CODE => self.device_code(interaction).await,
            other => Err(Error::Auth(format!(
                "Unknown OpenAI Codex login method: {other}"
            ))),
        }
    }

    /// Refreshes the access token; the result carries the rotated refresh token.
    async fn refresh(&self, credential: Credential) -> Result<Credential, Error> {
        let Credential::Oauth { refresh, .. } = credential else {
            return Err(Error::Auth(
                "OpenAI Codex credential is not an OAuth credential".into(),
            ));
        };
        let response = self
            .token_request(&[
                ("grant_type", "refresh_token"),
                ("refresh_token", &refresh),
                ("client_id", CLIENT_ID),
            ])
            .timeout(REFRESH_TIMEOUT)
            .send()
            .await
            .map_err(|err| Error::Auth(format!("OpenAI Codex token refresh error: {err}")))?;
        credential_from_response(response, "refresh").await
    }

    /// The token as the key, plus the ChatGPT account id from its claims as the
    /// `chatgpt-account-id` header, replacing any stored spelling of it. A token without the
    /// claim is an auth error, so axo also rejects such a login or refresh before storing it.
    fn auth(&self, credential: &Credential) -> Result<ModelAuth, Error> {
        let mut auth = login_auth(credential)?;
        let id = auth
            .api_key
            .as_deref()
            .and_then(account_id)
            .ok_or_else(|| Error::Auth("Failed to extract accountId from token".into()))?;
        auth.headers
            .retain(|name, _| !name.eq_ignore_ascii_case(ACCOUNT_HEADER));
        auth.headers.insert(ACCOUNT_HEADER.to_owned(), id);
        Ok(auth)
    }
}

/// What polling the device authorization returned, short of a failure.
enum Poll {
    Complete { code: String, verifier: String },
    Pending,
    SlowDown,
}

impl CodexLogin {
    /// The browser login. The authorize URL goes to `open_url`; the loopback callback on
    /// `127.0.0.1:1455` races a `prompt` for a pasted redirect URL, `code#state`, a query
    /// string or a raw code. When port 1455 is taken (it is shared with the Codex CLI) only
    /// the prompt is used.
    async fn browser(&self, interaction: &dyn LoginInteraction) -> Result<Credential, Error> {
        let pkce = axo_oauth::pkce();
        let state: String = rand::random::<[u8; 16]>()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();

        let mut url = Url::parse(&format!("{}/oauth/authorize", self.auth_base))
            .map_err(|err| Error::Auth(format!("Invalid OpenAI auth URL: {err}")))?;
        url.query_pairs_mut()
            .append_pair("response_type", "code")
            .append_pair("client_id", CLIENT_ID)
            .append_pair("redirect_uri", REDIRECT_URI)
            .append_pair("scope", SCOPE)
            .append_pair("code_challenge", &pkce.challenge)
            .append_pair("code_challenge_method", "S256")
            .append_pair("state", &state)
            .append_pair("id_token_add_organizations", "true")
            .append_pair("codex_cli_simplified_flow", "true")
            .append_pair("originator", ORIGINATOR);

        let callback = Callback::bind(PROVIDER_NAME, CALLBACK_PATH, &[CALLBACK_PORT]).await;
        interaction.open_url(url.as_str(), None).await;
        let prompt = LoginPrompt {
            message: "Paste the redirect URL or authorization code".into(),
            placeholder: None,
            secret: true,
        };
        let code = match redirect_or_paste(callback.as_ref(), &state, interaction, &prompt).await? {
            Received::Callback(code) => code,
            Received::Pasted(input) => {
                let (code, parsed_state) = parse_authorization_input(&input);
                if parsed_state.is_some_and(|parsed| parsed != state) {
                    return Err(Error::Auth("State mismatch".into()));
                }
                code.ok_or_else(|| Error::Auth("Missing authorization code".into()))?
            }
        };
        self.exchange(&code, &pkce.verifier, REDIRECT_URI).await
    }

    /// The device-code login: the user enters a code at `/codex/device` while this polls for
    /// the authorization, for at most fifteen minutes. The deadline bounds every whole poll,
    /// so a stalled reply times out too; the code exchange after it is separate.
    async fn device_code(&self, interaction: &dyn LoginInteraction) -> Result<Credential, Error> {
        let base = &self.auth_base;
        let (device_auth_id, user_code, interval) = self.start_device_auth().await?;
        interaction
            .device_code(&DeviceCode {
                user_code: user_code.clone(),
                verification_url: format!("{base}/codex/device"),
                expires_in_seconds: Some(DEVICE_CODE_TIMEOUT.as_secs()),
                open_browser_on_confirm: true,
                copy_code_on_confirm: true,
            })
            .await;

        let deadline = Instant::now() + DEVICE_CODE_TIMEOUT;
        let mut interval = interval.max(MINIMUM_INTERVAL);
        let mut slowed = false;
        while Instant::now() < deadline {
            let polled = tokio::time::timeout_at(
                deadline,
                self.poll_device_auth(&device_auth_id, &user_code),
            )
            .await;
            // A result, even an error, that only arrived at the deadline counts as expired.
            let Ok(polled) = polled else { break };
            if Instant::now() >= deadline {
                break;
            }
            match polled? {
                Poll::Complete { code, verifier } => {
                    return self
                        .exchange(&code, &verifier, &format!("{base}/deviceauth/callback"))
                        .await;
                }
                Poll::Pending => {}
                Poll::SlowDown => {
                    slowed = true;
                    interval = interval.saturating_add(SLOW_DOWN_STEP);
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                break;
            }
            tokio::time::sleep(interval.min(left)).await;
        }
        Err(Error::Auth(
            if slowed {
                SLOW_DOWN_TIMEOUT_MESSAGE
            } else {
                TIMEOUT_MESSAGE
            }
            .into(),
        ))
    }

    /// Asks for a device code: `(device_auth_id, user_code, interval)`.
    async fn start_device_auth(&self) -> Result<(String, String, Duration), Error> {
        let response = self
            .http
            .post(format!(
                "{}/api/accounts/deviceauth/usercode",
                self.auth_base
            ))
            .json(&json!({ "client_id": CLIENT_ID }))
            .send()
            .await?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(Error::Auth(
                "OpenAI Codex device code login is not enabled for this server. Use browser login."
                    .into(),
            ));
        }
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            return Err(Error::Auth(format!(
                "OpenAI Codex device code request failed with status {}{}",
                status.as_u16(),
                with_body(&body)
            )));
        }
        const INVALID: &str = "Invalid OpenAI Codex device code response: expected nonempty device_auth_id and user_code strings and a nonnegative interval";
        let invalid = || Error::Auth(INVALID.into());
        let json = success_json(response, invalid).await?;
        let interval = match &json["interval"] {
            Value::String(seconds) => seconds.trim().parse::<f64>().ok(),
            seconds => seconds.as_f64(),
        }
        .filter(|seconds| seconds.is_finite() && *seconds >= 0.0)
        .map(|seconds| Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX));
        match (
            text(&json, "device_auth_id"),
            text(&json, "user_code"),
            interval,
        ) {
            (Some(id), Some(code), Some(interval)) => {
                Ok((id.to_owned(), code.to_owned(), interval))
            }
            _ => Err(invalid()),
        }
    }

    /// One poll for the device authorization.
    async fn poll_device_auth(&self, device_auth_id: &str, user_code: &str) -> Result<Poll, Error> {
        let response = self
            .http
            .post(format!("{}/api/accounts/deviceauth/token", self.auth_base))
            .json(&json!({ "device_auth_id": device_auth_id, "user_code": user_code }))
            .send()
            .await?;
        let status = response.status();
        if status.is_success() {
            const INVALID: &str = "Invalid OpenAI Codex device auth token response: expected nonempty authorization_code and code_verifier strings";
            let invalid = || Error::Auth(INVALID.into());
            let json = success_json(response, invalid).await?;
            return match (
                text(&json, "authorization_code"),
                text(&json, "code_verifier"),
            ) {
                (Some(code), Some(verifier)) => Ok(Poll::Complete {
                    code: code.to_owned(),
                    verifier: verifier.to_owned(),
                }),
                _ => Err(invalid()),
            };
        }
        if matches!(status.as_u16(), 403 | 404) {
            return Ok(Poll::Pending);
        }
        let body = response.text().await.unwrap_or_default();
        let code =
            serde_json::from_str::<Value>(&body)
                .ok()
                .and_then(|json| match &json["error"] {
                    Value::String(code) => Some(code.clone()),
                    error => error["code"].as_str().map(str::to_owned),
                });
        match code.as_deref() {
            Some("deviceauth_authorization_pending") => Ok(Poll::Pending),
            Some("slow_down") => Ok(Poll::SlowDown),
            _ => Err(Error::Auth(format!(
                "OpenAI Codex device auth failed with status {}{}",
                status.as_u16(),
                with_body(&body)
            ))),
        }
    }

    async fn exchange(
        &self,
        code: &str,
        verifier: &str,
        redirect_uri: &str,
    ) -> Result<Credential, Error> {
        let response = self
            .token_request(&[
                ("grant_type", "authorization_code"),
                ("client_id", CLIENT_ID),
                ("code", code),
                ("code_verifier", verifier),
                ("redirect_uri", redirect_uri),
            ])
            .send()
            .await?;
        credential_from_response(response, "exchange").await
    }

    /// A form-encoded POST to the token endpoint.
    fn token_request(&self, params: &[(&str, &str)]) -> reqwest::RequestBuilder {
        self.http
            .post(format!("{}/oauth/token", self.auth_base))
            .form(params)
    }
}

/// `: {body}` when there is a body.
fn with_body(body: &str) -> String {
    if body.is_empty() {
        String::new()
    } else {
        format!(": {body}")
    }
}

/// The JSON body of a success response. A malformed body fails with `invalid`, which names
/// the operation and its expected fields but never the body: it can carry codes and tokens.
async fn success_json(
    response: reqwest::Response,
    invalid: impl FnOnce() -> Error,
) -> Result<Value, Error> {
    serde_json::from_slice(&response.bytes().await?).map_err(|_| invalid())
}

/// The nonempty string field `key` of a response object.
fn text<'a>(json: &'a Value, key: &str) -> Option<&'a str> {
    json.get(key)?.as_str().filter(|text| !text.is_empty())
}

/// The epoch milliseconds `expires_in` seconds from now, truncated to whole milliseconds.
/// `None` unless the lifetime is finite, at least a millisecond, and representable.
fn expires_at(expires_in: f64) -> Option<i64> {
    let millis = (expires_in * 1000.0).trunc();
    // `i64::MAX as f64` rounds up to 2^63, so `<` keeps the cast exact.
    (millis >= 1.0 && millis < i64::MAX as f64)
        .then(|| now_ms().checked_add(millis as i64))
        .flatten()
}

/// Reads a token response into a credential. `CodexLogin::auth` checks that the access token
/// carries a ChatGPT account id; axo runs it on every login and refresh before storing.
async fn credential_from_response(
    response: reqwest::Response,
    operation: &str,
) -> Result<Credential, Error> {
    let status = response.status();
    if !status.is_success() {
        let text = response.text().await.unwrap_or_default();
        let text = if text.is_empty() {
            status.canonical_reason().unwrap_or_default().to_owned()
        } else {
            text
        };
        return Err(Error::Auth(format!(
            "OpenAI Codex token {operation} failed ({}): {text}",
            status.as_u16()
        )));
    }
    let invalid = || {
        Error::Auth(format!(
            "Invalid OpenAI Codex token {operation} response: expected nonempty access_token and refresh_token strings and a positive expires_in"
        ))
    };
    let json = success_json(response, invalid).await?;
    let (Some(access), Some(refresh), Some(expires)) = (
        text(&json, "access_token"),
        text(&json, "refresh_token"),
        json["expires_in"].as_f64().and_then(expires_at),
    ) else {
        return Err(invalid());
    };

    Ok(Credential::Oauth {
        access: access.to_owned(),
        refresh: refresh.to_owned(),
        expires,
        headers: BTreeMap::new(),
        base_url: None,
        extra: Map::new(),
    })
}

/// The ChatGPT account id claim of the access token.
pub(crate) fn account_id(token: &str) -> Option<String> {
    claims(token)?[JWT_CLAIM_PATH]["chatgpt_account_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
}

/// The email claim of the access token.
pub(crate) fn email(token: &str) -> Option<String> {
    claims(token)?["https://api.openai.com/profile"]["email"]
        .as_str()
        .map(|email| email.trim().to_lowercase())
        .filter(|email| !email.is_empty())
}

/// The claims of the access token (a JWT), unverified.
fn claims(token: &str) -> Option<Value> {
    let mut parts = token.split('.');
    parts.next()?;
    let payload = parts.next()?;
    parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let payload = URL_SAFE_PAD_INDIFFERENT.decode(payload).ok()?;
    serde_json::from_slice(&payload).ok()
}

/// Splits pasted login input into `(code, state)`: a full redirect URL, `code#state`, a query
/// string containing `code=`, or a raw code. Empty parts count as absent.
fn parse_authorization_input(input: &str) -> (Option<String>, Option<String>) {
    let value = input.trim();
    let non_empty = |part: &str| (!part.is_empty()).then(|| part.to_owned());
    let redirect;
    let query = if value.is_empty() {
        return (None, None);
    } else if let Ok(parsed) = Url::parse(value) {
        redirect = parsed;
        redirect.query().unwrap_or_default()
    } else if value.contains('#') {
        let mut parts = value.split('#');
        return (
            parts.next().and_then(non_empty),
            parts.next().and_then(non_empty),
        );
    } else if value.contains("code=") {
        value.strip_prefix('?').unwrap_or(value)
    } else {
        return (Some(value.to_owned()), None);
    };
    let (mut code, mut state) = (None, None);
    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match &*key {
            "code" if code.is_none() => code = non_empty(&value),
            "state" if state.is_none() => state = non_empty(&value),
            _ => {}
        }
    }
    (code, state)
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::convert::Infallible;
    use std::sync::Mutex;

    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use sha2::{Digest, Sha256};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::yield_now;

    use super::*;

    /// Real time a test may take before the driver gives up, independent of the test clock.
    const WATCHDOG: Duration = Duration::from_secs(20);
    /// Appears only in malformed replies; errors must never echo it.
    const SENTINEL: &str = "SENTINEL";

    /// One request the fake auth server received.
    struct Request {
        /// `POST /path`.
        target: String,
        body: String,
        at: Instant,
    }

    enum Step {
        Reply(String),
        /// Let the login's own timer decide when to poll again.
        Pending(String),
        /// Hold the connection open and advance to the deadline.
        Stall(String, Duration),
    }
    use Step::{Pending, Reply};

    /// Runs `login` against a fake auth server answering `script` in order and repeating its
    /// last step, and returns the outcome with the requests the server read.
    ///
    /// Keep paused time from advancing during real I/O. Once a pending reply is consumed,
    /// let the runtime advance to the login's next timer exactly once. This measures the
    /// actual polling interval rather than prescribing it.
    async fn drive<T, F: Future<Output = T>>(
        script: Vec<Step>,
        login: impl FnOnce(String) -> F,
    ) -> (T, Vec<Request>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let mut log = Vec::new();
        let outcome = {
            let sleeping = Cell::new(None);
            let began = std::time::Instant::now();
            let busy = std::future::poll_fn(|cx| {
                assert!(began.elapsed() < WATCHDOG, "the login stalled");
                if sleeping.get() != Some(Instant::now()) {
                    cx.waker().wake_by_ref();
                }
                std::task::Poll::<Infallible>::Pending
            });
            tokio::select! {
                biased;
                outcome = login(base) => outcome,
                never = serve(&listener, &script, &mut log, &sleeping) => match never {},
                never = busy => match never {},
            }
        };
        (outcome, log)
    }

    async fn serve(
        listener: &TcpListener,
        script: &[Step],
        log: &mut Vec<Request>,
        sleeping: &Cell<Option<Instant>>,
    ) -> Infallible {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let step = &script[log.len().min(script.len() - 1)];
            log.push(read_request(&mut stream).await);
            match step {
                Reply(response) | Pending(response) => {
                    stream.write_all(response.as_bytes()).await.unwrap();
                    if matches!(step, Pending(_)) {
                        // Wait for hyper to consume the reply, then poll the login first
                        // (biased select) so it can enter its sleep before time moves.
                        stream.shutdown().await.unwrap();
                        assert_eq!(stream.read(&mut [0; 1]).await.unwrap(), 0);
                        yield_now().await;
                        sleeping.set(Some(Instant::now()));
                    }
                }
                Step::Stall(sent, after) => {
                    stream.write_all(sent.as_bytes()).await.unwrap();
                    yield_now().await;
                    tokio::time::advance(*after).await;
                    std::future::pending::<()>().await;
                }
            }
        }
    }

    /// Reads one request with a `content-length` body; EOF before its end fails the test.
    async fn read_request(stream: &mut TcpStream) -> Request {
        let mut bytes = Vec::new();
        let mut chunk = [0; 4096];
        let (head, length) = loop {
            if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8(bytes[..end].to_vec()).unwrap();
                let length = head
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    })
                    .unwrap_or(0);
                bytes.drain(..end + 4);
                break (head, length);
            }
            let read = stream.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "EOF in the request head");
            bytes.extend_from_slice(&chunk[..read]);
        };
        while bytes.len() < length {
            let read = stream.read(&mut chunk).await.unwrap();
            assert_ne!(read, 0, "EOF in the request body");
            bytes.extend_from_slice(&chunk[..read]);
        }
        let mut line = head.lines().next().unwrap().split(' ');
        Request {
            target: format!("{} {}", line.next().unwrap(), line.next().unwrap()),
            body: String::from_utf8(bytes).unwrap(),
            at: Instant::now(),
        }
    }

    fn reply(status: u16, body: &str) -> String {
        format!(
            "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    fn start(interval: Value) -> String {
        reply(
            200,
            &json!({"device_auth_id": "device-auth-id", "user_code": "ABCD-1234", "interval": interval})
                .to_string(),
        )
    }

    fn authorized() -> String {
        reply(
            200,
            r#"{"authorization_code":"oauth-code","code_verifier":"device-code-verifier"}"#,
        )
    }

    fn tokens() -> String {
        tokens_expiring(json!(3600.0009))
    }

    fn tokens_expiring(expires_in: Value) -> String {
        reply(
            200,
            &json!({"access_token": "access", "refresh_token": "refresh", "expires_in": expires_in})
                .to_string(),
        )
    }

    fn pending() -> String {
        reply(
            403,
            r#"{"error":{"code":"deviceauth_authorization_pending"}}"#,
        )
    }

    fn slow_down() -> String {
        reply(400, r#"{"error":"slow_down"}"#)
    }

    fn login(auth_base: String) -> CodexLogin {
        CodexLogin {
            http: reqwest::Client::builder()
                .no_proxy()
                .pool_max_idle_per_host(0)
                .build()
                .unwrap(),
            auth_base,
        }
    }

    /// Picks `method`, records what the login showed, and answers a prompt with `paste` of
    /// the opened URL's state.
    struct Scripted {
        method: &'static str,
        paste: Option<fn(&str) -> String>,
        select: Mutex<Option<LoginSelect>>,
        shown: Mutex<Option<DeviceCode>>,
        opened: Mutex<Option<Url>>,
        prompted: Mutex<Option<LoginPrompt>>,
    }

    impl Scripted {
        fn new(method: &'static str) -> Self {
            Scripted {
                method,
                paste: None,
                select: Mutex::default(),
                shown: Mutex::default(),
                opened: Mutex::default(),
                prompted: Mutex::default(),
            }
        }
    }

    #[async_trait]
    impl LoginInteraction for Scripted {
        async fn open_url(&self, url: &str, _: Option<&str>) {
            *self.opened.lock().unwrap() = Some(Url::parse(url).unwrap());
        }
        async fn device_code(&self, code: &DeviceCode) {
            *self.shown.lock().unwrap() = Some(code.clone());
        }
        async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, Error> {
            *self.prompted.lock().unwrap() = Some(prompt.clone());
            let paste = self.paste.ok_or(Error::InputUnavailable)?;
            let opened = self.opened.lock().unwrap().clone().unwrap();
            Ok(paste(&query(&opened)["state"]))
        }
        async fn select(&self, select: &LoginSelect) -> Result<String, Error> {
            *self.select.lock().unwrap() = Some(select.clone());
            Ok(self.method.into())
        }
        async fn progress(&self, _: &str) {}
    }

    fn query(url: &Url) -> BTreeMap<String, String> {
        url.query_pairs().into_owned().collect()
    }

    fn form(request: &Request) -> BTreeMap<String, String> {
        url::form_urlencoded::parse(request.body.as_bytes())
            .into_owned()
            .collect()
    }

    async fn device_login(
        script: Vec<Step>,
    ) -> (Result<Credential, Error>, Vec<Request>, Scripted) {
        let ui = Scripted::new(DEVICE_CODE);
        let (outcome, requests) = drive(script, |base| {
            let ui = &ui;
            async move { login(base).login(ui).await }
        })
        .await;
        (outcome, requests, ui)
    }

    async fn refresh(response: String) -> Result<Credential, Error> {
        let credential = Credential::Oauth {
            access: "old".into(),
            refresh: "old-refresh".into(),
            expires: 0,
            headers: BTreeMap::new(),
            base_url: None,
            extra: Map::new(),
        };
        let (outcome, requests) = drive(vec![Reply(response)], |base| async move {
            login(base).refresh(credential).await
        })
        .await;
        assert_eq!(requests.len(), 1);
        outcome
    }

    fn message(outcome: Result<Credential, Error>) -> String {
        match outcome {
            Err(Error::Auth(message)) => message,
            other => panic!("expected an auth error, got {other:?}"),
        }
    }

    fn expires(credential: &Credential) -> i64 {
        match credential {
            Credential::Oauth { expires, .. } => *expires,
            other => panic!("not an OAuth credential: {other:?}"),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn device_code_login_completes() {
        let before = now_ms();
        let (outcome, requests, ui) = device_login(vec![
            Reply(start(json!(" 5 "))),
            Pending(pending()),
            Reply(authorized()),
            Reply(tokens()),
        ])
        .await;
        let credential = outcome.unwrap();
        let Credential::Oauth {
            access, refresh, ..
        } = &credential
        else {
            panic!("not an OAuth credential");
        };
        assert_eq!((access.as_str(), refresh.as_str()), ("access", "refresh"));
        let lifetime = expires(&credential) - 3_600_000;
        assert!((before..=now_ms()).contains(&lifetime), "{lifetime}");

        let targets: Vec<_> = requests.iter().map(|r| r.target.as_str()).collect();
        assert_eq!(
            targets,
            [
                "POST /api/accounts/deviceauth/usercode",
                "POST /api/accounts/deviceauth/token",
                "POST /api/accounts/deviceauth/token",
                "POST /oauth/token",
            ]
        );
        let json = |index: usize| serde_json::from_str::<Value>(&requests[index].body).unwrap();
        assert_eq!(json(0), json!({"client_id": CLIENT_ID}));
        assert_eq!(
            json(1),
            json!({"device_auth_id": "device-auth-id", "user_code": "ABCD-1234"})
        );
        assert_eq!(
            requests[1].at, requests[0].at,
            "the first poll is immediate"
        );
        assert_eq!(requests[2].at - requests[1].at, Duration::from_secs(5));

        let shown = ui.shown.lock().unwrap().clone().unwrap();
        assert_eq!(shown.user_code, "ABCD-1234");
        let auth_base = shown
            .verification_url
            .strip_suffix("/codex/device")
            .unwrap();
        assert!(auth_base.starts_with("http://127.0.0.1:"), "{auth_base}");
        assert_eq!(shown.expires_in_seconds, Some(900));

        let form = form(&requests[3]);
        assert_eq!(form["grant_type"], "authorization_code");
        assert_eq!(form["code"], "oauth-code");
        assert_eq!(form["code_verifier"], "device-code-verifier");
        assert_eq!(
            form["redirect_uri"],
            format!("{auth_base}/deviceauth/callback")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn device_code_treats_403_and_404_as_pending() {
        // A 0 interval polls at the 1s floor, and 403/404 stay pending whatever their body.
        let (outcome, requests, _) = device_login(vec![
            Reply(start(json!(0))),
            Pending(reply(403, "")),
            Pending(reply(404, r#"{"error":"slow_down"}"#)),
            Reply(authorized()),
            Reply(tokens()),
        ])
        .await;
        outcome.unwrap();
        assert_eq!(requests.len(), 5);
        assert_eq!(requests[3].at - requests[1].at, Duration::from_secs(2));
    }

    #[tokio::test(start_paused = true)]
    async fn device_code_slow_down_lengthens_the_interval() {
        let (outcome, requests, _) = device_login(vec![
            Reply(start(json!(1))),
            Pending(slow_down()),
            Pending(pending()),
            Reply(authorized()),
            Reply(tokens()),
        ])
        .await;
        outcome.unwrap();
        assert_eq!(requests[2].at - requests[1].at, Duration::from_secs(6));
        assert_eq!(requests[3].at - requests[2].at, Duration::from_secs(6));
    }

    #[tokio::test(start_paused = true)]
    async fn device_code_times_out_after_fifteen_minutes() {
        let began = Instant::now();
        let (outcome, requests, _) =
            device_login(vec![Reply(start(json!("300"))), Pending(pending())]).await;
        assert_eq!(message(outcome), TIMEOUT_MESSAGE);
        assert_eq!(requests.len(), 4, "polls at 0, 300 and 600 seconds");
        assert_eq!(began.elapsed(), DEVICE_CODE_TIMEOUT);

        let began = Instant::now();
        let (outcome, requests, _) =
            device_login(vec![Reply(start(json!("300"))), Pending(slow_down())]).await;
        assert_eq!(message(outcome), SLOW_DOWN_TIMEOUT_MESSAGE);
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[2].at - began, Duration::from_secs(305));
        assert_eq!(requests[3].at - began, Duration::from_secs(615));
        assert_eq!(began.elapsed(), DEVICE_CODE_TIMEOUT);
    }

    #[tokio::test(start_paused = true)]
    async fn device_code_stalled_polls_expire_at_the_deadline() {
        let head = |status: u16| {
            let full = reply(status, r#"{"authorization_code":"oauth-code"}"#);
            full[..full.find("\r\n\r\n").unwrap() + 10].to_owned()
        };
        let stall = |sent: String, seconds| Step::Stall(sent, Duration::from_secs(seconds));
        let cases = [
            (vec![stall(String::new(), 900)], TIMEOUT_MESSAGE),
            (vec![stall("HTTP/1.1 200".into(), 900)], TIMEOUT_MESSAGE),
            (vec![stall(head(200), 900)], TIMEOUT_MESSAGE),
            (vec![stall(head(500), 900)], TIMEOUT_MESSAGE),
            (
                vec![Pending(slow_down()), stall(String::new(), 894)],
                SLOW_DOWN_TIMEOUT_MESSAGE,
            ),
            (
                vec![Pending(slow_down()), stall(head(200), 894)],
                SLOW_DOWN_TIMEOUT_MESSAGE,
            ),
            // A failure that is ready only after the deadline still reads as expiry.
            (vec![stall(reply(500, "boom"), 900)], TIMEOUT_MESSAGE),
        ];
        for (polls, expected) in cases {
            let began = Instant::now();
            let script = std::iter::once(Reply(start(json!(1))))
                .chain(polls)
                .collect();
            let (outcome, requests, _) = device_login(script).await;
            assert_eq!(message(outcome), expected);
            assert_eq!(began.elapsed(), DEVICE_CODE_TIMEOUT);
            assert!(requests.len() <= 3);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn device_code_reports_poll_failures_with_the_body() {
        let (outcome, _, _) =
            device_login(vec![Reply(start(json!(1))), Reply(reply(500, "boom"))]).await;
        assert_eq!(
            message(outcome),
            "OpenAI Codex device auth failed with status 500: boom"
        );
    }

    #[tokio::test]
    async fn device_code_start_404_explains() {
        let (outcome, _, ui) = device_login(vec![Reply(reply(404, ""))]).await;
        assert!(message(outcome).contains("not enabled"));
        assert!(ui.shown.lock().unwrap().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn malformed_device_replies_name_the_fields_not_the_body() {
        let start_invalid = "Invalid OpenAI Codex device code response: expected nonempty device_auth_id and user_code strings and a nonnegative interval";
        let starts = [
            json!({"device_auth_id": SENTINEL, "interval": 5}),
            json!({"device_auth_id": SENTINEL, "user_code": 5, "interval": 5}),
            json!({"device_auth_id": SENTINEL, "user_code": "", "interval": 5}),
            json!({"device_auth_id": SENTINEL, "user_code": SENTINEL, "interval": "soon"}),
            json!({"device_auth_id": SENTINEL, "user_code": SENTINEL, "interval": -1}),
            json!(SENTINEL),
        ];
        for body in starts {
            let (outcome, _, _) = device_login(vec![Reply(reply(200, &body.to_string()))]).await;
            assert_eq!(message(outcome), start_invalid, "{body}");
        }
        let (outcome, _, _) = device_login(vec![Reply(reply(200, "{SENTINEL"))]).await;
        assert_eq!(message(outcome), start_invalid);

        let poll_invalid = "Invalid OpenAI Codex device auth token response: expected nonempty authorization_code and code_verifier strings";
        let polls = [
            json!({"authorization_code": SENTINEL}),
            json!({"authorization_code": SENTINEL, "code_verifier": 7}),
            json!({"authorization_code": "", "code_verifier": SENTINEL}),
        ];
        for body in polls {
            let (outcome, requests, _) = device_login(vec![
                Reply(start(json!(1))),
                Reply(reply(200, &body.to_string())),
            ])
            .await;
            assert_eq!(message(outcome), poll_invalid, "{body}");
            assert_eq!(requests.len(), 2, "no exchange");
        }
    }

    #[tokio::test]
    async fn token_replies_need_both_tokens_and_a_representable_lifetime() {
        for operation in ["exchange", "refresh"] {
            let invalid = format!(
                "Invalid OpenAI Codex token {operation} response: expected nonempty access_token and refresh_token strings and a positive expires_in"
            );
            // Overflows only once added to the current time.
            let near_max = (i64::MAX - 1_000_000_000_000) as f64 / 1000.0;
            let bodies = [
                json!({"access_token": SENTINEL, "expires_in": 3600}),
                json!({"access_token": SENTINEL, "refresh_token": 1, "expires_in": 3600}),
                json!({"access_token": "", "refresh_token": SENTINEL, "expires_in": 3600}),
                json!({"access_token": SENTINEL, "refresh_token": SENTINEL, "expires_in": "3600"}),
                json!({"access_token": SENTINEL, "refresh_token": SENTINEL, "expires_in": 1e300}),
                json!({"access_token": SENTINEL, "refresh_token": SENTINEL, "expires_in": near_max}),
                json!({"access_token": SENTINEL, "refresh_token": SENTINEL, "expires_in": 0}),
                json!({"access_token": SENTINEL, "refresh_token": SENTINEL, "expires_in": -5}),
                json!({"access_token": SENTINEL, "refresh_token": SENTINEL, "expires_in": 0.0009}),
            ];
            for body in bodies {
                let response = reply(200, &body.to_string());
                let outcome = if operation == "refresh" {
                    refresh(response).await
                } else {
                    device_login(vec![
                        Reply(start(json!(1))),
                        Reply(authorized()),
                        Reply(response),
                    ])
                    .await
                    .0
                };
                assert_eq!(message(outcome), invalid, "{body}");
            }
        }

        let before = now_ms();
        let credential = refresh(tokens_expiring(json!(1.2349))).await.unwrap();
        let lifetime = expires(&credential) - 1234;
        assert!((before..=now_ms()).contains(&lifetime), "{lifetime}");

        assert_eq!(
            message(refresh(reply(401, "denied")).await),
            "OpenAI Codex token refresh failed (401): denied"
        );
    }

    #[tokio::test]
    async fn browser_paste_exchanges_the_code_with_the_authorize_pkce() {
        async fn browser(
            paste: fn(&str) -> String,
        ) -> (Result<Credential, Error>, Vec<Request>, Scripted) {
            let mut ui = Scripted::new(BROWSER);
            ui.paste = Some(paste);
            let (outcome, requests) = drive(vec![Reply(tokens())], |base| {
                let ui = &ui;
                async move { login(base).login(ui).await }
            })
            .await;
            (outcome, requests, ui)
        }

        let pastes: [fn(&str) -> String; 3] = [
            |state| format!("{REDIRECT_URI}?code=pasted-code&state={state}"),
            |state| format!("pasted-code#{state}"),
            |_| " pasted-code ".into(),
        ];
        for paste in pastes {
            let (outcome, requests, ui) = browser(paste).await;
            outcome.unwrap();
            assert!(ui.prompted.lock().unwrap().as_ref().unwrap().secret);
            let opened = ui.opened.lock().unwrap().clone().unwrap();
            assert_eq!(opened.path(), "/oauth/authorize");
            let authorize = query(&opened);
            assert_eq!(authorize["redirect_uri"], REDIRECT_URI);
            assert_eq!(authorize["code_challenge_method"], "S256");

            let [request] = &requests[..] else {
                panic!("expected one token request");
            };
            assert_eq!(request.target, "POST /oauth/token");
            let form = form(request);
            assert_eq!(form["grant_type"], "authorization_code");
            assert_eq!(form["client_id"], CLIENT_ID);
            assert_eq!(form["code"], "pasted-code");
            assert_eq!(form["redirect_uri"], authorize["redirect_uri"]);
            assert_eq!(
                URL_SAFE_NO_PAD.encode(Sha256::digest(form["code_verifier"].as_bytes())),
                authorize["code_challenge"]
            );
        }

        let (outcome, requests, _) = browser(|_| "pasted-code#other-state".into()).await;
        assert_eq!(message(outcome), "State mismatch");
        assert!(requests.is_empty());
    }

    #[tokio::test]
    async fn login_method_selection() {
        let ui = Scripted::new("nope");
        let outcome = login("http://127.0.0.1:1".into()).login(&ui).await;
        assert_eq!(message(outcome), "Unknown OpenAI Codex login method: nope");
        let select = ui.select.lock().unwrap().clone().unwrap();
        assert_eq!(select.default.as_deref(), Some(BROWSER));
        let ids: Vec<_> = select.options.iter().map(|o| o.id.as_str()).collect();
        assert_eq!(ids, [BROWSER, DEVICE_CODE]);
    }
}
