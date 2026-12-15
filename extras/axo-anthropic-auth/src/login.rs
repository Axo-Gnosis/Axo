//! Hosted Claude subscription OAuth: a browser login that catches the redirect on a loopback
//! port (or takes the pasted redirect), and a copy-code login for a browser elsewhere. Tokens
//! and pasted responses stay on the selected host.

use std::time::Duration;

use async_trait::async_trait;
use axo_oauth::{Callback, Received, redirect_or_paste};
use serde_json::{Value, json};
use tokio::time::Instant;
use url::Url;

use axo_ai::{
    Credential, Error, LoginInteraction, LoginOption, LoginPrompt, LoginSelect, ModelAuth,
    ProviderLogin, now_ms,
};

const CLIENT_ID: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";
const AUTHORIZE_URL: &str = "https://claude.ai/oauth/authorize";
const TOKEN_URL: &str = "https://platform.claude.com/v1/oauth/token";
const COPY_CODE_REDIRECT_URI: &str = "https://platform.claude.com/oauth/code/callback";
/// Preferred so the port can be forwarded over SSH; Anthropic accepts any loopback port.
const CALLBACK_PORT: u16 = 53692;
const CALLBACK_PATH: &str = "/callback";
const SCOPE: &str = "org:create_api_key user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload";
const BROWSER: &str = "browser";
const COPY_CODE: &str = "copy_code";
const TOKEN_TIMEOUT: Duration = Duration::from_secs(15);
const LOGIN_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// Dedicated pool shared by OAuth and subscription Messages, never the injected API client.
pub(crate) fn client() -> Result<reqwest::Client, Error> {
    reqwest::Client::builder()
        .user_agent(concat!("axo/", env!("CARGO_PKG_VERSION")))
        .pool_idle_timeout(Duration::from_secs(90))
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .build()
        .map_err(|_| failure("client", "initialization failed"))
}

pub(crate) struct AnthropicAuthLogin {
    pub(crate) http: reqwest::Client,
}

impl AnthropicAuthLogin {
    /// One login attempt. The selected method only picks the redirect, the optional loopback
    /// server and the wording; both then share one verifier/state pair, prompt and exchange.
    ///
    /// Browser login: the redirect lands on a loopback server on the first free port of
    /// `ports`, or the user pastes the final redirect URL (or `code#state`) when the browser
    /// runs elsewhere; when no port binds it still names the preferred localhost redirect and
    /// waits for the paste. Copy-code login: Anthropic shows `code#state` on its hosted
    /// redirect page and the user pastes it.
    ///
    /// Every UI call and the exchange sit inside the attempt lifetime: dropping this future
    /// also drops the prompt, the loopback server and any in-flight exchange, so no detached
    /// work can save tokens.
    async fn authorize(
        &self,
        interaction: &dyn LoginInteraction,
        deadline: Instant,
        ports: &[u16],
    ) -> Result<Credential, Error> {
        tokio::time::timeout_at(deadline, async {
            let option = |id: &str, label: &str| LoginOption {
                id: id.into(),
                label: label.into(),
            };
            let method = interaction
                .select(&LoginSelect {
                    message: "Select Claude login method:".into(),
                    options: vec![
                        option(BROWSER, "Browser login (default)"),
                        option(COPY_CODE, "Copy code login (headless)"),
                    ],
                    default: Some(BROWSER.into()),
                })
                .await?;
            let (callback, redirect_uri, instructions, message) = match method.as_str() {
                BROWSER => {
                    let callback = Callback::bind("Claude", CALLBACK_PATH, ports).await;
                    let port = callback.as_ref().map_or(CALLBACK_PORT, Callback::port);
                    (
                        callback,
                        format!("http://localhost:{port}{CALLBACK_PATH}"),
                        "Complete login in your browser. If the browser is on another machine, paste the final redirect URL here.",
                        "Paste the redirect URL or the authorization code (code#state)",
                    )
                }
                COPY_CODE => (
                    None,
                    COPY_CODE_REDIRECT_URI.to_owned(),
                    "Complete login in your browser, then copy the code shown and paste it here.",
                    "Paste the authorization code (code#state)",
                ),
                _ => return Err(failure("login", "unknown login method")),
            };
            // Independent of the verifier, which pi reuses as the state.
            let (pkce, state) = (axo_oauth::pkce(), axo_oauth::random_token());
            let url = authorization_url(&pkce.challenge, &state, &redirect_uri);
            interaction.open_url(url.as_str(), Some(instructions)).await;
            let prompt = LoginPrompt {
                message: message.into(),
                placeholder: None,
                secret: true,
            };
            let code = match redirect_or_paste(callback.as_ref(), &state, interaction, &prompt)
                .await?
            {
                Received::Callback(code) => code,
                Received::Pasted(input) => {
                    authorization_code(&input, &state, &redirect_uri, deadline)?
                }
            };
            self.exchange(interaction, &code, &state, &pkce.verifier, &redirect_uri)
                .await
        })
        .await
        .map_err(|_| failure("login", "attempt expired"))?
    }

    async fn exchange(
        &self,
        interaction: &dyn LoginInteraction,
        code: &str,
        state: &str,
        verifier: &str,
        redirect_uri: &str,
    ) -> Result<Credential, Error> {
        interaction
            .progress("Exchanging authorization code for tokens...")
            .await;
        self.token(
            "exchange",
            json!({
                "grant_type": "authorization_code",
                "client_id": CLIENT_ID,
                "redirect_uri": redirect_uri,
                "code": code,
                "state": state,
                "code_verifier": verifier,
            }),
            None,
        )
        .await
    }

    async fn token(
        &self,
        operation: &str,
        body: Value,
        old_refresh: Option<&str>,
    ) -> Result<Credential, Error> {
        // Do not use the Messages retry helper: authorization codes are single-use.
        let response = self
            .http
            .post(TOKEN_URL)
            .timeout(TOKEN_TIMEOUT)
            .json(&body)
            .send()
            .await
            .map_err(|_| failure(operation, "request failed or timed out"))?;
        let status = response.status();
        if !status.is_success() {
            return Err(failure(
                operation,
                &format!("failed (HTTP {})", status.as_u16()),
            ));
        }
        let payload: Value = response
            .json()
            .await
            .map_err(|_| failure(operation, "invalid response or timed out"))?;
        credential(payload, old_refresh, now_ms(), operation)
    }
}

#[async_trait]
impl ProviderLogin for AnthropicAuthLogin {
    async fn login(&self, interaction: &dyn LoginInteraction) -> Result<Credential, Error> {
        self.authorize(
            interaction,
            Instant::now() + LOGIN_TIMEOUT,
            &[CALLBACK_PORT, 0],
        )
        .await
    }

    async fn refresh(&self, credential: Credential) -> Result<Credential, Error> {
        let Credential::Oauth { refresh, .. } = credential else {
            return Err(failure("refresh", "requires an OAuth credential"));
        };
        if refresh.trim().is_empty() {
            return Err(failure("refresh", "missing refresh token"));
        }
        self.token(
            "refresh",
            json!({
                "grant_type": "refresh_token",
                "client_id": CLIENT_ID,
                "refresh_token": refresh,
            }),
            Some(&refresh),
        )
        .await
    }

    /// The access token as a bearer `authorization` header; no API key, so axo's Anthropic
    /// adapter sends no `x-api-key`.
    fn auth(&self, credential: &Credential) -> Result<ModelAuth, Error> {
        let Credential::Oauth { access, .. } = credential else {
            return Err(failure("sign-in", "requires an OAuth credential"));
        };
        Ok(ModelAuth {
            headers: [("authorization".to_owned(), format!("Bearer {access}"))].into(),
            ..ModelAuth::default()
        })
    }
}

fn authorization_url(challenge: &str, state: &str, redirect_uri: &str) -> Url {
    let mut url = Url::parse(AUTHORIZE_URL).expect("fixed authorization URL");
    url.query_pairs_mut()
        .append_pair("code", "true")
        .append_pair("client_id", CLIENT_ID)
        .append_pair("response_type", "code")
        .append_pair("redirect_uri", redirect_uri)
        .append_pair("scope", SCOPE)
        .append_pair("code_challenge", challenge)
        .append_pair("code_challenge_method", "S256")
        .append_pair("state", state);
    url
}

fn authorization_code(
    input: &str,
    expected_state: &str,
    redirect_uri: &str,
    deadline: Instant,
) -> Result<String, Error> {
    let invalid = || failure("login", "invalid authorization response or state mismatch");
    if Instant::now() >= deadline {
        return Err(failure("login", "attempt expired"));
    }
    let input = input.trim();
    let (code, state) = if input.starts_with("https://") || input.starts_with("http://localhost:") {
        let url = Url::parse(input).map_err(|_| invalid())?;
        // Exact redirect, not just the same origin. Reject credentials and fragments.
        if input.split_once('?').map(|(base, _)| base) != Some(redirect_uri)
            || url.fragment().is_some()
        {
            return Err(invalid());
        }
        let mut code = None;
        let mut state = None;
        for (key, value) in url.query_pairs() {
            let target = match key.as_ref() {
                "code" => &mut code,
                "state" => &mut state,
                _ => return Err(invalid()),
            };
            if target.replace(value.into_owned()).is_some() {
                return Err(invalid());
            }
        }
        (code.ok_or_else(invalid)?, state.ok_or_else(invalid)?)
    } else {
        let (code, state) = input.split_once('#').ok_or_else(invalid)?;
        if code.contains([':', '/', '?', '&']) || state.contains('#') {
            return Err(invalid());
        }
        (code.to_owned(), state.to_owned())
    };
    if code.trim().is_empty()
        || code.chars().any(char::is_whitespace)
        || state.is_empty()
        || state != expected_state
    {
        return Err(invalid());
    }
    Ok(code)
}

fn credential(
    payload: Value,
    old_refresh: Option<&str>,
    now: i64,
    operation: &str,
) -> Result<Credential, Error> {
    let invalid = || failure(operation, "invalid token payload");
    let object = payload.as_object().ok_or_else(invalid)?;
    let access = object
        .get("access_token")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(invalid)?;
    // Only absence permits retaining the old token; explicit null/blank is an error.
    let refresh = match object.get("refresh_token") {
        Some(value) => value.as_str(),
        None => old_refresh,
    }
    .filter(|s| !s.trim().is_empty())
    .ok_or_else(invalid)?;
    let expires = object
        .get("expires_in")
        .and_then(Value::as_i64)
        .filter(|seconds| *seconds > 0)
        .and_then(|seconds| seconds.checked_mul(1000))
        .and_then(|millis| now.checked_add(millis))
        .ok_or_else(invalid)?;
    Ok(Credential::Oauth {
        access: access.into(),
        refresh: refresh.into(),
        expires,
        headers: Default::default(),
        base_url: None,
        extra: Default::default(),
    })
}

fn failure(operation: &str, reason: &str) -> Error {
    Error::Auth(format!("Claude subscription {operation}: {reason}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PROVIDER;
    use axo_ai::{
        CredentialStore, DeviceCode, FileCredentialStore, LoginSelect, Models, ModelsConfig,
        ModelsOptions,
    };
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::sync::Notify;

    #[test]
    fn anthropic_auth_authorization_state_and_callback() {
        let deadline = Instant::now() + LOGIN_TIMEOUT;
        let hosted = COPY_CODE_REDIRECT_URI;
        let local = "http://localhost:53692/callback";
        for (input, redirect_uri) in [
            ("code#state".to_owned(), hosted),
            (format!("{hosted}?code=code&state=state"), hosted),
            (format!("{local}?code=code&state=state"), local),
        ] {
            assert_eq!(
                authorization_code(&input, "state", redirect_uri, deadline).unwrap(),
                "code"
            );
        }
        let rejected_hosted = [
            "code",
            "code#",
            "#state",
            "code#wrong",
            "code#state#state",
            "http://platform.claude.com/oauth/code/callback?code=code&state=state",
            "https://evil.test/?code=code&state=state",
            "https://platform.claude.com/oauth/code/callback/other?code=code&state=state",
            "https://console.anthropic.com/oauth/code/callback?code=code&state=state",
        ]
        .into_iter()
        .map(str::to_owned)
        .chain([
            format!("{hosted}?code=code"),
            format!("{hosted}?code=code&state=state&state=state"),
            format!("{hosted}?code=code&code=code&state=state"),
            format!("{hosted}?code=code&state=state#fragment"),
            format!("{hosted}?code=&state=state"),
            format!("{local}?code=code&state=state"),
        ])
        .map(|input| (input, hosted));
        let rejected_local = [
            "http://localhost:1/callback?code=code&state=state",
            "http://127.0.0.1:53692/callback?code=code&state=state",
            "https://platform.claude.com/oauth/code/callback?code=code&state=state",
        ]
        .into_iter()
        .map(|input| (input.to_owned(), local));
        for (input, redirect_uri) in rejected_hosted.chain(rejected_local) {
            let error = authorization_code(&input, "state", redirect_uri, deadline)
                .unwrap_err()
                .to_string();
            assert!(!error.contains(&input));
        }
        assert!(authorization_code("code#state", "state", hosted, Instant::now()).is_err());
        let url = authorization_url("challenge", "independent-state", hosted);
        let pairs: std::collections::HashMap<_, _> = url.query_pairs().collect();
        assert_eq!(pairs["state"], "independent-state");
        assert_eq!(pairs["redirect_uri"], hosted);
        assert_eq!(pairs["code_challenge"], "challenge");
        assert_eq!(pairs["code_challenge_method"], "S256");
        assert_eq!(pairs["scope"], SCOPE);
    }

    /// The values `extras/upstream-sync.md` records; a change here needs a ledger edit.
    #[test]
    fn scopes_and_endpoints_match_the_ledger() {
        assert_eq!(
            SCOPE,
            "org:create_api_key user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload"
        );
        assert_eq!(TOKEN_URL, "https://platform.claude.com/v1/oauth/token");
        assert_eq!(
            COPY_CODE_REDIRECT_URI,
            "https://platform.claude.com/oauth/code/callback"
        );
    }

    #[test]
    fn anthropic_auth_expiry_and_refresh_rotation() {
        let payload =
            json!({"access_token":"access", "refresh_token":"rotated", "expires_in":3600});
        let Credential::Oauth {
            refresh, expires, ..
        } = credential(payload.clone(), Some("old"), 1234, "test").unwrap()
        else {
            panic!()
        };
        assert_eq!(refresh, "rotated");
        assert_eq!(expires, 3_601_234);
        let mut missing = payload.clone();
        missing.as_object_mut().unwrap().remove("refresh_token");
        let Credential::Oauth { refresh, .. } =
            credential(missing.clone(), Some("old"), 0, "test").unwrap()
        else {
            panic!()
        };
        assert_eq!(refresh, "old");
        assert!(credential(missing, None, 0, "test").is_err());
        for value in [Value::Null, json!(""), json!(" "), json!(false)] {
            let mut invalid = payload.clone();
            invalid["refresh_token"] = value;
            assert!(credential(invalid, Some("old"), 0, "test").is_err());
        }
        for value in [
            json!(0),
            json!(-1),
            json!(1.5),
            json!("3600"),
            json!(i64::MAX),
        ] {
            let mut invalid = payload.clone();
            invalid["expires_in"] = value;
            assert!(credential(invalid, None, 0, "test").is_err());
        }
        assert!(credential(payload.clone(), None, i64::MAX, "test").is_err());
        for value in [Value::Null, json!(""), json!(" ")] {
            let mut invalid = payload.clone();
            invalid["access_token"] = value;
            assert!(credential(invalid, None, 0, "test").is_err());
        }
    }

    struct HangingUi {
        prompted: AtomicBool,
        dropped: AtomicBool,
        hang_open: bool,
        reply: Option<&'static str>,
        method: &'static str,
    }

    impl Default for HangingUi {
        fn default() -> Self {
            HangingUi {
                prompted: AtomicBool::default(),
                dropped: AtomicBool::default(),
                hang_open: false,
                reply: None,
                method: COPY_CODE,
            }
        }
    }

    struct PromptGuard<'a>(&'a AtomicBool);
    impl Drop for PromptGuard<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl LoginInteraction for HangingUi {
        async fn open_url(&self, url: &str, _: Option<&str>) {
            assert!(url.starts_with(AUTHORIZE_URL));
            if self.hang_open {
                std::future::pending::<()>().await;
            }
        }
        async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, Error> {
            assert!(prompt.secret);
            if let Some(reply) = self.reply {
                return Ok(reply.into());
            }
            self.prompted.store(true, Ordering::SeqCst);
            let _guard = PromptGuard(&self.dropped);
            std::future::pending().await
        }
        async fn device_code(&self, _: &DeviceCode) {
            panic!("not a device flow")
        }
        async fn select(&self, select: &LoginSelect) -> Result<String, Error> {
            assert_eq!(select.default.as_deref(), Some(BROWSER));
            Ok(self.method.into())
        }
        async fn progress(&self, _: &str) {}
    }

    #[tokio::test]
    async fn anthropic_auth_unknown_method_fails() {
        let login = AnthropicAuthLogin { http: dead_proxy() };
        let ui = HangingUi {
            method: "other",
            ..Default::default()
        };
        let error = login.login(&ui).await.unwrap_err().to_string();
        assert_eq!(error, "Claude subscription login: unknown login method");
    }

    /// A test-only dead proxy prevents external traffic even if validation regresses.
    fn dead_proxy() -> reqwest::Client {
        reqwest::Client::builder()
            .proxy(reqwest::Proxy::all("http://127.0.0.1:0").unwrap())
            .build()
            .unwrap()
    }

    /// A scripted login UI: `select` picks `method`; `open_url` stores the redirect URI and
    /// state of the authorize URL and notifies `opened`; `prompt` answers with
    /// `paste(redirect_uri, state)`, or `InputUnavailable` when it gives `None`.
    struct BrowserUi {
        method: &'static str,
        opened: Mutex<Option<(String, String)>>,
        notify: Notify,
        paste: fn(&str, &str) -> Option<String>,
        exchanging: AtomicBool,
    }

    impl BrowserUi {
        fn new(method: &'static str, paste: fn(&str, &str) -> Option<String>) -> Self {
            BrowserUi {
                method,
                opened: Mutex::default(),
                notify: Notify::new(),
                paste,
                exchanging: AtomicBool::default(),
            }
        }

        /// The redirect URI and state, once `open_url` ran.
        async fn opened(&self) -> (String, String) {
            self.notify.notified().await;
            self.opened.lock().unwrap().clone().unwrap()
        }
    }

    #[async_trait]
    impl LoginInteraction for BrowserUi {
        async fn open_url(&self, url: &str, _: Option<&str>) {
            let url = Url::parse(url).unwrap();
            let pairs: std::collections::HashMap<_, _> = url.query_pairs().collect();
            *self.opened.lock().unwrap() = Some((
                pairs["redirect_uri"].to_string(),
                pairs["state"].to_string(),
            ));
            self.notify.notify_one();
        }
        async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, Error> {
            assert!(prompt.secret);
            let (redirect_uri, state) = self.opened.lock().unwrap().clone().unwrap();
            (self.paste)(&redirect_uri, &state).ok_or(Error::InputUnavailable)
        }
        async fn device_code(&self, _: &DeviceCode) {
            panic!("not a device flow")
        }
        async fn select(&self, select: &LoginSelect) -> Result<String, Error> {
            assert_eq!(select.default.as_deref(), Some(BROWSER));
            Ok(self.method.into())
        }
        async fn progress(&self, _: &str) {
            self.exchanging.store(true, Ordering::SeqCst);
        }
    }

    /// GETs a `http://localhost:<port>` redirect as a browser would, pinned to `127.0.0.1`
    /// with no proxy or redirects; returns the status code.
    async fn browser_get(redirect: &str) -> u16 {
        let mut url = Url::parse(redirect).unwrap();
        url.set_host(Some("127.0.0.1")).unwrap();
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        client.get(url).send().await.unwrap().status().as_u16()
    }

    const EXCHANGE_FAILED: &str = "Claude subscription exchange: request failed or timed out";
    const MISMATCH: &str = "invalid authorization response or state mismatch";

    fn deadline() -> Instant {
        Instant::now() + LOGIN_TIMEOUT
    }

    #[tokio::test]
    async fn browser_login_completes_on_the_redirect_without_input() {
        let login = AnthropicAuthLogin { http: dead_proxy() };
        let ui = BrowserUi::new(BROWSER, |_, _| None);
        let redirect = async {
            let (redirect_uri, state) = ui.opened().await;
            assert!(redirect_uri.starts_with("http://localhost:"));
            assert_ne!(redirect_uri, "http://localhost:0/callback");
            let wrong = browser_get(&format!("{redirect_uri}?code=c&state=wrong")).await;
            assert!(!ui.exchanging.load(Ordering::SeqCst));
            let right = browser_get(&format!("{redirect_uri}?code=c&state={state}")).await;
            (wrong, right)
        };
        let (outcome, statuses) = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::join!(login.authorize(&ui, deadline(), &[0]), redirect)
        })
        .await
        .expect("the callback settles the login");
        assert_eq!(outcome.unwrap_err().to_string(), EXCHANGE_FAILED);
        assert_eq!(statuses, (400, 200));
        assert!(ui.exchanging.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn pasted_redirects_reach_the_exchange() {
        let login = AnthropicAuthLogin { http: dead_proxy() };
        // `&[]` forces the bind failure: the localhost redirect stays, served by paste only.
        let cases: [(&str, &[u16], Option<&str>); 3] = [
            (BROWSER, &[0], None),
            (BROWSER, &[], Some("http://localhost:53692/callback")),
            (COPY_CODE, &[0], Some(COPY_CODE_REDIRECT_URI)),
        ];
        let pastes: [fn(&str, &str) -> Option<String>; 2] = [
            |redirect_uri, state| Some(format!("{redirect_uri}?code=c&state={state}")),
            |_, state| Some(format!("c#{state}")),
        ];
        for (method, ports, expected) in cases {
            for paste in pastes {
                let ui = BrowserUi::new(method, paste);
                let error = login.authorize(&ui, deadline(), ports).await.unwrap_err();
                assert_eq!(error.to_string(), EXCHANGE_FAILED, "{method} {ports:?}");
                let (redirect_uri, _) = ui.opened.lock().unwrap().clone().unwrap();
                match expected {
                    Some(expected) => assert_eq!(redirect_uri, expected),
                    None => assert!(redirect_uri.starts_with("http://localhost:")),
                }
            }
        }
    }

    #[tokio::test]
    async fn pasted_state_mismatch_never_exchanges() {
        let login = AnthropicAuthLogin { http: dead_proxy() };
        let cases: [(&str, &[u16]); 3] = [(BROWSER, &[0]), (BROWSER, &[]), (COPY_CODE, &[])];
        for (method, ports) in cases {
            let ui = BrowserUi::new(method, |redirect_uri, _| {
                Some(format!("{redirect_uri}?code=c&state=wrong"))
            });
            let error = login.authorize(&ui, deadline(), ports).await.unwrap_err();
            assert!(error.to_string().contains(MISMATCH), "{error}");
            assert!(!ui.exchanging.load(Ordering::SeqCst));
        }
    }

    #[tokio::test]
    async fn no_input_and_no_callback_is_unavailable() {
        let login = AnthropicAuthLogin { http: dead_proxy() };
        for method in [BROWSER, COPY_CODE] {
            let ui = BrowserUi::new(method, |_, _| None);
            let outcome = login.authorize(&ui, deadline(), &[]).await;
            assert!(
                matches!(outcome, Err(Error::InputUnavailable)),
                "{method}: {outcome:?}"
            );
        }
    }

    #[tokio::test]
    async fn anthropic_auth_invalid_state_rejected_before_exchange() {
        let login = AnthropicAuthLogin { http: dead_proxy() };
        for reply in ["secret-code", "secret-code#wrong-state"] {
            let ui = HangingUi {
                reply: Some(reply),
                ..Default::default()
            };
            let error = login.login(&ui).await.unwrap_err().to_string();
            assert!(error.contains(MISMATCH));
            assert!(!error.contains("secret-code"));
        }
    }

    #[tokio::test]
    async fn anthropic_auth_expiration_covers_async_ui() {
        let login = AnthropicAuthLogin {
            http: client().unwrap(),
        };
        for hang_open in [false, true] {
            let ui = HangingUi {
                hang_open,
                ..Default::default()
            };
            let error = login
                .authorize(&ui, Instant::now(), &[0])
                .await
                .unwrap_err();
            assert!(error.to_string().contains("expired"));
            assert_eq!(ui.prompted.load(Ordering::SeqCst), !hang_open);
            assert_eq!(ui.dropped.load(Ordering::SeqCst), !hang_open);
        }
    }

    #[tokio::test]
    async fn anthropic_auth_cancelled_login_drops_prompt_without_store() {
        for method in [COPY_CODE, BROWSER] {
            let dir = tempfile::tempdir().unwrap();
            let store = Arc::new(FileCredentialStore::new(dir.path().join("auth.json")));
            let models = Models::load(ModelsOptions {
                cache_dir: None,
                extended_context: false,
                config: ModelsConfig::default(),
                credentials: store.clone(),
                http_client: None,
                websocket_client: None,
            })
            .await
            .unwrap();
            models
                .register("axo-extras", crate::provider().unwrap())
                .unwrap();
            let ui = HangingUi {
                method,
                ..Default::default()
            };
            let slot = models.credential_slot(PROVIDER).unwrap();
            {
                let mut future = Box::pin(models.login(PROVIDER, &ui));
                assert!(matches!(
                    futures::poll!(&mut future),
                    std::task::Poll::Pending
                ));
                assert!(ui.prompted.load(Ordering::SeqCst), "{method}");
            }
            assert!(ui.dropped.load(Ordering::SeqCst), "{method}");
            assert_eq!(store.get(&slot).await.unwrap(), None);
            assert!(!dir.path().join("auth.json").exists());
        }
    }

    #[tokio::test]
    async fn anthropic_auth_client_does_not_follow_redirects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            let _ = socket.read(&mut buf).await.unwrap();
            socket.write_all(format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {url}/redirected\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        };
        // Exercise the production pool's policy without adding any endpoint injection seam.
        let http = client().unwrap();
        let request = http.post(&url).timeout(Duration::from_secs(1)).send();
        let (_, response) = tokio::join!(server, request);
        assert_eq!(
            response.unwrap().status(),
            reqwest::StatusCode::TEMPORARY_REDIRECT
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), listener.accept())
                .await
                .is_err()
        );
    }
}
