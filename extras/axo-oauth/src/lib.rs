//! Login plumbing shared by axo-extras providers: a PKCE pair, the loopback server a browser
//! login redirects to, and the race between that redirect and a pasted answer.
//!
//! Port of pi `auth/oauth/pkce.ts` and `callback-server.ts`.

use std::pin::pin;
use std::time::Duration;

use axo_ai::{Error, LoginInteraction, LoginPrompt};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use url::Url;

/// A PKCE verifier and its S256 challenge, both base64url without padding.
#[derive(Debug, Clone)]
pub struct Pkce {
    pub verifier: String,
    pub challenge: String,
}

/// 32 random bytes, base64url without padding: a PKCE verifier, or an OAuth state drawn
/// independently of it.
pub fn random_token() -> String {
    URL_SAFE_NO_PAD.encode(rand::random::<[u8; 32]>())
}

/// A fresh [`random_token`] as the verifier.
pub fn pkce() -> Pkce {
    let verifier = random_token();
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    Pkce {
        verifier,
        challenge,
    }
}

/// The loopback server a browser login redirects to.
#[derive(Debug)]
pub struct Callback {
    listener: TcpListener,
    path: String,
    provider: String,
}

impl Callback {
    /// Binds `127.0.0.1` on the first of `ports` that is free (`0` picks any). `None` when
    /// none can be bound; the login then relies on pasted input.
    pub async fn bind(provider: &str, path: &str, ports: &[u16]) -> Option<Callback> {
        for &port in ports {
            match TcpListener::bind(("127.0.0.1", port)).await {
                Ok(listener) => {
                    return Some(Callback {
                        listener,
                        path: path.to_owned(),
                        provider: provider.to_owned(),
                    });
                }
                Err(err) => {
                    tracing::warn!("OAuth callback server unavailable on 127.0.0.1:{port}: {err}");
                }
            }
        }
        None
    }

    pub fn port(&self) -> u16 {
        self.listener
            .local_addr()
            .map(|addr| addr.port())
            .unwrap_or_default()
    }

    /// Serves requests until one settles the login: the authorization code, or the
    /// provider's authorization error. Stray and mismatched requests get an error page.
    pub async fn code(&self, state: &str) -> Result<String, Error> {
        loop {
            let (stream, _) = self.listener.accept().await?;
            if let Ok(Some(outcome)) =
                tokio::time::timeout(Duration::from_secs(10), self.handle(stream, state)).await
            {
                return outcome;
            }
        }
    }

    /// Answers one HTTP request; `Some` when it settles the login.
    async fn handle(&self, mut stream: TcpStream, state: &str) -> Option<Result<String, Error>> {
        // Read the whole head so closing the socket does not reset the browser's connection.
        let mut head = Vec::new();
        let mut chunk = [0u8; 2048];
        while !head.windows(4).any(|window| window == b"\r\n\r\n") && head.len() < 16 * 1024 {
            match stream.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(read) => head.extend_from_slice(&chunk[..read]),
            }
        }
        let head = String::from_utf8_lossy(&head);
        let mut request_line = head.lines().next().unwrap_or_default().split(' ');
        let method = request_line.next().unwrap_or_default();
        let target = request_line.next().unwrap_or("/");
        let url = Url::parse("http://localhost")
            .and_then(|base| base.join(target))
            .ok();
        let param = |name: &str| {
            url.as_ref()?
                .query_pairs()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.into_owned())
        };
        let provider = &self.provider;

        let (status, page, outcome) =
            if method != "GET" || url.as_ref().is_none_or(|url| url.path() != self.path) {
                (
                    "404 Not Found",
                    oauth_page(false, "Callback route not found.", None),
                    None,
                )
            } else if param("state").as_deref() != Some(state) {
                (
                    "400 Bad Request",
                    oauth_page(false, "State mismatch.", None),
                    None,
                )
            } else if let Some(error) = param("error") {
                let description = param("error_description").unwrap_or(error);
                (
                    "400 Bad Request",
                    oauth_page(
                        false,
                        &format!("{provider} authorization failed."),
                        Some(&description),
                    ),
                    Some(Err(Error::Auth(format!(
                        "{provider} authorization failed: {description}"
                    )))),
                )
            } else if let Some(code) = param("code").filter(|code| !code.is_empty()) {
                (
                    "200 OK",
                    oauth_page(
                        true,
                        &format!("Signed in to {provider}. You may now close this page."),
                        None,
                    ),
                    Some(Ok(code)),
                )
            } else {
                (
                    "400 Bad Request",
                    oauth_page(false, "Missing authorization code.", None),
                    None,
                )
            };

        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: text/html; charset=utf-8\r\ncache-control: no-store\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{page}",
            page.len()
        );
        if let Err(err) = stream.write_all(response.as_bytes()).await {
            tracing::debug!("OAuth callback response failed: {err}");
        }
        let _ = stream.shutdown().await;
        outcome
    }
}

/// What a browser login received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Received {
    /// The code from the loopback redirect; its state was checked.
    Callback(String),
    /// What the user pasted; the caller parses and checks it.
    Pasted(String),
}

/// Waits for the loopback redirect or for pasted input, whichever comes first, and drops the
/// other. `Error::InputUnavailable` from the prompt means no paste will come: keep waiting
/// for the redirect, or fail with it when there is no `callback`. Any other prompt error
/// cancels the login.
pub async fn redirect_or_paste(
    callback: Option<&Callback>,
    state: &str,
    interaction: &dyn LoginInteraction,
    prompt: &LoginPrompt,
) -> Result<Received, Error> {
    let paste = interaction.prompt(prompt);
    let Some(callback) = callback else {
        return paste.await.map(Received::Pasted);
    };
    let mut redirect = pin!(callback.code(state));
    tokio::select! {
        code = &mut redirect => code.map(Received::Callback),
        pasted = paste => match pasted {
            Ok(input) => Ok(Received::Pasted(input)),
            Err(Error::InputUnavailable) => redirect.await.map(Received::Callback),
            Err(err) => Err(err),
        },
    }
}

/// The small page shown in the browser after the redirect (pi `oauth-page.ts`, without the logo).
fn oauth_page(success: bool, message: &str, details: Option<&str>) -> String {
    let escape = |text: &str| {
        text.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('"', "&quot;")
            .replace('\'', "&#39;")
    };
    let heading = if success {
        "Authentication successful"
    } else {
        "Authentication failed"
    };
    let details = details
        .map(|details| format!("<pre>{}</pre>", escape(details)))
        .unwrap_or_default();
    format!(
        "<!doctype html>\n<html lang=\"en\">\n<head><meta charset=\"utf-8\" /><title>{heading}</title></head>\n<body style=\"font-family: system-ui, sans-serif; max-width: 40rem; margin: 4rem auto;\">\n<h1>{heading}</h1>\n<p>{}</p>\n{details}\n</body>\n</html>\n",
        escape(message)
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use axo_ai::{DeviceCode, LoginSelect};

    /// A browser: one GET to `127.0.0.1:<port><target>`, returning the status code.
    async fn get(port: u16, target: &str) -> u16 {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        stream
            .write_all(format!("GET {target} HTTP/1.1\r\nhost: localhost\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
            .split(' ')
            .nth(1)
            .and_then(|status| status.parse().ok())
            .unwrap()
    }

    async fn callback() -> Callback {
        Callback::bind("Test", "/cb", &[0]).await.unwrap()
    }

    #[tokio::test]
    async fn callback_returns_the_code_and_shows_the_page() {
        let callback = callback().await;
        let (code, status) = tokio::join!(
            callback.code("s"),
            get(callback.port(), "/cb?code=c&state=s")
        );
        assert_eq!(code.unwrap(), "c");
        assert_eq!(status, 200);
    }

    #[tokio::test]
    async fn callback_ignores_stray_and_mismatched_requests() {
        let callback = callback().await;
        let port = callback.port();
        let mut wait = pin!(callback.code("s"));
        let strays = async {
            [
                get(port, "/other?code=c&state=s").await,
                get(port, "/cb?code=c&state=wrong").await,
                get(port, "/cb?state=s").await,
            ]
        };
        tokio::select! {
            outcome = &mut wait => panic!("a stray request settled the login: {outcome:?}"),
            statuses = strays => assert_eq!(statuses, [404, 400, 400]),
        }
        let (code, status) = tokio::join!(wait, get(port, "/cb?code=late&state=s"));
        assert_eq!(code.unwrap(), "late");
        assert_eq!(status, 200);
    }

    #[tokio::test]
    async fn callback_reports_the_providers_error() {
        let callback = callback().await;
        let (outcome, status) = tokio::join!(
            callback.code("s"),
            get(
                callback.port(),
                "/cb?error=access_denied&error_description=no&state=s"
            )
        );
        let Err(Error::Auth(message)) = outcome else {
            panic!("expected an auth error, got {outcome:?}");
        };
        assert!(message.contains("no"), "{message}");
        assert_eq!(status, 400);
    }

    #[tokio::test]
    async fn bind_falls_back_to_a_free_port() {
        let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let taken = taken.local_addr().unwrap().port();
        let callback = Callback::bind("Test", "/cb", &[taken, 0]).await.unwrap();
        assert_ne!(callback.port(), taken);
        assert_ne!(callback.port(), 0);
    }

    enum Reply {
        Paste(&'static str),
        Unavailable,
        Refuse,
    }

    struct Ui(Reply);

    #[async_trait]
    impl LoginInteraction for Ui {
        async fn open_url(&self, _: &str, _: Option<&str>) {}
        async fn device_code(&self, _: &DeviceCode) {}
        async fn prompt(&self, _: &LoginPrompt) -> Result<String, Error> {
            match self.0 {
                Reply::Paste(input) => Ok(input.to_owned()),
                Reply::Unavailable => Err(Error::InputUnavailable),
                Reply::Refuse => Err(Error::Auth("cancelled".into())),
            }
        }
        async fn select(&self, _: &LoginSelect) -> Result<String, Error> {
            unreachable!()
        }
        async fn progress(&self, _: &str) {}
    }

    fn prompt() -> LoginPrompt {
        LoginPrompt {
            message: "Paste".into(),
            placeholder: None,
            secret: false,
        }
    }

    #[tokio::test]
    async fn paste_wins_and_drops_the_callback() {
        let callback = callback().await;
        let received =
            redirect_or_paste(Some(&callback), "s", &Ui(Reply::Paste("pasted")), &prompt())
                .await
                .unwrap();
        assert_eq!(received, Received::Pasted("pasted".into()));
    }

    #[tokio::test]
    async fn unavailable_input_keeps_waiting_for_the_redirect() {
        let callback = callback().await;
        let (ui, prompt) = (Ui(Reply::Unavailable), prompt());
        let (received, status) = tokio::join!(
            redirect_or_paste(Some(&callback), "s", &ui, &prompt),
            get(callback.port(), "/cb?code=c&state=s")
        );
        assert_eq!(received.unwrap(), Received::Callback("c".into()));
        assert_eq!(status, 200);
    }

    #[tokio::test]
    async fn prompt_errors_cancel_the_login() {
        let callback = callback().await;
        let outcome = redirect_or_paste(Some(&callback), "s", &Ui(Reply::Refuse), &prompt()).await;
        assert!(
            matches!(&outcome, Err(Error::Auth(message)) if message == "cancelled"),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn no_callback_and_no_input_fails() {
        let outcome = redirect_or_paste(None, "s", &Ui(Reply::Unavailable), &prompt()).await;
        assert!(
            matches!(outcome, Err(Error::InputUnavailable)),
            "{outcome:?}"
        );
    }
}
