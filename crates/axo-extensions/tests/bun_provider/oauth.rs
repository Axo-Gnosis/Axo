//! TS-owned OAuth through the public Rust host: cold listing and sessions never start Bun;
//! a typed device-code login stores a short-lived credential; three concurrent requests
//! share one locked refresh (one of them canceled while it waits), and the two survivors are
//! rewritten by TS and parsed by Rust; signing out reaches the login's declared `logout`.

use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use axo::Supervision;
use axo_ai::{
    AssistantEvent, Credential, CredentialStore, DeviceCode, Error, LoginInteraction, LoginOption,
    LoginPrompt, LoginSelect, StopReason, now_ms,
};
use axo_extensions::ExtensionPhase;
use tokio_util::sync::CancellationToken;

use crate::host::{Host, LAB, wait_for};
use crate::server::assert_reply;

/// axo refreshes OAuth credentials expiring within this margin.
const REFRESH_MARGIN_MS: i64 = 5 * 60_000;

/// What the TS login asked of the host UI, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Asked {
    OpenUrl(String),
    DeviceCode(DeviceCode),
    Prompt(LoginPrompt),
    Select(LoginSelect),
    Progress(String),
}

/// How the host answers the TS login's prompt.
#[derive(Default)]
enum Answer {
    #[default]
    Approve,
    /// The host has no input (`Error::InputUnavailable`).
    NoInput,
    /// The user cancelled.
    Cancel,
}

#[derive(Default)]
pub(super) struct Recorder(Mutex<Vec<Asked>>, Answer);

impl Recorder {
    fn push(&self, asked: Asked) {
        self.0.lock().unwrap().push(asked);
    }

    /// Everything asked so far, in order.
    pub(super) fn asked(&self) -> Vec<Asked> {
        self.0.lock().unwrap().clone()
    }
}

#[async_trait]
impl LoginInteraction for Recorder {
    async fn open_url(&self, url: &str, _instructions: Option<&str>) {
        self.push(Asked::OpenUrl(url.into()));
    }

    async fn device_code(&self, code: &DeviceCode) {
        self.push(Asked::DeviceCode(code.clone()));
    }

    async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, Error> {
        self.push(Asked::Prompt(prompt.clone()));
        match self.1 {
            Answer::Approve => Ok("approved".into()),
            Answer::NoInput => Err(Error::InputUnavailable),
            Answer::Cancel => Err(Error::Auth("cancelled".into())),
        }
    }

    async fn select(&self, select: &LoginSelect) -> Result<String, Error> {
        self.push(Asked::Select(select.clone()));
        match self.1 {
            Answer::Approve => Ok(select
                .default
                .clone()
                .expect("the lab select has a default")),
            Answer::NoInput => Err(Error::InputUnavailable),
            Answer::Cancel => Err(Error::Auth("cancelled".into())),
        }
    }

    async fn progress(&self, message: &str) {
        self.push(Asked::Progress(message.into()));
    }
}

pub async fn run(bun: &Path, mode: Supervision) {
    let host = Host::new(bun, mode).await;
    host.assert_cold_sessions().await;
    // Everything this host owns lives in its temp directory: no runner generation yet.
    assert_eq!(
        std::fs::read_dir(host.path("runtime")).unwrap().count(),
        0,
        "a cold host materialized a runner"
    );

    login(&host).await;
    // The login started the runner, below the host's own runtime and data directories.
    assert_eq!(host.status(LAB).phase, ExtensionPhase::Ready);
    assert_ne!(
        std::fs::read_dir(host.path("runtime")).unwrap().count(),
        0,
        "the runner generation lives under the host runtime_dir"
    );
    assert!(host.data_dir(LAB).join("runner.pid").exists());

    prompt_failures(&host).await;
    shared_refresh(&host).await;
    logout(&host).await;
    host.close().await;
}

/// TS tells "no input" from "stop" by the rejection's code: without input the lab login
/// carries on through its other channel; a cancellation ends it before the token exchange.
/// Either way the stored credential is the short-lived `access-1` the refresh test expects.
async fn prompt_failures(host: &Host) {
    let tokens = host.server.count("/token");
    let no_input = Recorder(Mutex::default(), Answer::NoInput);
    host.models.login("lab", &no_input).await.unwrap();
    assert_eq!(host.server.count("/token"), tokens + 1);

    let cancel = Recorder(Mutex::default(), Answer::Cancel);
    let error = host.models.login("lab", &cancel).await.unwrap_err();
    assert!(!error.to_string().contains("cancelled"), "{error}");
    assert_eq!(host.server.count("/token"), tokens + 1);
    assert_eq!(host.server.rejected(), Vec::<String>::new());
}

/// Logs `lab` in through `Models::login`, asserting the typed interactions TS drove and the
/// short-lived credential it shaped (`access-1`, expiring within the refresh margin, so the
/// next request refreshes).
pub async fn login(host: &Host) {
    let (devices, tokens) = (host.server.count("/device"), host.server.count("/token"));
    let ui = Recorder::default();
    let before = now_ms();
    host.models.login("lab", &ui).await.unwrap();
    let after = now_ms();

    assert_eq!(
        ui.asked(),
        [
            Asked::DeviceCode(DeviceCode {
                user_code: "LAB-CODE".into(),
                verification_url: format!("{}/verify", host.server.url),
                expires_in_seconds: None,
                open_browser_on_confirm: true,
                copy_code_on_confirm: false,
            }),
            Asked::Prompt(LoginPrompt {
                message: "Enter the lab approval".into(),
                placeholder: None,
                secret: false,
            }),
            Asked::Select(LoginSelect {
                message: "Pick a lab region".into(),
                options: vec![
                    LoginOption {
                        id: "near".into(),
                        label: "Near".into(),
                    },
                    LoginOption {
                        id: "far".into(),
                        label: "Far".into(),
                    },
                ],
                default: Some("far".into()),
            }),
            Asked::Progress("Exchanging lab approval".into()),
        ]
    );
    assert_eq!(host.server.count("/device"), devices + 1);
    assert_eq!(host.server.count("/token"), tokens + 1);
    assert_eq!(host.server.rejected(), Vec::<String>::new());

    let slot = host.models.credential_slot("lab").unwrap();
    match host.store.get(&slot).await.unwrap() {
        Some(Credential::Oauth {
            access,
            refresh,
            expires,
            ..
        }) => {
            assert_eq!(
                (access.as_str(), refresh.as_str()),
                ("access-1", "refresh-1")
            );
            assert!(
                (before + 60_000..=after + 60_000).contains(&expires),
                "expires {expires} not ~now+60s"
            );
            assert!(expires < after + REFRESH_MARGIN_MS);
        }
        other => panic!("login stored {other:?}"),
    }
}

/// The login declares `"logout": true`, so signing out revokes the stored credential through
/// the extension before axo removes it.
async fn logout(host: &Host) {
    let revoked = host.data_dir(LAB).join("logged-out");
    assert!(!revoked.exists());
    host.models.logout("lab").await.unwrap();
    assert_eq!(std::fs::read_to_string(&revoked).unwrap(), "access-2");
    let slot = host.models.credential_slot("lab").unwrap();
    assert_eq!(host.store.get(&slot).await.unwrap(), None);
}

/// Three concurrent requests over the short-lived credential: the store's lock admits one
/// refresh, held at the server; a waiter canceled meanwhile ends `Aborted` without
/// disturbing it; on release the other two use the rotated token.
async fn shared_refresh(host: &Host) {
    let server = &host.server;
    assert_eq!(server.count("/refresh"), 0);
    server.hold_refresh();
    let canceled = CancellationToken::new();
    let canceled_done = AtomicBool::new(false);
    let (first, second, waiter, ()) = tokio::join!(
        host.stream(CancellationToken::new()),
        host.stream(CancellationToken::new()),
        async {
            let events = host.stream(canceled.clone()).await;
            canceled_done.store(true, Ordering::SeqCst);
            events
        },
        async {
            wait_for("the shared refresh to reach the server", || {
                server.count("/refresh") == 1
            })
            .await;
            canceled.cancel();
            wait_for("the canceled waiter to end", || {
                canceled_done.load(Ordering::SeqCst)
            })
            .await;
            // Nothing got past the held refresh.
            assert_eq!(server.count("/inference"), 0);
            server.release_refresh();
        },
    );

    match waiter.last() {
        Some(AssistantEvent::Error { reason, .. }) => assert_eq!(*reason, StopReason::Aborted),
        other => panic!("canceled waiter ended with {other:?}"),
    }
    for events in [first, second] {
        assert_reply(&events);
    }

    assert_eq!(server.count("/refresh"), 1, "exactly one locked refresh");
    assert_eq!(server.count("/inference"), 2);
    assert_eq!(server.rejected(), Vec::<String>::new());
    assert_eq!(server.unexpected(), 0);
    for request in server.requests("/inference") {
        // Rust's token header from the rotated credential, plus TS's rewrite.
        assert_eq!(request.header("authorization"), Some("Bearer access-2"));
        assert_eq!(request.header("x-lab"), Some("yes"));
        assert_eq!(request.body["lab"], true);
        assert!(request.head.starts_with("POST /inference "));
    }

    let slot = host.models.credential_slot("lab").unwrap();
    match host.store.get(&slot).await.unwrap() {
        Some(Credential::Oauth {
            access,
            refresh,
            expires,
            ..
        }) => {
            assert_eq!(
                (access.as_str(), refresh.as_str()),
                ("access-2", "refresh-2")
            );
            assert!(expires > now_ms() + REFRESH_MARGIN_MS);
        }
        other => panic!("refresh stored {other:?}"),
    }
}
