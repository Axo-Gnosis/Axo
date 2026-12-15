//! A sign-in the extension holds itself: `tests/fixtures/lab-external` keeps an in-memory
//! flag that `Models::status`, `Models::login` and `Models::logout` reach through the
//! runner's `auth*` calls, and a request carries the key its `resolve` returned.

use std::path::Path;

use axo::Supervision;
use axo_ai::{AssistantEvent, AuthState, CredentialSource};
use tokio_util::sync::CancellationToken;

use crate::host::{Host, enabled};
use crate::oauth::{Asked, Recorder};

const EXTERNAL: &str = "lab-external";

pub async fn run(bun: &Path, mode: Supervision) {
    let host = Host::new(bun, mode).await;
    host.install(EXTERNAL, EXTERNAL);
    host.extensions
        .configure(&[enabled(EXTERNAL, None)])
        .await
        .unwrap();
    let selector = format!("{EXTERNAL}/m");

    // Signed out: the host may offer a sign-in, and a request needs one.
    let status = host.models.status(EXTERNAL).await.unwrap();
    assert_eq!(
        (status.state, status.source.clone()),
        (AuthState::SignedOut, None)
    );
    assert!(status.actions.login && !status.actions.logout && !status.actions.set_key);
    let events = host.stream_model(&selector, CancellationToken::new()).await;
    assert!(
        matches!(events.last(), Some(AssistantEvent::Error { .. })),
        "{events:?}"
    );

    // Signing in runs the extension's login against the host UI.
    let ui = Recorder::default();
    host.models.login(EXTERNAL, &ui).await.unwrap();
    assert_eq!(ui.asked(), [Asked::Progress("Signing in to lab".into())]);
    let status = host.models.status(EXTERNAL).await.unwrap();
    assert_eq!(status.state, AuthState::SignedIn);
    assert_eq!(
        status.source,
        Some(CredentialSource::External("lab".into()))
    );
    assert!(status.actions.logout);

    // The stream receives the auth `resolve` supplied.
    let events = host.stream_model(&selector, CancellationToken::new()).await;
    let Some(AssistantEvent::Done { message, .. }) = events.last() else {
        panic!("not a completed reply: {events:?}");
    };
    assert_eq!(message.text(), "lab-token for m");

    // Signing out reaches the extension; nothing else is configured.
    host.models.logout(EXTERNAL).await.unwrap();
    let status = host.models.status(EXTERNAL).await.unwrap();
    assert_eq!((status.state, status.source), (AuthState::SignedOut, None));
    assert!(status.actions.login && !status.actions.logout);
    host.close().await;
}
