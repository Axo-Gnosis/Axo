//! A model a policy layer blocks fails selection with `Error::ModelBlocked`, naming the
//! `@role` that led to it; a session already recorded on it still opens and fails on send.
//! A session recorded on a model that is gone opens on the next model source.

use crate::common;

use axo::{Command, Error, SessionOptions};
use axo_agent::RunOutcome;
use axo_ai::testing::reply_text;
use axo_ai::{ModelPattern, ModelRules, ScriptedTurn};
use common::{options, within};
use serde_json::json;

fn models() -> serde_json::Value {
    json!([{"id":"m"}, {"id":"other"}])
}

fn block(pattern: &str) -> ModelRules {
    ModelRules {
        allow: None,
        block: vec![ModelPattern::Literal(pattern.into())],
        ..Default::default()
    }
}

fn select(model: &str) -> Command {
    Command::Model {
        model: model.into(),
    }
}

#[tokio::test]
async fn selecting_a_blocked_model_names_the_role_and_the_blocker() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        models(),
        json!({"modelRoles": {"work": "test/m:high"}}),
        vec![],
    )
    .await;
    let session = host
        .axo
        .create_session(SessionOptions {
            model: Some("test/other".into()),
            ..options(dir.path())
        })
        .await
        .unwrap();
    let layer = host.models.policy_layer("test policy");
    layer.replace(block("test/m")).unwrap();

    let error = session.run_command(select("@work")).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "@work: Model test/m is blocked by test policy"
    );
    assert!(matches!(
        &error,
        Error::ModelBlocked { model, role: Some(role), by }
            if model == "test/m" && role == "work" && by == &["test policy"]
    ));
    // A plain selector strips its suffixes before matching, as for an admitted model.
    assert!(matches!(
        session.run_command(select("test/m:high")).await,
        Err(Error::ModelBlocked { role: None, .. })
    ));
    assert!(matches!(
        session.run_command(select("test/nope")).await,
        Err(Error::ModelNotFound(_))
    ));

    drop(layer);
    session.run_command(select("@work")).await.unwrap();
    assert_eq!(session.model().unwrap().id(), "m");
}

#[tokio::test]
async fn a_session_on_a_now_blocked_model_opens_and_fails_on_send() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        models(),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("one"))],
    )
    .await;
    let session = host.axo.create_session(options(dir.path())).await.unwrap();
    within(session.prompt("first")).await.unwrap();

    let layer = host.models.policy_layer("test policy");
    layer.replace(block("test/m")).unwrap();
    let reopened = common::reopen(&host.axo, session, || SessionOptions {
        model: None,
        ..options(dir.path())
    })
    .await;
    assert_eq!(reopened.model().unwrap().id(), "m");

    let outcome = within(reopened.prompt("second")).await.unwrap();
    assert!(matches!(outcome, RunOutcome::Failed(_)), "{outcome:?}");
    let lines = common::journal(&reopened);
    let reply = lines
        .iter()
        .rev()
        .find(|line| line["type"] == "message" && line["message"]["role"] == "assistant")
        .map(|line| &line["message"])
        .unwrap();
    assert_eq!(reply["failure"]["code"], "model_blocked", "{lines:#?}");
    assert_eq!(reply["failure"]["shouldRetry"], false);
    let message = reply["errorMessage"].as_str().unwrap_or_default();
    assert!(message.contains("blocked by test policy"), "{message}");
    assert_eq!(host.api.requests().len(), 1);
}

#[tokio::test]
async fn a_session_on_a_missing_model_opens_on_the_default() {
    let dir = tempfile::tempdir().unwrap();
    let host = common::host_with(
        dir.path(),
        models(),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("one"))],
    )
    .await;
    let session = host
        .axo
        .create_session(SessionOptions {
            model: Some("test/other".into()),
            ..options(dir.path())
        })
        .await
        .unwrap();
    within(session.prompt("first")).await.unwrap();
    let path = session.path().to_path_buf();
    session.shutdown().await;
    drop(session);

    // The same sessions directory, served by a registry that lost `test/other`.
    let without = || SessionOptions {
        model: None,
        ..options(dir.path())
    };
    let bare = common::host_with(dir.path(), json!([{"id":"m"}]), json!({}), vec![]).await;
    assert!(matches!(
        bare.axo.open_session(&path, without()).await,
        Err(Error::NoModel)
    ));
    drop(bare);

    let host = common::host_with(
        dir.path(),
        json!([{"id":"m"}]),
        json!({"defaultModel": "test/m"}),
        vec![],
    )
    .await;
    let reopened = host.axo.open_session(&path, without()).await.unwrap();
    assert_eq!(reopened.model().unwrap().id(), "m");
    let diagnostics = reopened.diagnostics();
    assert!(
        diagnostics.iter().any(|diagnostic| diagnostic.message
            == "model \"test/other\" from the session is unavailable; using test/m"),
        "{diagnostics:?}"
    );
    let lines = common::journal(&reopened);
    let change = lines
        .iter()
        .rev()
        .find(|line| line["type"] == "model_change")
        .unwrap();
    assert_eq!(change["modelId"], "m", "{lines:#?}");
}
