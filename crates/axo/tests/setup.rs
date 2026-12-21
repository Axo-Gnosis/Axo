//! The request setup: setters change the selected setup, and requests run with the
//! effective one, latched at each request boundary, when idle, and when a run settles.

use crate::common;

use std::sync::Arc;

use axo::context::agents::{AgentSpec, RunAs};
use axo::{Entry, KeywordSpec, ModeSpec, RequestSetup, Session, SessionEvent};
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::transcript::{current_system_prompt, replay_tools};
use axo_ai::{Message, RecordedRequest, ScriptedTurn, ThinkingLevel};
use common::{Gated, journal, options, within};
use serde_json::{Value, json};
use tokio::sync::broadcast;

fn call(id: &str, tool: &str) -> ScriptedTurn {
    ScriptedTurn::Reply(reply_tool_calls(&[(id, tool, json!({}))]))
}

const MODELS: &str = r#"[{"id":"m","reasoning":true},{"id":"second","reasoning":true},{"id":"flat","reasoning":false}]"#;

async fn host(dir: &std::path::Path, turns: Vec<ScriptedTurn>) -> common::Host {
    common::host_with(dir, serde_json::from_str(MODELS).unwrap(), json!({}), turns).await
}

fn persona(name: &str, body: &str, model: Option<&str>) -> AgentSpec {
    AgentSpec {
        name: name.into(),
        body: body.into(),
        model: model.map(Into::into),
        run_as: RunAs::Root,
        ..Default::default()
    }
}

fn mode(model: Option<&str>) -> ModeSpec {
    ModeSpec {
        name: "plan".into(),
        description: "Plan.".into(),
        body: "Plan carefully.".into(),
        model: model.map(Into::into),
        ..Default::default()
    }
}

/// The `setup` of each assistant reply in the journal, as (agent, mode).
fn reply_setups(session: &Session) -> Vec<(Option<String>, Option<String>)> {
    journal(session)
        .iter()
        .filter(|line| line["type"] == "message" && line["message"]["role"] == "assistant")
        .map(|line| {
            let name = |key: &str| line["setup"][key].as_str().map(str::to_owned);
            (name("agent"), name("mode"))
        })
        .collect()
}

fn declared_tools(request: &RecordedRequest) -> Vec<String> {
    let mut names: Vec<_> = replay_tools(request.transcript.messages().iter().filter_map(
        |message| match message {
            Message::System(system) => Some(system),
            _ => None,
        },
    ))
    .into_iter()
    .map(|tool| tool.name)
    .collect();
    names.sort();
    names
}

fn drain(events: &mut broadcast::Receiver<Arc<SessionEvent>>) -> Vec<Arc<SessionEvent>> {
    std::iter::from_fn(|| events.try_recv().ok()).collect()
}

/// Every entry so far as raw JSON, before the session file exists too.
async fn entries(session: &Session) -> Vec<Value> {
    session
        .attach(None)
        .await
        .missed
        .iter()
        .map(|seq| serde_json::to_value(&*seq.entry).unwrap())
        .collect()
}

/// The `cause` of every `kind` entry, in journal order.
fn causes(lines: &[Value], kind: &str) -> Vec<Value> {
    lines
        .iter()
        .filter(|line| line["type"] == kind)
        .map(|line| line["cause"].clone())
        .collect()
}

#[tokio::test]
async fn a_mid_run_persona_change_lands_whole_at_the_next_request() {
    let dir = tempfile::tempdir().unwrap();
    let host = host(
        dir.path(),
        vec![call("g1", "gate"), ScriptedTurn::Reply(reply_text("done"))],
    )
    .await;
    let gated = Gated::new();
    let mut opts = options(dir.path());
    opts.agent = Some("a".into());
    opts.host.tools.push(gated.tool());
    opts.host.definitions.agents = vec![
        persona("a", "PERSONA A", None),
        AgentSpec {
            tools: Some(vec!["read".into(), "gate".into()]),
            ..persona("b", "PERSONA B", Some("test/second"))
        },
    ];
    let session = Arc::new(host.axo.create_session(opts).await.unwrap());
    let mut events = session.attach(None).await.events;
    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("go").await }
    });
    within(gated.started.notified()).await;

    within(session.set_agent(Some("b"))).await.unwrap();
    let setup = session.setup();
    assert_eq!(setup.selected.agent.as_deref(), Some("b"));
    assert_eq!(setup.selected.model.as_ref().unwrap().id(), "second");
    assert_eq!(setup.effective.agent.as_deref(), Some("a"));
    assert_eq!(setup.effective.model.as_ref().unwrap().id(), "m");

    gated.release.notify_one();
    within(run).await.unwrap().unwrap();

    let requests = host.api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].model.id, "m");
    assert!(current_system_prompt(requests[0].transcript.messages()).contains("PERSONA A"));
    assert_eq!(requests[1].model.id, "second");
    assert!(current_system_prompt(requests[1].transcript.messages()).contains("PERSONA B"));
    assert_eq!(declared_tools(&requests[1]), ["gate", "read"]);
    assert_eq!(
        reply_setups(&session),
        [(Some("a".into()), None), (Some("b".into()), None)]
    );

    // Selected first, then effective, before the second reply is saved.
    let mut selected_at = None;
    let mut effective_at = None;
    let mut second_reply_at = None;
    let mut replies = 0;
    for (index, event) in drain(&mut events).iter().enumerate() {
        match &**event {
            SessionEvent::Setup(setup) => {
                if setup.selected.agent.as_deref() == Some("b")
                    && setup.effective.agent.as_deref() == Some("a")
                {
                    selected_at.get_or_insert(index);
                }
                if setup.effective.agent.as_deref() == Some("b") {
                    effective_at.get_or_insert(index);
                }
            }
            SessionEvent::Entry(seq)
                if matches!(
                    *seq.entry,
                    Entry::Message {
                        message: axo_agent::AgentMessage::Llm(Message::Assistant(_)),
                        ..
                    }
                ) =>
            {
                replies += 1;
                if replies == 2 {
                    second_reply_at = Some(index);
                }
            }
            _ => {}
        }
    }
    let (selected_at, effective_at, second_reply_at) = (
        selected_at.unwrap(),
        effective_at.unwrap(),
        second_reply_at.unwrap(),
    );
    assert!(selected_at < effective_at && effective_at < second_reply_at);
}

#[tokio::test]
async fn an_idle_change_is_effective_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let host = host(dir.path(), Vec::new()).await;
    let mut opts = options(dir.path());
    opts.host.definitions.modes.push(mode(None));
    opts.host.definitions.agents = vec![persona("b", "PERSONA B", None)];
    let session = host.axo.create_session(opts).await.unwrap();
    let mut events = session.subscribe();
    let mut one_latched_setup = |what: &str| {
        let setups: Vec<_> = drain(&mut events)
            .into_iter()
            .filter_map(|event| match &*event {
                SessionEvent::Setup(setup) => Some(setup.clone()),
                _ => None,
            })
            .collect();
        assert_eq!(setups.len(), 1, "{what}: {setups:?}");
        assert_eq!(setups[0].selected, setups[0].effective, "{what}");
        assert_eq!(setups[0], session.setup(), "{what}");
    };

    let second = host.models.find("test/second").unwrap();
    within(session.set_model(axo::ActiveModel::Registry(second)))
        .await
        .unwrap();
    one_latched_setup("model");
    within(session.set_mode(Some("plan"))).await.unwrap();
    one_latched_setup("mode");
    within(session.set_agent(Some("b"))).await.unwrap();
    one_latched_setup("agent");
    let setup = session.setup();
    assert_eq!(setup.effective.model.as_ref().unwrap().id(), "second");
    assert_eq!(setup.effective.mode.as_deref(), Some("plan"));
    assert_eq!(setup.effective.agent.as_deref(), Some("b"));
}

#[tokio::test]
async fn a_change_during_the_final_reply_is_effective_once_the_run_settles() {
    let dir = tempfile::tempdir().unwrap();
    let host = host(dir.path(), vec![ScriptedTurn::HangUntilCancel]).await;
    let session = Arc::new(host.axo.create_session(options(dir.path())).await.unwrap());
    let api = host.api.clone();
    common::start_hanging(session.prompt("go"), || api.requests().len() == 1).await;
    let second = host.models.find("test/second").unwrap();
    within(session.set_model(axo::ActiveModel::Registry(second)))
        .await
        .unwrap();
    assert_eq!(session.setup().effective.model.as_ref().unwrap().id(), "m");
    session.abort();
    common::runs_ended(&session, 1).await;
    let setup = session.setup();
    assert_eq!(setup.selected, setup.effective);
    assert_eq!(setup.effective.model.as_ref().unwrap().id(), "second");
}

#[tokio::test]
async fn a_queued_keyword_switches_the_model_at_the_request_that_delivers_it() {
    let dir = tempfile::tempdir().unwrap();
    let host = host(
        dir.path(),
        vec![
            call("g1", "gate"),
            call("n1", "nope"),
            ScriptedTurn::Reply(reply_text("first done")),
            ScriptedTurn::Reply(reply_text("switched")),
        ],
    )
    .await;
    let gated = Gated::new();
    let mut opts = options(dir.path());
    opts.host.tools.push(gated.tool());
    opts.host.definitions.keywords.push(KeywordSpec {
        name: "switch".into(),
        model: Some("test/second".into()),
        ..Default::default()
    });
    let session = Arc::new(host.axo.create_session(opts).await.unwrap());
    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("go").await }
    });
    within(gated.started.notified()).await;
    within(session.follow_up("switch please")).await.unwrap();
    assert_eq!(session.setup().selected.model.as_ref().unwrap().id(), "m");
    gated.release.notify_one();
    within(run).await.unwrap().unwrap();
    common::runs_ended(&session, 1).await;

    let models: Vec<_> = host
        .api
        .requests()
        .iter()
        .map(|request| request.model.id.clone())
        .collect();
    assert_eq!(models, ["m", "m", "m", "second"]);
    let lines = journal(&session);
    let submission = common::only(&lines, "follow-up", |line| {
        line["type"] == "submission" && line["kind"] == "follow_up"
    });
    let id = lines[submission]["submissionId"].clone();
    let change = common::only(&lines, "keyword model change", |line| {
        line["type"] == "model_change" && line["modelId"] == "second"
    });
    assert_eq!(
        lines[change]["cause"],
        json!({"type": "keyword", "name": "switch", "submissionId": id})
    );
}

#[tokio::test]
async fn setup_changes_record_their_cause() {
    let dir = tempfile::tempdir().unwrap();
    let host = host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "e1",
                "call",
                json!({"tool": "enter_mode", "args": {"mode": "plan"}}),
            )])),
            ScriptedTurn::Reply(reply_text("planning")),
        ],
    )
    .await;
    let mut opts = options(dir.path());
    opts.host.definitions.modes.push(mode(Some("test/second")));
    opts.host.definitions.agents = vec![persona("b", "PERSONA B", Some("test/flat"))];
    let session = host.axo.create_session(opts).await.unwrap();

    // A persona's model selector.
    within(session.set_agent(Some("b"))).await.unwrap();
    within(session.set_agent(None)).await.unwrap();
    let lines = entries(&session).await;
    assert_eq!(
        causes(&lines, "model_change").last().unwrap(),
        &json!({"type": "agent", "name": "b"})
    );
    let m = host.models.find("test/m").unwrap();
    within(session.set_model(axo::ActiveModel::Registry(m.clone())))
        .await
        .unwrap();

    // An explicit model that lowers the level: the clamp is the model's doing.
    within(session.set_thinking(ThinkingLevel::High))
        .await
        .unwrap();
    let flat = host.models.find("test/flat").unwrap();
    within(session.set_model(axo::ActiveModel::Registry(flat)))
        .await
        .unwrap();
    let lines = entries(&session).await;
    let model_causes = causes(&lines, "model_change");
    assert_eq!(model_causes.last().unwrap(), &Value::Null);
    let thinking = causes(&lines, "thinking_level_change");
    assert_eq!(thinking.last().unwrap(), &json!({"type": "model"}));
    within(session.set_model(axo::ActiveModel::Registry(m)))
        .await
        .unwrap();

    // Entering and leaving a mode with a model.
    within(session.set_mode(Some("plan"))).await.unwrap();
    within(session.set_mode(None)).await.unwrap();
    let lines = entries(&session).await;
    let model_causes = causes(&lines, "model_change");
    assert_eq!(
        model_causes[model_causes.len() - 2..],
        [
            json!({"type": "modeEntered", "name": "plan"}),
            json!({"type": "modeExited", "name": "plan"}),
        ]
    );
    assert_eq!(causes(&lines, "mode_change"), [Value::Null, Value::Null]);

    // The model entering a mode through its tool.
    within(session.prompt("plan it")).await.unwrap();
    let lines = journal(&session);
    assert_eq!(
        causes(&lines, "mode_change").last().unwrap(),
        &json!({"type": "tool", "callId": "e1"})
    );
}

#[tokio::test]
async fn a_mode_on_the_same_model_keeps_the_hosts_copy() {
    let dir = tempfile::tempdir().unwrap();
    let host = host(dir.path(), Vec::new()).await;
    let mut opts = options(dir.path());
    opts.host.definitions.modes.push(mode(Some("test/m:high")));
    let session = host.axo.create_session(opts).await.unwrap();
    let RequestSetup {
        model, thinking, ..
    } = session.setup().selected;
    assert_ne!(thinking, Some(ThinkingLevel::High));
    let mut native = model.unwrap().as_registry().unwrap().clone();
    native.context_window += 1;
    let model = axo::ActiveModel::Registry(native);
    within(session.set_model(model.clone())).await.unwrap();

    within(session.set_mode(Some("plan"))).await.unwrap();
    let setup = session.setup();
    assert_eq!(setup.selected.thinking, Some(ThinkingLevel::High));
    assert_eq!(setup.selected.model.as_ref(), Some(&model));
    within(session.set_mode(None)).await.unwrap();
    let setup = session.setup();
    assert_eq!(setup.selected.thinking, thinking);
    assert_eq!(
        (setup.selected.model, setup.effective.model),
        (Some(model.clone()), Some(model))
    );
}
