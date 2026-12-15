//! A live two-turn tool loop over Codex, to watch axo's Responses WebSocket mode: the first
//! turn asks the model to call `echo`, the second sends its result. With `RUST_LOG` unset it
//! logs `axo_ai` at debug, which names each socket connect, full request and delta request.
//!
//! `cargo run -p axo-codex --example stream -- --auth <auth.json> [--slot <key>] <model> [--http]`
//!
//! It reads the stored Codex credential and never writes or refreshes it: an expired token
//! stops the run. `--slot` defaults to the `axo-extras` registration's slot; `--http` turns
//! the socket off for comparison.

use std::path::PathBuf;

use axo_ai::{
    Api, AssistantEvent, AssistantMessage, AuthMethod, Credential, CredentialStore,
    FileCredentialStore, Message, SimpleStreamOptions, StreamOptions, SystemMessage, TextBlock,
    ToolResultMessage, ToolSpec, Transcript, UserBlock, UserMessage, now_ms,
};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "axo_ai=debug".into()),
        )
        .init();
    let (mut auth_file, mut slot, mut model_id, mut http_only) = (None, None, None, false);
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--auth" => auth_file = args.next().map(PathBuf::from),
            "--slot" => slot = args.next(),
            "--http" => http_only = true,
            _ => model_id = Some(arg),
        }
    }
    let usage = "usage: stream --auth <auth.json> [--slot <key>] <model> [--http]";
    let (auth_file, model_id) = auth_file.zip(model_id).ok_or(usage)?;
    let slot = slot.unwrap_or_else(|| format!("registered/axo-extras/{}", axo_codex::PROVIDER));

    let credential = FileCredentialStore::new(auth_file)
        .get(&slot)
        .await?
        .ok_or_else(|| format!("no Codex credential in slot {slot}"))?;
    if let Credential::Oauth { expires, .. } = &credential
        && *expires <= now_ms()
    {
        return Err("the stored token has expired; refresh it in its own host first".into());
    }

    let http = axo_ai::api::http::client();
    let provider = axo_codex::provider(http.clone());
    let [AuthMethod::Login(login)] = &provider.auth[..] else {
        return Err("Codex declares only a login".into());
    };
    let auth = login.auth(&credential)?;
    let mut model = provider
        .models
        .iter()
        .find(|model| model.id == model_id)
        .cloned()
        .ok_or_else(|| format!("{model_id} is not a Codex floor model"))?;
    if http_only {
        model.compat.websocket = None;
    }

    let api = axo_ai::ResponsesApi::new(http);
    let options = StreamOptions {
        simple: SimpleStreamOptions {
            session_id: Some(format!("axo-stream-example-{}", now_ms())),
            ..Default::default()
        },
        auth: auth.clone(),
        rewrite: provider.rewrite.clone(),
        transport: provider.transport.clone(),
        observe: None,
    };
    let mut messages = vec![
        Message::System(SystemMessage {
            content: vec![TextBlock {
                text: "You are a test harness. Follow the instruction exactly.".into(),
            }],
            tools_added: vec![ToolSpec {
                name: "echo".into(),
                description: "Echo the text back.".into(),
                parameters: json!({
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                }),
                raw_input: None,
            }],
            ..Default::default()
        }),
        Message::User(UserMessage {
            content: vec![UserBlock::Text {
                text: "Call echo with the text \"ping\", then reply with exactly what it returned."
                    .into(),
            }],
            timestamp: 0,
        }),
    ];
    for turn in 1..=2 {
        let reply = run(&api, &model, &messages, options.clone()).await;
        println!(
            "turn {turn}: {:?}, text {:?}, error {:?}",
            reply.stop_reason,
            reply.text(),
            reply.error_message
        );
        let calls: Vec<_> = reply.tool_calls().cloned().collect();
        messages.push(Message::Assistant(reply));
        if calls.is_empty() {
            break;
        }
        for call in calls {
            let text = call
                .arguments
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or("");
            messages.push(Message::ToolResult(ToolResultMessage {
                tool_call_id: call.id.clone(),
                tool_name: call.name.clone(),
                content: vec![UserBlock::Text { text: text.into() }],
                details: None,
                is_error: false,
                timestamp: 0,
                duration_ms: None,
            }));
        }
    }
    Ok(())
}

async fn run(
    api: &axo_ai::ResponsesApi,
    model: &axo_ai::Model,
    messages: &[Message],
    options: StreamOptions,
) -> AssistantMessage {
    let last = api
        .stream(
            model,
            Transcript::new(messages.to_vec()),
            options,
            CancellationToken::new(),
        )
        .fold(None, |_, event| async move { Some(event) })
        .await;
    match last {
        Some(AssistantEvent::Done { message, .. } | AssistantEvent::Error { message, .. }) => {
            message
        }
        event => panic!("not terminal: {event:?}"),
    }
}
