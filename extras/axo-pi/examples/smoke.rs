//! Live smoke run, never part of the test suite: the extension on a real host with your own
//! home, so pi uses your logins and the network.
//!
//! ```sh
//! cargo run -p axo-pi --example smoke -- /absolute/path/to/bun                    # list models
//! cargo run -p axo-pi --example smoke -- /absolute/path/to/bun pi/<provider>/<model> [separate]
//! ```
//!
//! With a model it sends one short prompt and a follow-up turn, printing for each reply the
//! event count, its text, thinking and tool-call blocks, usage and any failure. `separate` uses the extension's own (empty) login file instead of pi's.

#[path = "../tests/common/mod.rs"]
mod common;

use std::path::PathBuf;
use std::time::Instant;

use axo_ai::{
    AssistantBlock, AssistantEvent, AssistantMessage, Message, SimpleStreamOptions, SystemMessage,
    TextBlock, ThinkingLevel, Transcript, UserBlock, UserMessage,
};
use axo_pi::{Credentials, Options, PROVIDER_ID};

use common::{Host, base_env};

fn user(text: &str) -> Message {
    Message::User(UserMessage {
        content: vec![UserBlock::Text { text: text.into() }],
        timestamp: 0,
    })
}

/// One request, summarised on stdout; the reply when it completed.
async fn turn(
    host: &Host,
    model: &axo_ai::Model,
    messages: &[Message],
) -> Option<AssistantMessage> {
    let options = SimpleStreamOptions {
        thinking: if model.reasoning {
            ThinkingLevel::Low
        } else {
            ThinkingLevel::Off
        },
        ..Default::default()
    };
    let started = Instant::now();
    let events = host
        .stream(model, Transcript::new(messages.to_vec()), options)
        .await;
    let (message, failed) = match events.last()? {
        AssistantEvent::Done { message, .. } => (message, false),
        AssistantEvent::Error { message, .. } => (message, true),
        other => panic!("the stream ended on {other:?}"),
    };
    println!(
        "  {} events in {:.1?}, stop reason {:?}",
        events.len(),
        started.elapsed(),
        message.stop_reason
    );
    for block in &message.content {
        match block {
            AssistantBlock::Text { text, .. } => println!("  text: {text}"),
            AssistantBlock::Thinking {
                thinking, replay, ..
            } => {
                println!(
                    "  thinking: {} chars, replay data: {}",
                    thinking.len(),
                    replay.is_some()
                );
            }
            AssistantBlock::ToolCall(call) => println!("  tool call: {}", call.name),
        }
    }
    println!("  usage: {:?}", message.usage);
    if failed {
        println!(
            "  error: {:?}\n  failure: {:?}",
            message.error_message, message.failure
        );
        return None;
    }
    Some(message.clone())
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let bun = PathBuf::from(
        args.next()
            .expect("usage: smoke <absolute bun path> [pi/<provider>/<model>] [separate]"),
    );
    let selector = args.next();
    let credentials = match args.next().as_deref() {
        None => Credentials::Shared,
        Some("separate") => Credentials::Separate,
        Some(other) => panic!("unknown argument {other:?}"),
    };

    let home = PathBuf::from(std::env::var_os("HOME").expect("HOME is not set"));
    // The whole environment, so provider API keys and proxy settings reach pi as they would in a shell.
    let host = Host::start(&bun, |temp| {
        let mut env: axo::EnvMap = std::env::vars_os().collect();
        env.extend(base_env(&home, &temp.join("tmp")));
        env
    })
    .await;
    host.write(&Options { credentials });
    let started = Instant::now();
    host.enable().await;

    let Some(selector) = selector else {
        // The list settles in two steps: pi's stored catalog, then the fetched one.
        host.wait_for("pi models", || {
            host.models.all().iter().any(|m| m.provider == PROVIDER_ID)
        })
        .await;
        println!("first listing after {:.1?}", started.elapsed());
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        for model in host
            .models
            .all()
            .iter()
            .filter(|m| m.provider == PROVIDER_ID)
        {
            println!("{PROVIDER_ID}/{}\t{}", model.id, model.name);
        }
        return host.close().await;
    };

    let model = host.wait_model(&selector, true).await.unwrap();
    println!("{selector} listed after {:.1?}", started.elapsed());
    let mut messages = vec![
        Message::System(SystemMessage {
            content: vec![TextBlock {
                text: "Answer in one short sentence.".into(),
            }],
            ..Default::default()
        }),
        user("What is 17 times 23?"),
    ];
    println!("turn 1");
    if let Some(reply) = turn(&host, &model, &messages).await {
        messages.push(Message::Assistant(reply));
        messages.push(user("Now add 9 to that."));
        println!("turn 2");
        turn(&host, &model, &messages).await;
    }
    host.close().await;
}
