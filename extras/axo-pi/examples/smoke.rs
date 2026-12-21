//! Live smoke run, never part of the test suite: pi on a real host with your own home, so pi
//! uses your logins and the network.
//!
//! ```sh
//! cargo run -p axo-pi --example smoke -- /absolute/path/to/bun [list] [separate]   # accounts
//! cargo run -p axo-pi --example smoke -- /absolute/path/to/bun logins [separate]   # sign-in flows
//! cargo run -p axo-pi --example smoke -- /absolute/path/to/bun <provider>/<model> [separate]
//! ```
//!
//! - `list` (the default) prints each published account with its method and model count,
//!   after pi's catalogs were fetched.
//! - `logins` prints what pi can sign in to and starts every subscription (OAuth) sign-in,
//!   printing its first request to the user and then cancelling it. Nothing is stored; it
//!   checks that each login flow loads from the bundle.
//! - A model (`pi-openai-codex/<model>`, the `pi-` optional) gets one short prompt and a
//!   follow-up turn, printing for each reply the event count, its text, thinking and
//!   tool-call blocks, usage and any failure.
//!
//! `separate` uses the crate's own (empty) login files instead of pi's.

#[path = "../tests/common/mod.rs"]
mod common;

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axo_ai::{
    AssistantBlock, AssistantEvent, AssistantMessage, DeviceCode, Error, LoginInteraction,
    LoginPrompt, LoginSelect, Message, SimpleStreamOptions, SystemMessage, TextBlock,
    ThinkingLevel, Transcript, UserBlock, UserMessage,
};
use axo_pi::{Credentials, Method};
use tokio::sync::Notify;

use common::Host;

const USAGE: &str =
    "usage: smoke <absolute bun path> [list | logins | usage | <provider>/<model>] [separate]";

/// How long a sign-in may take to ask its first question.
const FIRST_REQUEST: Duration = Duration::from_secs(30);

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

/// Records the first request a sign-in makes of the user, then refuses every question.
#[derive(Default)]
struct FirstRequest {
    seen: Mutex<Option<String>>,
    asked: Notify,
}

impl FirstRequest {
    fn record(&self, what: String) {
        let mut seen = self.seen.lock().unwrap();
        if seen.is_none() {
            *seen = Some(what);
            self.asked.notify_one();
        }
    }
}

#[async_trait]
impl LoginInteraction for FirstRequest {
    async fn open_url(&self, url: &str, _instructions: Option<&str>) {
        self.record(format!("open {url}"));
    }
    async fn device_code(&self, code: &DeviceCode) {
        self.record(format!(
            "device code {} at {}",
            code.user_code, code.verification_url
        ));
    }
    async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, Error> {
        self.record(format!("prompt {:?}", prompt.message));
        Err(Error::Auth("cancelled by the smoke run".into()))
    }
    async fn select(&self, select: &LoginSelect) -> Result<String, Error> {
        let options: Vec<_> = select.options.iter().map(|o| o.id.as_str()).collect();
        self.record(format!("select {:?} from {options:?}", select.message));
        Err(Error::Auth("cancelled by the smoke run".into()))
    }
    async fn progress(&self, message: &str) {
        self.record(format!("progress {message:?}"));
    }
}

/// Prints what pi can sign in to, then starts and cancels every OAuth sign-in.
async fn logins(host: &Host) {
    let options = host.pi.sign_in_options().await.unwrap();
    for option in &options {
        let methods: Vec<_> = option
            .methods
            .iter()
            .map(|(method, label)| format!("{method:?} ({label})"))
            .collect();
        println!(
            "{}\t{}\t{}",
            option.pi_provider,
            option.name,
            methods.join(", ")
        );
    }
    let mut failures = 0;
    for option in &options {
        if !option
            .methods
            .iter()
            .any(|(method, _)| *method == Method::Oauth)
        {
            continue;
        }
        let ui = FirstRequest::default();
        let outcome = tokio::select! {
            result = host.pi.sign_in(&option.pi_provider, Method::Oauth, &ui) => match result {
                // A refused question ends the flow; anything else is a flow that did not load.
                Err(_) if ui.seen.lock().unwrap().is_some() => Ok(()),
                Err(error) => Err(error.to_string()),
                Ok(()) => Err("signed in without asking anything".into()),
            },
            () = ui.asked.notified() => Ok(()),
            () = tokio::time::sleep(FIRST_REQUEST) => Err("asked nothing within 30 s".into()),
        };
        match outcome {
            Ok(()) => println!(
                "oauth {}: loads; first request: {}",
                option.pi_provider,
                ui.seen.lock().unwrap().as_deref().unwrap_or_default()
            ),
            Err(error) => {
                failures += 1;
                println!("oauth {}: FAILED: {error}", option.pi_provider);
            }
        }
    }
    println!("{failures} OAuth flow(s) failed");
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let bun = PathBuf::from(args.next().expect(USAGE));
    let mode = args.next().unwrap_or_else(|| "list".into());
    let credentials = match args.next().as_deref() {
        None => Credentials::Shared,
        Some("separate") => Credentials::Separate,
        Some(other) => panic!("unknown argument {other:?}; {USAGE}"),
    };

    assert!(std::env::var_os("HOME").is_some(), "HOME is not set");
    // The whole environment, your HOME included, so provider API keys and proxy settings reach
    // pi as they would in a shell, and the catalogs are fetched.
    let host = Host::start(&bun, |temp, options| {
        options.env = std::env::vars_os().collect();
        options.env.insert("TMPDIR".into(), temp.join("tmp").into());
        options.env.remove(std::ffi::OsStr::new("PI_OFFLINE"));
        options.credentials = credentials;
    })
    .await;
    let started = Instant::now();
    host.wait_running().await;
    println!("helper running after {:.1?}", started.elapsed());

    match mode.as_str() {
        "list" => {
            host.pi.refresh().await.unwrap();
            println!(
                "listed with catalogs after {:.1?}; set up: {}",
                started.elapsed(),
                host.pi.status().set_up
            );
            for account in host.pi.accounts() {
                println!(
                    "{}\t{}\t{:?}{}\t{} models",
                    account.provider,
                    account.name,
                    account.method,
                    if account.can_sign_out {
                        ", can sign out"
                    } else {
                        ""
                    },
                    account.models
                );
            }
        }
        "logins" => logins(&host).await,
        "usage" => {
            host.pi.refresh().await.unwrap();
            for account in host.pi.accounts() {
                match host.models.refresh_usage(&account.provider).await {
                    Ok(Some(report)) => println!("{}: {report:#?}", account.provider),
                    Ok(None) => println!("{}: (no usage reported)", account.provider),
                    Err(error) => println!("{}: ERROR: {error}", account.provider),
                }
            }
        }
        selector => {
            let selector = if selector.starts_with(axo_pi::PREFIX) {
                selector.to_owned()
            } else {
                format!("{}{selector}", axo_pi::PREFIX)
            };
            let provider = selector
                .split_once('/')
                .map(|(provider, _)| provider)
                .expect(USAGE);
            host.wait_provider(provider).await;
            if host.models.find(&selector).is_none() {
                // Newer than pi's built-in catalog: fetch the catalogs.
                host.pi.refresh().await.unwrap();
            }
            let model = host
                .models
                .find(&selector)
                .unwrap_or_else(|| panic!("{selector} is not listed"));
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
        }
    }
    host.close().await;
}
