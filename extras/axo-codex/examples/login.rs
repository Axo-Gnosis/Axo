//! Provider login through `Models::login` with both Axo-Extras providers registered: prints
//! what the login asks for and answers prompts from stdin. Both logins first ask for a method
//! (blank picks the default, the browser). The browser logins print the authorize URL, then
//! complete on the local callback or on a redirect URL / code pasted into stdin; the headless
//! methods print a device code (`openai-codex`) or ask for the pasted `code#state`
//! (`anthropic-auth`).
//!
//! `cargo run -p axo-codex --example login -- --dir <dir> <provider> [--usage]`
//!
//! It then prints the account's usage report; `--usage` skips the login and only prints it.
//!
//! The credential lands in `<dir>/auth.json` under the `axo-extras` registration's slot.

use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use axo_ai::{
    DeviceCode, Error, FileCredentialStore, LoginInteraction, LoginPrompt, LoginSelect, Models,
    ModelsConfig, ModelsOptions,
};

/// Renders login requests on stdout and reads answers from stdin.
struct Stdin;

/// One trimmed, non-blank line from stdin; `None` on no stdin, EOF or a blank line.
async fn read_line() -> Option<String> {
    // Tokio's stdin read cannot be cancelled and would block runtime shutdown once the
    // callback wins; a detached thread does not delay process exit.
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let mut line = String::new();
        let line = match std::io::stdin().read_line(&mut line) {
            Ok(read) if read > 0 => Some(line),
            _ => None,
        };
        let _ = tx.send(line);
    });
    rx.await
        .ok()
        .flatten()
        .map(|line| line.trim().to_owned())
        .filter(|line| !line.is_empty())
}

#[async_trait]
impl LoginInteraction for Stdin {
    async fn open_url(&self, url: &str, instructions: Option<&str>) {
        println!("Open this URL in your browser to log in:\n{url}\n");
        if let Some(instructions) = instructions {
            println!("{instructions}");
        }
    }

    async fn device_code(&self, code: &DeviceCode) {
        println!("Enter code {} at {}", code.user_code, code.verification_url);
    }

    async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, Error> {
        println!("{}:", prompt.message);
        // No stdin, EOF or a blank line: let a login with a browser callback keep waiting.
        read_line().await.ok_or(Error::InputUnavailable)
    }

    /// A number or an id; a blank line or no input picks the default, else the first option.
    async fn select(&self, select: &LoginSelect) -> Result<String, Error> {
        println!("{}", select.message);
        for (index, option) in select.options.iter().enumerate() {
            println!("  {}. {}", index + 1, option.label);
        }
        let Some(line) = read_line().await else {
            return select
                .default
                .clone()
                .or_else(|| select.options.first().map(|option| option.id.clone()))
                .ok_or_else(|| Error::Auth("nothing to select".into()));
        };
        let chosen = match line.parse::<usize>() {
            Ok(number) => number
                .checked_sub(1)
                .and_then(|index| select.options.get(index)),
            Err(_) => select.options.iter().find(|option| option.id == line),
        };
        chosen
            .map(|option| option.id.clone())
            .ok_or_else(|| Error::Auth(format!("no such option: {line}")))
    }

    async fn progress(&self, message: &str) {
        println!("{message}");
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut dir = None;
    let mut provider = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--dir" => dir = args.next().map(PathBuf::from),
            "--usage" => {}
            _ => provider = Some(arg),
        }
    }
    let dir = dir.ok_or("--dir is required")?;
    let provider = provider.ok_or("a provider id is required")?;
    std::fs::create_dir_all(&dir)?;

    let models = Models::load(ModelsOptions {
        cache_dir: None,
        extended_context: false,
        config: ModelsConfig::default(),
        credentials: Arc::new(FileCredentialStore::new(dir.join("auth.json"))),
        http_client: None,
        websocket_client: None,
    })
    .await?;
    models.register("axo-extras", axo_codex::provider(reqwest::Client::new()))?;
    models.register("axo-extras", axo_anthropic_auth::provider()?)?;
    if !std::env::args().any(|arg| arg == "--usage") {
        models.login(&provider, &Stdin).await?;
        println!(
            "Logged in to {provider}; credentials saved to {}",
            dir.join("auth.json").display()
        );
    }
    println!("{:#?}", models.refresh_usage(&provider).await?);
    Ok(())
}
