//! Live end-to-end smoke suite for `axo-agy` against an installed `agy` (>= 1.5.29).
//!
//! Usage:
//!   cargo build --manifest-path extras/Cargo.toml -p axo-agy --bin axo-agy-hook
//!   cargo run --manifest-path extras/Cargo.toml -p axo-agy --example agy_smoke -- \
//!       --model agy/gemini-helium:low [--data-dir /tmp/axo-agy-smoke]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use axo::{
    AcceptResultOptions, Axo, ConfigLayer, ConfigSource, Definitions, Entry, EntryId, JsonlStore,
    ModeResult, ModeSpec, ProjectAccess, Registrations, SessionBackend, SessionEvent,
    SessionOptions, SideRequest, StaticEnv, UserConfig,
};
use axo_agent::{AgentEvent, AgentMessage, RunOutcome};
use axo_agy::{Agy, AgyOptions, SearchRequest};
use axo_ai::{FileCredentialStore, Message, Models, ModelsConfig, ModelsOptions, ThinkingLevel};
use serde_json::json;
use tokio_util::sync::CancellationToken;

struct MinimalConfig;

impl ConfigSource for MinimalConfig {
    fn user(&self) -> Result<UserConfig, axo::Error> {
        Ok(UserConfig {
            layer: ConfigLayer {
                origin: "smoke".into(),
                settings: Some(json!({})),
                ..Default::default()
            },
            context_files: Vec::new(),
        })
    }

    fn project(&self, _cwd: &Path) -> Result<ConfigLayer, axo::Error> {
        Ok(ConfigLayer::default())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct DirSnapshot {
    exists: bool,
    entries: BTreeMap<String, Option<u128>>,
}

fn snapshot_dir(path: &Path) -> DirSnapshot {
    let Ok(read_dir) = fs::read_dir(path) else {
        return DirSnapshot {
            exists: path.exists(),
            entries: BTreeMap::new(),
        };
    };
    let mut entries = BTreeMap::new();
    for entry in read_dir.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let mtime = entry
            .metadata()
            .ok()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos());
        entries.insert(name, mtime);
    }
    DirSnapshot {
        exists: true,
        entries,
    }
}

fn parse_args() -> (String, Option<PathBuf>, Option<PathBuf>) {
    let mut model = "agy/gemini-helium:low".to_owned();
    let mut data_dir: Option<PathBuf> = None;
    let mut hook_binary: Option<PathBuf> = None;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--model" => {
                if let Some(val) = args.next() {
                    model = val;
                }
            }
            "--data-dir" => {
                if let Some(val) = args.next() {
                    data_dir = Some(PathBuf::from(val));
                }
            }
            "--hook-binary" => {
                if let Some(val) = args.next() {
                    hook_binary = Some(PathBuf::from(val));
                }
            }
            other => {
                eprintln!("Unknown argument: {other}");
                std::process::exit(2);
            }
        }
    }
    (model, data_dir, hook_binary)
}

fn plan_mode() -> ModeSpec {
    ModeSpec {
        name: "plan".into(),
        description: "Produce a short reviewed plan and finish with yield.".into(),
        result: Some(ModeResult {
            schema: json!({
                "type": "object",
                "properties": {
                    "summary": { "type": "string" }
                },
                "required": ["summary"],
                "additionalProperties": false
            }),
            review: true,
            then: None,
        }),
        body:
            "Write a concise one-sentence plan and submit it via yield with {\"summary\": \"...\"}."
                .into(),
        ..Default::default()
    }
}

fn host_registrations() -> Registrations {
    let mut definitions = Definitions::default();
    definitions.modes.push(plan_mode());
    Registrations {
        definitions,
        ..Default::default()
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let (model, data_dir_arg, hook_binary_arg) = parse_args();
    let home_gemini = std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".gemini"));
    let gemini_config_dir = home_gemini.as_deref().map(|p| p.join("config"));
    let gemini_cli_dir = home_gemini.as_deref().map(|p| p.join("antigravity-cli"));
    let gemini_convs_dir = gemini_cli_dir.as_deref().map(|p| p.join("conversations"));
    let config_before = gemini_config_dir.as_deref().map(snapshot_dir);
    let cli_before = gemini_cli_dir.as_deref().map(snapshot_dir);
    let convs_before = gemini_convs_dir.as_deref().map(snapshot_dir);

    let temp_root = tempfile::tempdir()?;
    let work_dir = temp_root.path().join("workspace");
    fs::create_dir_all(&work_dir)?;
    let notes_path = work_dir.join("notes.txt");
    fs::write(&notes_path, "alpha\nbeta\n")?;

    let data_dir = data_dir_arg.unwrap_or_else(|| temp_root.path().join("agy-data"));
    let mut agy_opts = AgyOptions::new(&data_dir);
    agy_opts.hook_binary = hook_binary_arg;

    let models_config = ModelsConfig::parse_jsonc(&json!({ "providers": {} }).to_string())?;
    let models = Arc::new(
        Models::load(ModelsOptions {
            http_client: None,
            websocket_client: None,
            cache_dir: None,
            config: models_config,
            extended_context: false,
            credentials: Arc::new(FileCredentialStore::new(temp_root.path().join("auth.json"))),
        })
        .await?,
    );

    let supervisor = axo::ProcessSupervisor::new(axo::Supervision::ProcessGroup);
    let agy = Agy::new(supervisor, reqwest::Client::new(), agy_opts)?;
    let status = agy
        .binary_status()
        .ok_or("`agy` binary not found on PATH; install `agy` before running smoke")?;
    println!("Using agy binary: {}", status.path.display());

    let axo = Axo::builder(
        models,
        Arc::new(JsonlStore::new(temp_root.path().join("sessions"))),
    )
    .config(Arc::new(MinimalConfig))
    .cache_dir(temp_root.path().join("cache"))
    .driver(agy.driver_factory())?
    .build();

    let make_opts = || SessionOptions {
        cwd: work_dir.clone(),
        backend: None,
        model: Some(model.clone()),
        project_access: Some(ProjectAccess::Trust),
        exec_env: Some(Arc::new(StaticEnv::host())),
        host: host_registrations(),
        ..Default::default()
    };

    let session = axo.create_session(make_opts()).await?;
    assert_eq!(
        session.backend(),
        SessionBackend::Driver {
            driver: "agy".into()
        }
    );

    // 1. read + edit + bash(async)->wait + codemode
    println!("[1/6] Testing read + edit + bash(async)->wait + codemode ...");
    let outcome = session
        .prompt(
            "Do all four steps using axo tools:\n\
             1. Read `notes.txt`.\n\
             2. Edit `notes.txt` to replace `beta` with `gamma`.\n\
             3. Start an async bash command (`async: true`) running `sleep 1 && echo bg-smoke-ok`, then call `wait` until it completes.\n\
             4. Run `codemode` to evaluate `1 + 2` and report the result in your final reply.",
        )
        .await?;
    assert_eq!(outcome, RunOutcome::Done, "check 1 failed: {outcome:?}");
    let updated_notes = fs::read_to_string(&notes_path)?;
    assert!(
        updated_notes.contains("gamma"),
        "expected notes.txt to contain gamma, got: {updated_notes:?}"
    );
    println!("[1/6] OK (notes.txt updated)");

    // 2. mid-turn steer
    println!("[2/6] Testing mid-turn steer ...");
    let (outcome, steered) = {
        let mut events = session.subscribe();
        let steer_handle = tokio::spawn(async move {
            while let Ok(ev) = events.recv().await {
                if matches!(
                    &*ev,
                    SessionEvent::Agent(AgentEvent::ToolExecutionStart { .. })
                ) {
                    return true;
                }
            }
            false
        });
        tokio::pin!(steer_handle);
        let prompt_fut = session.prompt(
            "Run a bash command `sleep 2 && echo steer-base` and then reply with its output.",
        );
        tokio::pin!(prompt_fut);
        let mut steered = false;
        let outcome = loop {
            tokio::select! {
                res = &mut prompt_fut => break res?,
                started = &mut steer_handle, if !steered => {
                    steered = true;
                    if started.unwrap_or(false) {
                        session
                            .steer("Mid-turn steer: include the exact token STEER_ACK_42 in your final reply.")
                            .await?;
                    }
                }
            }
        };
        (outcome, steered)
    };
    assert_eq!(outcome, RunOutcome::Done, "check 2 failed: {outcome:?}");
    println!("[2/6] OK (mid-turn steer delivered={steered})");

    // 3. set_mode + reviewed yield
    println!("[3/6] Testing set_mode + reviewed yield ...");
    session.set_mode(Some("plan")).await?;
    let outcome = session
        .prompt("Submit a one-sentence plan for testing `notes.txt` using the mode's `yield` tool.")
        .await?;
    assert_eq!(outcome, RunOutcome::Done, "check 3 failed: {outcome:?}");
    let pending = session
        .attach(None)
        .await
        .live
        .pending_result
        .expect("expected pending reviewed mode result after yield");
    println!(
        "[3/6] Captured pending reviewed yield (call_id={}, mode={}): {}",
        pending.call_id, pending.mode, pending.result
    );
    session
        .accept_result(
            &pending.call_id,
            AcceptResultOptions {
                replacement: None,
                message: Some(String::new()),
            },
        )
        .await?;
    println!("[3/6] OK (reviewed yield accepted)");

    // 4. fork + side + restart/resume
    println!("[4/6] Testing side + fork + restart/resume ...");
    let side_res = session
        .side(SideRequest {
            prompt: "In one short sentence, what word replaced `beta` in `notes.txt`?".into(),
            ..Default::default()
        })
        .await?;
    println!("[4/6] Side answer: {}", side_res.text.trim());

    let parent_thinking_before = session.thinking();
    let side_override = session
        .side(SideRequest {
            prompt: "Reply with just the single word OK.".into(),
            model: Some("agy/gemini-helium:medium".into()),
            ..Default::default()
        })
        .await?;
    assert_eq!(
        session.thinking(),
        parent_thinking_before,
        "side() thinking override must not mutate parent session selection"
    );
    println!(
        "[4/6] Side override answer (parent thinking unchanged={parent_thinking_before:?}): {}",
        side_override.text.trim()
    );

    let attached = session.attach(None).await;
    let leaf_id: EntryId = attached
        .missed
        .iter()
        .rev()
        .find_map(|seq| seq.entry.id().map(|id| EntryId(id.to_owned())))
        .expect("session should have a leaf entry");
    let forked = session.fork(&leaf_id).await?;
    forked.session.shutdown().await;
    drop(forked);

    let session_path = session.path().to_path_buf();
    session.shutdown().await;
    drop(session);

    let reopened = axo.open_session(&session_path, make_opts()).await?;
    let resume_outcome = reopened
        .prompt("Reply with just the single word we wrote into `notes.txt` instead of `beta`.")
        .await?;
    assert_eq!(
        resume_outcome,
        RunOutcome::Done,
        "check 4 resume failed: {resume_outcome:?}"
    );
    let resumed_reply = last_assistant_text(&reopened).await;
    println!("[4/6] Resumed reply: {}", resumed_reply.trim());
    assert!(
        resumed_reply.to_ascii_lowercase().contains("gamma"),
        "expected resumed session to recall `gamma`, got: {resumed_reply:?}"
    );
    reopened.shutdown().await;
    drop(reopened);
    println!("[4/6] OK (side, fork, and restart/resume succeeded)");

    // 5. Agy::search
    println!("[5/6] Testing Agy::search ...");
    let search_res = agy
        .search(
            SearchRequest {
                query: "What programming language is Cargo the package manager for?".into(),
                model: None,
                thinking: Some(ThinkingLevel::Low),
            },
            CancellationToken::new(),
        )
        .await?;
    assert!(
        !search_res.text.trim().is_empty(),
        "expected non-empty Agy::search response"
    );
    println!(
        "[5/6] OK (search returned {} chars, total_tokens={})",
        search_res.text.len(),
        search_res.usage.total_tokens
    );

    // Every `agy acp` operation (main session, side, fork, resume, search) must leave
    // `~/.gemini/config` and `~/.gemini/antigravity-cli` completely untouched.
    if let (Some(path), Some(before)) = (gemini_config_dir.as_deref(), config_before.as_ref()) {
        assert_eq!(
            *before,
            snapshot_dir(path),
            "~/.gemini/config was unexpectedly modified during agy acp runs!"
        );
    }
    if let (Some(path), Some(before)) = (gemini_cli_dir.as_deref(), cli_before.as_ref()) {
        assert_eq!(
            *before,
            snapshot_dir(path),
            "~/.gemini/antigravity-cli was unexpectedly modified during agy acp runs!"
        );
    }

    // 6. Agy::usage
    println!("[6/6] Testing Agy::usage ...");
    let usage_report = agy.usage(CancellationToken::new()).await?;
    println!("[6/6] OK (usage={usage_report:?})");

    agy.shutdown().await;

    // Offline journal verification via open_session_read
    let (header, entries) = axo.open_session_read(&session_path).await?;
    assert_eq!(
        header.backend,
        SessionBackend::Driver {
            driver: "agy".into()
        }
    );
    assert!(
        entries
            .iter()
            .any(|seq| matches!(&*seq.entry, Entry::DriverState { driver, .. } if driver == "agy")),
        "expected persisted Entry::DriverState for agy"
    );
    let projected = axo::project(&entries, None);
    for (idx, msg) in projected.messages.iter().enumerate() {
        if let AgentMessage::Llm(Message::Assistant(assistant)) = msg {
            let call_ids: Vec<&str> = assistant.tool_calls().map(|c| c.id.as_str()).collect();
            for (offset, call_id) in call_ids.iter().enumerate() {
                match projected.messages.get(idx + 1 + offset) {
                    Some(AgentMessage::Llm(Message::ToolResult(res))) => {
                        assert_eq!(
                            res.tool_call_id, *call_id,
                            "broken call-result adjacency at projected index {idx}"
                        );
                    }
                    other => panic!(
                        "expected ToolResult for {call_id} immediately after Assistant at {idx}, got {other:?}"
                    ),
                }
            }
        }
    }

    // `agy usage --json` has no `--gemini-dir` flag and touches its own CLI log,
    // so verify config and personal conversations remain untouched after step 6 too.
    if let (Some(path), Some(before)) = (gemini_config_dir.as_deref(), config_before.as_ref()) {
        assert_eq!(
            *before,
            snapshot_dir(path),
            "~/.gemini/config was unexpectedly modified!"
        );
    }
    if let (Some(path), Some(before)) = (gemini_convs_dir.as_deref(), convs_before.as_ref()) {
        assert_eq!(
            *before,
            snapshot_dir(path),
            "~/.gemini/antigravity-cli/conversations was unexpectedly modified!"
        );
    }

    println!("ALL SMOKE CHECKS PASSED.");
    Ok(())
}

async fn last_assistant_text(session: &axo::Session) -> String {
    let attached = session.attach(None).await;
    attached
        .live
        .messages
        .iter()
        .rev()
        .find_map(|msg| match msg {
            AgentMessage::Llm(Message::Assistant(assistant)) => {
                let text: String = assistant
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        axo_ai::AssistantBlock::Text { text, .. } => Some(text.as_str()),
                        _ => None,
                    })
                    .collect();
                (!text.trim().is_empty()).then_some(text)
            }
            _ => None,
        })
        .unwrap_or_default()
}
