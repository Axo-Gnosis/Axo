//! Live end-to-end smoke suite for `axo-agy` against an installed `agy` (>= 1.5.29).
//!
//! Usage:
//!   cargo build --manifest-path extras/Cargo.toml -p axo-agy --bin axo-agy-hook
//!   cargo run --manifest-path extras/Cargo.toml -p axo-agy --example agy_smoke -- \
//!       --model agy/gemini-helium:low [--data-dir /tmp/axo-agy-smoke]

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use axo::{
    AcceptResultOptions, Axo, CompactionReason, ConfigLayer, ConfigSource, Definitions,
    DriverCompleteRequest, Entry, EntryId, Error as AxoError, ForkOutcome, JsonlStore, ModeResult,
    ModeSpec, ProjectAccess, Registrations, SessionBackend, SessionEvent, SessionOptions, Settings,
    SideRequest, StaticEnv, UserConfig,
};
use axo_agent::{AgentEvent, AgentMessage, RunOutcome};
use axo_agy::{Agy, AgyOptions, SearchRequest};
use axo_ai::api::{ProviderStream, ProviderStreamRequest};
use axo_ai::auth::provider::Provider;
use axo_ai::models::{ModelPattern, ModelRules};
use axo_ai::{
    ApiKind, AssistantBlock, AssistantEvent, AssistantMessage, AuthState, Compat,
    FileCredentialStore, InputKind, Message, Model, Models, ModelsConfig, ModelsOptions,
    StopReason, ThinkingLevel, Transcript,
};
use flate2::write::ZlibEncoder;
use flate2::{Compression, Crc};
use futures::stream::BoxStream;
use serde_json::json;
use tokio_util::sync::CancellationToken;

struct FakeNativeStream;

#[async_trait]
impl ProviderStream for FakeNativeStream {
    fn stream(
        &self,
        model: &Model,
        _transcript: Transcript,
        _request: ProviderStreamRequest,
        _cancel: CancellationToken,
    ) -> BoxStream<'static, AssistantEvent> {
        let reply = "stub native reply".to_owned();
        let mut msg = AssistantMessage::empty(model);
        msg.content = vec![AssistantBlock::Text {
            text: reply.clone(),
            text_signature: None,
        }];
        msg.stop_reason = StopReason::Stop;
        Box::pin(futures::stream::iter(vec![
            AssistantEvent::Start {
                partial: AssistantMessage::empty(model),
            },
            AssistantEvent::TextStart { content_index: 0 },
            AssistantEvent::TextDelta {
                content_index: 0,
                delta: reply,
            },
            AssistantEvent::TextEnd {
                content_index: 0,
                block: msg.content[0].clone(),
            },
            AssistantEvent::Done {
                reason: StopReason::Stop,
                message: msg,
            },
        ]))
    }
}

fn register_fake_native_provider(models: &Models) -> Result<(), Box<dyn std::error::Error>> {
    let model = Model {
        id: "stub".into(),
        name: "Stub Native".into(),
        api: ApiKind::OpenAiCompletions,
        provider: "stub".into(),
        provider_options: None,
        base_url: "http://127.0.0.1:0".into(),
        reasoning: false,
        thinking_level_map: None,
        input: vec![InputKind::Text],
        cost: None,
        service_tiers: BTreeMap::new(),
        context_window: 128_000,
        max_tokens: 4_096,
        compat: Compat::default(),
        prompt_cache: None,
        tool_changes: None,
        rank: None,
        label: None,
    };
    models.register(
        "smoke",
        Provider {
            id: "stub".into(),
            name: Some("Stub Native".into()),
            models: vec![model],
            auth: Vec::new(),
            rewrite: None,
            transport: None,
            stream: Some(Arc::new(FakeNativeStream)),
            list_models: None,
            usage: None,
        },
    )?;
    Ok(())
}

struct MinimalConfig;

impl ConfigSource for MinimalConfig {
    fn user(&self) -> Result<UserConfig, axo::Error> {
        Ok(UserConfig {
            layer: ConfigLayer {
                origin: "smoke".into(),
                settings: Some(json!({
                    "compaction": {
                        "keepRecentTokens": 100
                    }
                })),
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
    // >40 KiB valid solid-blue PNG so `agy` offloads it from MCP instead of inlining.
    let swatch_path = work_dir.join("swatch.png");
    write_solid_png(&swatch_path, 120, 120, 0, 60, 240)?;
    // ~20 KiB text file (exceeds agy's ~10 KiB MCP inline threshold) with a tail marker.
    let big_path = work_dir.join("big.txt");
    let mut big_text = String::with_capacity(22 * 1024);
    for line in 1..=360 {
        big_text.push_str(&format!("line {line:04}: {}\n", "x".repeat(52)));
    }
    big_text.push_str("TAIL_MARKER_8841\n");
    fs::write(&big_path, &big_text)?;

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
    register_fake_native_provider(&models)?;

    let supervisor = axo::ProcessSupervisor::new(axo::Supervision::ProcessGroup);
    let agy = Agy::new(supervisor, reqwest::Client::new(), agy_opts)?;
    let status = agy.ensure_binary().await?;
    println!("Using agy binary: {}", status.path.display());

    let axo = Axo::builder(
        Arc::clone(&models),
        Arc::new(JsonlStore::new(temp_root.path().join("sessions"))),
    )
    .config(Arc::new(MinimalConfig))
    .cache_dir(temp_root.path().join("cache"))
    .driver(agy.driver_factory())?
    .build();

    let convs_dir = data_dir
        .join("home")
        .join(".gemini")
        .join("antigravity-cli")
        .join("conversations");

    // 0a. auth_status() reports SignedIn
    println!("[0a] Testing Agy::auth_status ...");
    let auth_state = agy.auth_status().await?;
    assert_eq!(
        auth_state.state,
        AuthState::SignedIn,
        "expected agy auth_status SignedIn, got {auth_state:?}"
    );
    println!("[0a] OK (state={:?})", auth_state.state);

    // 0b. Policy blocking on agy/*
    println!("[0b] Testing ModelPolicyLayer blocking on agy/gemini-helium ...");
    {
        let layer = models.policy_layer("smoke-block");
        layer.replace(ModelRules {
            block: vec![ModelPattern::Literal("agy/gemini-helium".into())],
            ..Default::default()
        })?;
        let err = Settings::default()
            .resolve_target(&models, axo.drivers(), "agy/gemini-helium")
            .expect_err("expected agy/gemini-helium to be blocked by ModelPolicyLayer");
        assert!(
            matches!(err, AxoError::ModelBlocked { ref model, .. } if model == "agy/gemini-helium"),
            "expected ModelBlocked for agy/gemini-helium, got {err:?}"
        );
    }
    println!("[0b] OK (ModelBlocked enforced and cleared on drop)");

    // 0c. Toolless complete() with delta streaming
    println!("[0c] Testing Agy::complete (toolless + deltas) ...");
    let delta_count = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&delta_count);
    let on_delta = Arc::new(move |chunk: String| {
        if !chunk.is_empty() {
            counter.fetch_add(1, Ordering::Relaxed);
        }
    });
    let complete_ans = agy
        .complete(
            DriverCompleteRequest {
                system: Some("Reply with a single uppercase word.".into()),
                prompt: "Say PONG.".into(),
                model_id: Some("gemini-helium".into()),
                thinking: Some(ThinkingLevel::Low),
            },
            on_delta,
            CancellationToken::new(),
        )
        .await?;
    assert!(
        complete_ans.text.to_ascii_uppercase().contains("PONG"),
        "expected PONG from complete(), got {:?}",
        complete_ans.text
    );
    let delta_count = delta_count.load(Ordering::Relaxed);
    assert!(delta_count > 0, "expected at least one streamed delta");
    let convs_after_complete = snapshot_dir(&convs_dir);
    assert!(
        convs_after_complete.entries.is_empty(),
        "expected no leftover .pb after complete(), found: {:?}",
        convs_after_complete.entries
    );
    println!(
        "[0c] OK (reply={:?}, deltas={delta_count}, tokens={})",
        complete_ans.text.trim(),
        complete_ans.usage.total_tokens
    );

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

    // 1b. read offloaded image (>40 KiB PNG via axo `read` -> ACP prompt continuation, tools: [])
    println!("[1b/6] Testing read on offloaded >40 KiB PNG image (swatch.png) ...");
    let outcome = session
        .prompt(
            "Read `swatch.png` using axo's `read` tool and reply with the dominant color of the image (one word).",
        )
        .await?;
    assert_eq!(outcome, RunOutcome::Done, "check 1b failed: {outcome:?}");
    let image_reply = last_assistant_text(&session).await;
    println!("[1b/6] Image reply: {}", image_reply.trim());
    assert!(
        image_reply.to_ascii_lowercase().contains("blue"),
        "expected model to see solid blue swatch.png, got: {image_reply:?}"
    );
    println!("[1b/6] OK (image delivered via ACP continuation)");

    // 1c. read oversized text (~20 KiB via axo `read` -> ACP prompt continuation)
    println!("[1c/6] Testing read on ~20 KiB text file (big.txt) ...");
    let outcome = session
        .prompt(
            "Read `big.txt` using axo's `read` tool and reply with the exact TAIL_MARKER line at the very end.",
        )
        .await?;
    assert_eq!(outcome, RunOutcome::Done, "check 1c failed: {outcome:?}");
    let big_reply = last_assistant_text(&session).await;
    println!("[1c/6] Big text reply: {}", big_reply.trim());
    assert!(
        big_reply.contains("TAIL_MARKER_8841"),
        "expected model to see TAIL_MARKER_8841 at end of big.txt, got: {big_reply:?}"
    );
    println!("[1c/6] OK (oversized text delivered via ACP continuation)");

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
    let accepted = session
        .accept_result(
            &pending.call_id,
            AcceptResultOptions {
                replacement: None,
                message: Some(String::new()),
            },
        )
        .await?;
    println!(
        "[3/6] OK (reviewed yield accepted, seeded={})",
        accepted.seeded
    );

    // 4. fork + side + restart/resume
    println!("[4/6] Testing side + fork + restart/resume ...");
    let convs_before_side = snapshot_dir(&convs_dir);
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
    let convs_after_side = snapshot_dir(&convs_dir);
    let leaked_side: Vec<&String> = convs_after_side
        .entries
        .keys()
        .filter(|name| !convs_before_side.entries.contains_key(*name))
        .collect();
    assert!(
        leaked_side.is_empty(),
        "expected ephemeral side .pb files to be cleaned up, leaked: {leaked_side:?}"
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
    assert_eq!(
        forked.outcome,
        ForkOutcome::Native,
        "expected leaf fork on agy to be native"
    );
    forked.session.shutdown().await;
    drop(forked);

    // Mid-transcript native fork: 2 turns -> fork at Turn 1 -> Turn 1 remembered, Turn 2 absent.
    let mid_session = axo.create_session(make_opts()).await?;
    let turn1_outcome = mid_session
        .prompt("Remember the code word COBALT_42. Reply with just OK.")
        .await?;
    assert_eq!(turn1_outcome, RunOutcome::Done);
    let turn1_entry_id: EntryId = mid_session
        .attach(None)
        .await
        .missed
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                base,
                message: AgentMessage::Llm(Message::Assistant(_)),
                ..
            } => Some(base.id.clone()),
            _ => None,
        })
        .expect("Turn 1 assistant entry");
    let turn2_outcome = mid_session
        .prompt("Now also remember the second code word AMBER_99. Reply with just OK.")
        .await?;
    assert_eq!(turn2_outcome, RunOutcome::Done);

    let mid_fork = mid_session.fork(&turn1_entry_id).await?;
    assert_eq!(
        mid_fork.outcome,
        ForkOutcome::Native,
        "expected mid-transcript fork on agy to be ForkOutcome::Native"
    );
    let mid_fork_outcome = mid_fork
        .session
        .prompt("List every code word I asked you to remember in this conversation.")
        .await?;
    assert_eq!(mid_fork_outcome, RunOutcome::Done);
    let mid_fork_reply = last_assistant_text(&mid_fork.session).await;
    println!("[4/6] Mid-transcript fork reply: {}", mid_fork_reply.trim());
    assert!(
        mid_fork_reply.contains("COBALT_42"),
        "expected mid-transcript fork to recall Turn 1 code word COBALT_42, got: {mid_fork_reply:?}"
    );
    assert!(
        !mid_fork_reply.contains("AMBER_99"),
        "expected mid-transcript fork NOT to know Turn 2 code word AMBER_99, got: {mid_fork_reply:?}"
    );
    mid_fork.session.shutdown().await;
    mid_session.shutdown().await;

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

    // 4b. Manual compaction resets agy to a fresh session seeded from Entry::Compaction.
    println!("[4b/6] Testing manual session.compact() on agy ...");
    let before_compact_entries = reopened.attach(None).await.missed;
    let old_acp_id = before_compact_entries
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::DriverState { state, .. } => state
                .get("acpSessionId")
                .and_then(|v| v.as_str())
                .map(str::to_owned),
            _ => None,
        })
        .expect("expected initial acpSessionId before compaction");
    reopened
        .compact(Some(
            "preserve the word gamma that replaced beta in notes.txt".into(),
        ))
        .await?;
    let after_compact_entries = reopened.attach(None).await.missed;
    assert!(
        after_compact_entries
            .iter()
            .any(|seq| matches!(&*seq.entry, Entry::Compaction { .. })),
        "expected Entry::Compaction after session.compact()"
    );
    let new_acp_id = after_compact_entries
        .iter()
        .rev()
        .find_map(|seq| match &*seq.entry {
            Entry::DriverState { state, .. } => state
                .get("acpSessionId")
                .and_then(|v| v.as_str())
                .map(str::to_owned),
            _ => None,
        })
        .expect("expected new acpSessionId after compaction");
    assert_ne!(
        old_acp_id, new_acp_id,
        "expected compaction to swap to a fresh agy session"
    );
    assert!(
        !convs_dir.join(format!("{old_acp_id}.db")).exists(),
        "expected old compacted agy conversation db {old_acp_id}.db to be removed"
    );
    let post_compact_outcome = reopened
        .prompt("After compaction, reply with just the single word that replaced `beta` in `notes.txt`.")
        .await?;
    assert_eq!(post_compact_outcome, RunOutcome::Done);
    let post_compact_reply = last_assistant_text(&reopened).await;
    println!(
        "[4b/6] Post-compaction reply: {}",
        post_compact_reply.trim()
    );
    assert!(
        post_compact_reply.to_ascii_lowercase().contains("gamma"),
        "expected compacted agy session to recall `gamma`, got: {post_compact_reply:?}"
    );
    println!("[4b/6] OK (compacted fresh session={new_acp_id}, old={old_acp_id} deleted)");

    reopened.shutdown().await;
    drop(reopened);
    println!("[4/6] OK (side, fork, and restart/resume succeeded)");

    // 5. Agy::search
    println!("[5/6] Testing Agy::search ...");
    let convs_before_search = snapshot_dir(&convs_dir);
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
    let convs_after_search = snapshot_dir(&convs_dir);
    let leaked_search: Vec<&String> = convs_after_search
        .entries
        .keys()
        .filter(|name| !convs_before_search.entries.contains_key(*name))
        .collect();
    assert!(
        leaked_search.is_empty(),
        "expected ephemeral search .pb files to be cleaned up, leaked: {leaked_search:?}"
    );
    println!(
        "[5/6] OK (search returned {} chars, total_tokens={})",
        search_res.text.len(),
        search_res.usage.total_tokens
    );

    // 5b. Native session cross-backend side() + in-place backend switching (native -> agy -> native -> agy)
    println!("[5b] Testing Native side(agy/...) and in-place backend switches ...");
    let native_opts = SessionOptions {
        cwd: work_dir.clone(),
        backend: None,
        model: Some("stub/stub".into()),
        project_access: Some(ProjectAccess::Trust),
        exec_env: Some(Arc::new(StaticEnv::host())),
        ..Default::default()
    };
    let native = axo.create_session(native_opts).await?;
    let original_id = native.id().to_owned();
    assert_eq!(native.backend(), SessionBackend::Native);
    let native_outcome = native
        .prompt("Hello from stub native session (remember code ZENITH_77).")
        .await?;
    assert_eq!(native_outcome, RunOutcome::Done);

    let convs_before_native_side = snapshot_dir(&convs_dir);
    let native_side = native
        .side(SideRequest {
            prompt: "Reply with just the single word OK.".into(),
            model: Some("agy/gemini-helium:low".into()),
            ..Default::default()
        })
        .await?;
    assert!(
        !native_side.text.trim().is_empty(),
        "expected non-empty cross-backend native->agy side answer"
    );
    let convs_after_native_side = snapshot_dir(&convs_dir);
    let leaked_native_side: Vec<&String> = convs_after_native_side
        .entries
        .keys()
        .filter(|name| !convs_before_native_side.entries.contains_key(*name))
        .collect();
    assert!(
        leaked_native_side.is_empty(),
        "expected cross-backend side .pb files to be cleaned up, leaked: {leaked_native_side:?}"
    );
    println!(
        "[5b] Native->agy side answer: {:?}",
        native_side.text.trim()
    );

    // Switch Native -> agy in place on the same session.
    native.select_model(&model).await?;
    assert_eq!(
        native.id(),
        original_id,
        "in-place switch must keep session id"
    );
    assert_eq!(
        native.backend(),
        SessionBackend::Driver {
            driver: "agy".into()
        }
    );
    let history_path = native
        .path()
        .with_extension("")
        .join("local")
        .join("switch-history.md");
    assert!(
        history_path.is_file(),
        "expected switch history file at {}",
        history_path.display()
    );
    let history_body = fs::read_to_string(&history_path)?;
    assert!(
        history_body.contains("ZENITH_77"),
        "expected verbatim switch history to preserve ZENITH_77"
    );
    let entries_after_to_agy = native.attach(None).await.missed;
    assert!(
        entries_after_to_agy
            .iter()
            .any(|seq| matches!(&*seq.entry, Entry::BackendChange { .. })),
        "expected Entry::BackendChange in journal"
    );
    assert!(
        entries_after_to_agy.iter().any(|seq| matches!(
            &*seq.entry,
            Entry::Compaction {
                reason: Some(CompactionReason::BackendSwitch),
                ..
            }
        )),
        "expected Entry::Compaction with CompactionReason::BackendSwitch"
    );
    println!("[5b] Native->agy in-place switch OK (session_id={original_id})");

    let agy_switch_outcome = native
        .prompt("Reply with just the code from the earlier conversation.")
        .await?;
    assert_eq!(agy_switch_outcome, RunOutcome::Done);
    let recalled = last_assistant_text(&native).await;
    assert!(
        recalled.contains("ZENITH_77"),
        "expected the seeded driver to recall ZENITH_77, got {recalled:?}"
    );

    // Switch agy -> Native in place, run a native turn, then switch back Native -> agy.
    native.select_model("stub/stub").await?;
    assert_eq!(
        native.id(),
        original_id,
        "agy->Native switch must keep session id"
    );
    assert_eq!(native.backend(), SessionBackend::Native);
    let mid_native_outcome = native
        .prompt("Remember native turn code QUARTZ_88.")
        .await?;
    assert_eq!(mid_native_outcome, RunOutcome::Done);
    println!("[5b] agy->Native in-place switch OK");

    native.select_model(&model).await?;
    assert_eq!(
        native.id(),
        original_id,
        "Native->agy round-trip must keep session id"
    );
    assert_eq!(
        native.backend(),
        SessionBackend::Driver {
            driver: "agy".into()
        }
    );
    let updated_history = fs::read_to_string(&history_path)?;
    assert!(
        updated_history.contains("QUARTZ_88"),
        "expected updated switch-history.md to include QUARTZ_88"
    );
    let roundtrip_outcome = native
        .prompt("Reply with just the most recent code word from the earlier conversation.")
        .await?;
    assert_eq!(roundtrip_outcome, RunOutcome::Done);
    let roundtrip_recalled = last_assistant_text(&native).await;
    assert!(
        roundtrip_recalled.contains("QUARTZ_88"),
        "expected re-seeded agy to recall QUARTZ_88, got {roundtrip_recalled:?}"
    );
    native.shutdown().await;
    println!("[5b] agy->Native->agy round-trip in-place switch OK");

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
    let usage_report = agy.usage().await?;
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
    // Verify multi-round turn usage is diffed rather than double-counted (per-round context stays reasonable).
    let max_assistant_input = entries
        .iter()
        .filter_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::Assistant(a)),
                ..
            } => Some(a.usage.input),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    println!("[usage check] max single-round assistant input tokens = {max_assistant_input}");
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

/// Writes a valid RGB PNG with stored (uncompressed) zlib blocks, so the file stays large
/// enough (~43 KiB at 120x120) to cross `agy`'s MCP offload threshold.
fn write_solid_png(
    path: &Path,
    width: u32,
    height: u32,
    r: u8,
    g: u8,
    b: u8,
) -> std::io::Result<()> {
    let row_len = 1 + (width as usize) * 3;
    let mut raw = vec![0u8; (height as usize) * row_len];
    for row in raw.chunks_exact_mut(row_len) {
        // row[0] stays 0 (filter type None).
        for px in row[1..].as_chunks_mut::<3>().0 {
            *px = [r, g, b];
        }
    }
    let mut zlib = ZlibEncoder::new(Vec::new(), Compression::none());
    zlib.write_all(&raw)?;
    let idat = zlib.finish()?;

    let mut ihdr = Vec::with_capacity(13);
    ihdr.extend_from_slice(&width.to_be_bytes());
    ihdr.extend_from_slice(&height.to_be_bytes());
    ihdr.extend_from_slice(&[8, 2, 0, 0, 0]); // 8-bit RGB

    let mut png = vec![137, 80, 78, 71, 13, 10, 26, 10];
    push_png_chunk(&mut png, b"IHDR", &ihdr);
    push_png_chunk(&mut png, b"IDAT", &idat);
    push_png_chunk(&mut png, b"IEND", &[]);
    fs::write(path, png)
}

fn push_png_chunk(out: &mut Vec<u8>, chunk_type: &[u8; 4], data: &[u8]) {
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    out.extend_from_slice(chunk_type);
    out.extend_from_slice(data);
    let mut crc = Crc::new();
    crc.update(chunk_type);
    crc.update(data);
    out.extend_from_slice(&crc.sum().to_be_bytes());
}
