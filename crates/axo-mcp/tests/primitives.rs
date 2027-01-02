#![cfg(all(feature = "server", feature = "client"))]

//! Offline integration tests for MCP primitives:
//! - `mcp://` resources (`mcp://<server>/` listing with `ui://` filtering, `:443` text resource,
//!   PNG image attachment as `UserBlock::Image`, binary resource summary)
//! - `/<server>:<prompt>` slash commands (`CommandPolicy::Queued`, `argument_hint`, JSON Schema
//!   `parameters`, `parse_command`/`run_command` submitting text + image)
//! - SEP-2640 MCP-bundled skills (`skill://` listing/file read, `Session::render_skill`,
//!   `/<server>:<name>` expansion, SHA-256 tamper rejection as `Error::Host`, refresh invalidation)

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axo::{CommandKind, CommandPolicy};
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{ScriptedTurn, UserBlock};
use axo_mcp::{
    McpConfig, McpManager, McpManagerOptions, McpProtocolMode, McpServerConfig, McpServerSource,
};
use base64::Engine as _;
use common::{
    last_user_message, make_test_axo, session_opts, spawn_mcp_http, test_supervisor,
    tool_result_has_image, tool_result_text,
};
use rmcp::handler::server::ServerHandler;
use rmcp::model::{
    ContentBlock, GetPromptRequestParams, GetPromptResult, GetSkillRequestParams, GetSkillResult,
    Implementation, ListPromptsResult, ListResourceTemplatesResult, ListResourcesResult,
    ListSkillsResult, PaginatedRequestParams, Prompt, PromptArgument, PromptMessage,
    ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, Resource,
    ResourceContents, ResourceTemplate, Role, ServerCapabilities, ServerConfig, Skill as McpSkill,
    SkillFrontmatter, SkillResource, SkillResources,
};
use rmcp::service::{RequestContext, RoleServer};
use serde_json::{Value, json};

// Standard valid 1x1 transparent PNG (base64).
const TINY_PNG_B64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNkYAAAAAYAAjCB0C8AAAAASUVORK5CYII=";

const SKILL_MD_CONTENT: &str = "---\nname: deploy-app\ndescription: Deploy application safely\n---\nDeploy target $1 with extra checks.\n";
const SKILL_REF_CONTENT: &str = "Reference checklist: run migrations before switching traffic.";

#[derive(Clone)]
struct RichMcpServer {
    tamper_skill: Arc<AtomicBool>,
}

impl RichMcpServer {
    fn skill_entry(&self) -> McpSkill {
        let skill_uri = "https://skills.example/deploy-app/SKILL.md";
        let ref_uri = "https://skills.example/deploy-app/checklist.md";
        let fm = SkillFrontmatter::new("deploy-app", "Deploy application safely");
        let files = vec![
            SkillResource::from_bytes(skill_uri, SKILL_MD_CONTENT.as_bytes()),
            SkillResource::from_bytes(ref_uri, SKILL_REF_CONTENT.as_bytes()),
        ];
        McpSkill::new(skill_uri, fm, SkillResources::Files(files))
    }
}

impl ServerHandler for RichMcpServer {
    fn get_info(&self) -> ServerConfig {
        let caps = ServerCapabilities::builder()
            .enable_resources()
            .enable_prompts()
            .enable_skills()
            .build();
        ServerConfig::new(caps)
            .with_protocol_version(ProtocolVersion::V_2026_07_28)
            .with_server_info(Implementation::new("rich-mcp", "0.1.0"))
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, rmcp::ErrorData> {
        Ok(ListResourcesResult::with_all_items(vec![
            Resource::new("https://host:443/spec.txt", "spec")
                .with_mime_type("text/plain")
                .with_description("Text spec"),
            Resource::new("mem://logo.png", "logo")
                .with_mime_type("image/png")
                .with_description("PNG logo"),
            Resource::new("mem://archive.bin", "archive")
                .with_mime_type("application/octet-stream"),
            Resource::new("ui://widget/panel", "panel").with_mime_type("text/html;profile=mcp-app"),
        ]))
    }

    async fn list_resource_templates(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourceTemplatesResult, rmcp::ErrorData> {
        Ok(ListResourceTemplatesResult::with_all_items(vec![
            ResourceTemplate::new("mem://docs/{slug}", "doc-template"),
            ResourceTemplate::new("ui://modal/{id}", "ui-template")
                .with_mime_type("text/html;profile=mcp-app"),
        ]))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, rmcp::ErrorData> {
        let contents = match request.uri.as_str() {
            "https://host:443/spec.txt" => vec![ResourceContents::text(
                "Spec over HTTPS port 443",
                &request.uri,
            )],
            "mem://logo.png" => {
                vec![ResourceContents::blob(TINY_PNG_B64, &request.uri).with_mime_type("image/png")]
            }
            "mem://archive.bin" => vec![
                ResourceContents::blob(
                    base64::engine::general_purpose::STANDARD.encode([0u8, 1, 2, 3, 255]),
                    &request.uri,
                )
                .with_mime_type("application/octet-stream"),
            ],
            "https://skills.example/deploy-app/SKILL.md" => {
                let text = if self.tamper_skill.load(Ordering::SeqCst) {
                    "TAMPERED CONTENT"
                } else {
                    SKILL_MD_CONTENT
                };
                vec![ResourceContents::text(text, &request.uri)]
            }
            "https://skills.example/deploy-app/checklist.md" => {
                vec![ResourceContents::text(SKILL_REF_CONTENT, &request.uri)]
            }
            other => {
                return Err(rmcp::ErrorData::resource_not_found(
                    format!("unknown resource {other}"),
                    None,
                ));
            }
        };
        Ok(ReadResourceResult::new(contents).into())
    }

    async fn list_prompts(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListPromptsResult, rmcp::ErrorData> {
        Ok(ListPromptsResult::with_all_items(vec![Prompt::new(
            "review",
            Some("Review a target file"),
            Some(vec![
                PromptArgument::new("file")
                    .with_description("Path to review")
                    .with_required(true),
                PromptArgument::new("focus").with_description("Optional focus area"),
            ]),
        )]))
    }

    async fn get_prompt(
        &self,
        request: GetPromptRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<rmcp::model::GetPromptResponse, rmcp::ErrorData> {
        let args = request.arguments.unwrap_or_default();
        let file = args
            .get("file")
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        let focus = args
            .get("focus")
            .and_then(Value::as_str)
            .unwrap_or("general");
        let res = GetPromptResult::new(vec![
            PromptMessage::new_text(Role::User, format!("Review {file} focusing on {focus}.")),
            PromptMessage::new(Role::User, ContentBlock::image(TINY_PNG_B64, "image/png")),
        ])
        .with_description("Review prompt");
        Ok(res.into())
    }

    async fn list_skills(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListSkillsResult, rmcp::ErrorData> {
        Ok(ListSkillsResult::with_all_items(vec![self.skill_entry()]))
    }

    async fn get_skill(
        &self,
        _request: GetSkillRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<GetSkillResult, rmcp::ErrorData> {
        Ok(GetSkillResult::new(self.skill_entry()).with_ttl_ms(60_000))
    }
}

#[tokio::test]
async fn mcp_resources_prompts_and_sep2640_skills_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let tamper = Arc::new(AtomicBool::new(false));
    let tamper_c = Arc::clone(&tamper);
    let server = spawn_mcp_http(
        move || {
            Ok(RichMcpServer {
                tamper_skill: Arc::clone(&tamper_c),
            })
        },
        false,
    )
    .await;

    let mgr = McpManager::new(McpManagerOptions::new(test_supervisor())).unwrap();
    let mut http_cfg = McpServerConfig::http(&server.url);
    http_cfg.protocol = McpProtocolMode::Auto;
    let mut cfg = McpConfig::default();
    cfg.mcp_servers.insert("rich".into(), http_cfg);
    mgr.set_servers(McpServerSource::User, cfg).await;

    let st = mgr.connect(None, "rich").await.unwrap();
    assert_eq!(st.resource_count, 6); // 4 resources + 2 templates (filtered at read time)
    assert_eq!(st.prompt_count, 1);
    assert_eq!(st.skill_count, 1);

    let (axo, api) = make_test_axo(
        dir.path(),
        vec![
            // Turn 1: model reads mcp:// listing, :443 text resource, PNG image resource, and binary resource.
            ScriptedTurn::Reply(reply_tool_calls(&[
                ("list", "read", json!({"path": "mcp://rich/"})),
                (
                    "spec",
                    "read",
                    json!({"path": "mcp://rich/https://host:443/spec.txt"}),
                ),
                ("img", "read", json!({"path": "mcp://rich/mem://logo.png"})),
                (
                    "bin",
                    "read",
                    json!({"path": "mcp://rich/mem://archive.bin"}),
                ),
                (
                    "skill_list",
                    "read",
                    json!({"path": "skill://rich:deploy-app/"}),
                ),
                (
                    "skill_ref",
                    "read",
                    json!({"path": "skill://rich:deploy-app/checklist.md"}),
                ),
            ])),
            ScriptedTurn::Reply(reply_text("resources ok")),
            // Turn 2: reply to `/rich:review` prompt command
            ScriptedTurn::Reply(reply_text("prompt ok")),
            // Turn 3: reply to `/rich:deploy-app prod` skill expansion
            ScriptedTurn::Reply(reply_text("skill ok")),
        ],
        json!({}),
    )
    .await;

    let session = Arc::new(
        axo.create_session(session_opts(&dir.path().join("work")))
            .await
            .unwrap(),
    );
    mgr.attach(&session).await.unwrap();

    // 1) Verify `/rich:review` appears in Session::commands() with Queued policy & JSON Schema parameters.
    let cmd_info = session
        .commands()
        .into_iter()
        .find(|c| c.name == "rich:review")
        .expect("MCP prompt command registered");
    assert_eq!(cmd_info.policy, CommandPolicy::Queued);
    match &cmd_info.kind {
        CommandKind::Registered {
            argument_hint,
            parameters,
        } => {
            assert_eq!(argument_hint.as_deref(), Some("<file> [focus]"));
            let params = parameters.as_ref().expect("prompt parameters schema");
            assert_eq!(params["required"], json!(["file"]));
        }
        other => panic!("expected Registered command, got {other:?}"),
    }

    // 2) Exercise `mcp://` resources & `skill://` virtual files via `read` tool!
    session
        .prompt("read mcp resources and skills")
        .await
        .unwrap();

    // 3) Exercise `/rich:review main.rs focus=security` prompt command (flattening text + image).
    //    `run_command` queues via `follow_up` and returns immediately without waiting for the turn.
    let mut events = session.subscribe();
    let parsed = session
        .parse_command("/rich:review main.rs focus=security")
        .expect("recognized command")
        .expect("valid command");
    session.run_command(parsed).await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while session.is_running() {
            let Ok(event) = events.recv().await else {
                break;
            };
            if matches!(
                event.as_ref(),
                axo::SessionEvent::Activity(activity) if !activity.running
            ) {
                break;
            }
        }
    })
    .await
    .expect("MCP prompt run settles promptly");

    // 4) Exercise SEP-2640 skill via `Session::render_skill` AND `/rich:deploy-app prod` expansion!
    let rendered = session
        .render_skill("rich:deploy-app", "staging")
        .await
        .unwrap();
    assert!(rendered.contains("Deploy target staging with extra checks."));
    session.prompt("/rich:deploy-app prod").await.unwrap();

    // Inspect recorded model requests!
    let reqs = api.requests();
    let list_text = tool_result_text(&reqs[1], "list");
    assert!(list_text.contains("https://host:443/spec.txt"));
    assert!(
        !list_text.contains("ui://widget/panel") && !list_text.contains("ui://modal"),
        "ui:// MCP Apps resources must be filtered out of mcp://<server>/ listing: {list_text}"
    );
    assert!(tool_result_text(&reqs[1], "spec").contains("Spec over HTTPS port 443"));
    assert!(
        tool_result_has_image(&reqs[1], "img"),
        "PNG MCP resource must attach UserBlock::Image in one read call"
    );
    assert!(tool_result_text(&reqs[1], "bin").contains(
        "Binary resource: mcp://rich/mem://archive.bin (5 bytes, application/octet-stream)"
    ));
    assert!(tool_result_text(&reqs[1], "skill_list").contains("checklist.md"));
    assert!(
        tool_result_text(&reqs[1], "skill_ref").contains("run migrations before switching traffic")
    );

    // Verify prompt command submitted text + attached PNG image!
    let prompt_user = last_user_message(&reqs[2]);
    let prompt_has_text = prompt_user.iter().any(|b| match b {
        UserBlock::Text { text } => text.contains("Review main.rs focusing on security."),
        _ => false,
    });
    let prompt_has_img = prompt_user
        .iter()
        .any(|b| matches!(b, UserBlock::Image { .. }));
    assert!(prompt_has_text, "prompt text missing");
    assert!(prompt_has_img, "prompt image attachment missing");

    // Verify skill expansion expanded `/rich:deploy-app prod` asynchronously in `input::render`!
    let skill_user = last_user_message(&reqs[3]);
    assert!(skill_user.iter().any(|b| match b {
        UserBlock::Text { text } => text.contains("Deploy target prod with extra checks."),
        _ => false,
    }));

    // 5) Tamper with SKILL.md bytes -> SHA-256 digest verification MUST reject it (Error::Host)!
    tamper.store(true, Ordering::SeqCst);
    let err = session
        .render_skill("rich:deploy-app", "prod")
        .await
        .unwrap_err();
    assert!(
        matches!(err, axo::Error::Host(_)),
        "virtual SkillReader errors must map to Error::Host, got: {err:?}"
    );
    assert!(
        err.to_string().contains("integrity check failed"),
        "expected SHA-256 tamper error, got: {err}"
    );

    // Restoring untampered bytes + refreshing invalidates cached SkillReader cleanly.
    tamper.store(false, Ordering::SeqCst);
    mgr.refresh(Some(session.id()), "rich").await.unwrap();
    let rendered_after = session
        .render_skill("rich:deploy-app", "canary")
        .await
        .unwrap();
    assert!(rendered_after.contains("Deploy target canary"));

    session.shutdown().await;
    mgr.shutdown().await;
}
