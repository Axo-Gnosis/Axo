//! `/<server>:<prompt>` slash commands backed by MCP `prompts/get`.

use std::sync::{Arc, Weak};

use async_trait::async_trait;
use axo::context::skills::parse_command_args;
use axo::{
    CommandHandler, CommandPolicy, Error as AxoError, PromptInput, PromptPart, RegisteredCommand,
    Session,
};
use rmcp::model::{GetPromptRequestParams, GetPromptResult, Role};
use serde_json::{Map, Value};

use super::cache::{CachedPrompt, CachedPromptArgument};
use super::pool::ManagerInner;

/// Builds `RegisteredCommand` entries for every prompt advertised by `server_name`.
pub(crate) fn build_prompt_commands(
    server_name: &str,
    prompts: &[CachedPrompt],
    manager: &Weak<ManagerInner>,
) -> Vec<RegisteredCommand> {
    let mut out = Vec::with_capacity(prompts.len());
    for prompt in prompts {
        let cmd_name = format!("{server_name}:{}", prompt.name);
        if !axo::valid_command_name(&cmd_name) {
            continue;
        }
        let description = prompt
            .description
            .as_deref()
            .or(prompt.title.as_deref())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or("Run MCP prompt")
            .to_owned();
        let argument_hint = format_argument_hint(&prompt.arguments);
        let parameters = synthesize_parameters_schema(&prompt.arguments);
        let handler = Arc::new(McpPromptCommand {
            manager: manager.clone(),
            server_name: server_name.to_owned(),
            prompt_name: prompt.name.clone(),
            arguments: prompt.arguments.clone(),
        });
        out.push(RegisteredCommand {
            name: cmd_name,
            description,
            argument_hint,
            parameters: Some(parameters),
            policy: CommandPolicy::Queued,
            origin: Some(format!("mcp:{server_name}")),
            handler,
        });
    }
    out
}

fn format_argument_hint(args: &[CachedPromptArgument]) -> Option<String> {
    if args.is_empty() {
        return None;
    }
    let parts: Vec<String> = args
        .iter()
        .map(|a| {
            if a.required {
                format!("<{}>", a.name)
            } else {
                format!("[{}]", a.name)
            }
        })
        .collect();
    Some(parts.join(" "))
}

fn synthesize_parameters_schema(args: &[CachedPromptArgument]) -> Value {
    let mut props = Map::new();
    let mut required = Vec::new();
    for arg in args {
        let mut field = Map::new();
        field.insert("type".into(), Value::String("string".into()));
        if let Some(desc) = &arg.description
            && !desc.trim().is_empty()
        {
            field.insert("description".into(), Value::String(desc.clone()));
        }
        props.insert(arg.name.clone(), Value::Object(field));
        if arg.required {
            required.push(Value::String(arg.name.clone()));
        }
    }
    let mut schema = Map::new();
    schema.insert("type".into(), Value::String("object".into()));
    schema.insert("properties".into(), Value::Object(props));
    if !required.is_empty() {
        schema.insert("required".into(), Value::Array(required));
    }
    schema.insert("additionalProperties".into(), Value::Bool(false));
    Value::Object(schema)
}

/// Parses slash-command argument text into an MCP `prompts/get` arguments map,
/// supporting both `key=value` pairs and positional values in `PromptArgument` order.
fn parse_prompt_arguments(
    command_name: &str,
    declared: &[CachedPromptArgument],
    raw_args: &str,
) -> Result<Map<String, Value>, AxoError> {
    let tokens = parse_command_args(raw_args);
    let mut map: Map<String, Value> = Map::new();
    let mut positional: Vec<String> = Vec::new();

    for token in tokens {
        if let Some((key, val)) = token.split_once('=')
            && declared.iter().any(|a| a.name == key)
        {
            map.insert(key.to_owned(), Value::String(val.to_owned()));
            continue;
        }
        positional.push(token);
    }

    let mut pos_iter = positional.into_iter();
    let mut last_assigned_positionally = false;
    for (idx, arg) in declared.iter().enumerate() {
        if map.contains_key(&arg.name) {
            continue;
        }
        if let Some(val) = pos_iter.next() {
            map.insert(arg.name.clone(), Value::String(val));
            if idx + 1 == declared.len() {
                last_assigned_positionally = true;
            }
        }
    }

    // If extra trailing positional words remain and the last argument was supplied positionally,
    // join them into it (never mutate an explicitly named `key=value` argument).
    let leftover: Vec<String> = pos_iter.collect();
    if last_assigned_positionally
        && !leftover.is_empty()
        && let Some(last) = declared.last()
        && let Some(Value::String(existing)) = map.get_mut(&last.name)
    {
        existing.push(' ');
        existing.push_str(&leftover.join(" "));
    }

    for arg in declared {
        if arg.required && !map.contains_key(&arg.name) {
            return Err(AxoError::InvalidCommand {
                command: command_name.to_owned(),
                message: format!("missing required argument '{}'", arg.name),
            });
        }
    }
    Ok(map)
}

struct McpPromptCommand {
    manager: Weak<ManagerInner>,
    server_name: String,
    prompt_name: String,
    arguments: Vec<CachedPromptArgument>,
}

#[async_trait]
impl CommandHandler for McpPromptCommand {
    async fn run(&self, session: &Session, args: &str) -> Result<(), AxoError> {
        let manager = self
            .manager
            .upgrade()
            .ok_or_else(|| AxoError::Host(Box::new(crate::Error::ShutDown)))?;
        let command_name = format!("{}:{}", self.server_name, self.prompt_name);
        let parsed = parse_prompt_arguments(&command_name, &self.arguments, args)?;
        let mut params = GetPromptRequestParams::new(self.prompt_name.clone());
        if !parsed.is_empty() {
            params = params.with_arguments(parsed);
        }

        let result = manager
            .get_prompt(session.id(), &self.server_name, params)
            .await
            .map_err(|err| AxoError::Host(Box::new(crate::Error::Transport(err))))?;

        let input = flatten_prompt_result(&self.server_name, result);
        // `follow_up` saves the submission, starts the run immediately when idle (or queues it when
        // running), and returns right away so `run_command` never blocks for the whole agent turn.
        session.follow_up(input).await?;
        Ok(())
    }
}

/// Flattens an MCP `GetPromptResult` (messages containing text, images, resources, resource links)
/// into an `axo::PromptInput`, inserting `\n\n` separators between adjacent messages and preventing
/// leading `/` prompt text from triggering local `/skill` expansion.
fn flatten_prompt_result(server_name: &str, result: GetPromptResult) -> PromptInput {
    let mut parts: Vec<PromptPart> = Vec::new();
    let mut pending_text: Vec<String> = Vec::new();
    let mut img_idx = 0usize;

    // Use `Paste` when the very first part begins with `/` so `axo::input` delivers the MCP
    // prompt text verbatim instead of expanding a local `/skill` of the same name.
    let push_text = |parts: &mut Vec<PromptPart>, text: String| {
        if parts.is_empty() && text.starts_with('/') {
            parts.push(PromptPart::Paste { text });
        } else {
            parts.push(PromptPart::Text { text });
        }
    };

    let flush_text = |parts: &mut Vec<PromptPart>, pending: &mut Vec<String>| {
        if !pending.is_empty() {
            let joined = std::mem::take(pending).join("\n\n");
            push_text(parts, joined);
        }
    };

    for msg in result.messages {
        let prefix = match msg.role {
            Role::Assistant => "[Assistant context]\n",
            Role::User => "",
        };
        match super::tool::render_mcp_content_block(server_name, msg.content) {
            Some(super::tool::RenderedMcpBlock::Text(text)) => {
                pending_text.push(format!("{prefix}{text}"));
            }
            Some(super::tool::RenderedMcpBlock::Image { bytes, mime }) => {
                if !prefix.is_empty() {
                    pending_text.push(prefix.trim_end().to_owned());
                }
                flush_text(&mut parts, &mut pending_text);
                img_idx += 1;
                let ext = mime_extension(mime);
                let safe_server = server_name.replace(['/', '\\'], "_");
                parts.push(PromptPart::Content {
                    name: format!("{safe_server}-prompt-{img_idx}.{ext}"),
                    bytes,
                });
            }
            None => {}
        }
    }
    flush_text(&mut parts, &mut pending_text);

    if parts.is_empty() {
        let fallback = result
            .description
            .unwrap_or_else(|| format!("MCP prompt from '{server_name}'"));
        push_text(&mut parts, fallback);
    }

    PromptInput { parts }
}

fn mime_extension(mime: &'static str) -> &'static str {
    match mime {
        "image/png" => "png",
        "image/jpeg" => "jpg",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "image/bmp" => "bmp",
        _ => "bin",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::model::{PromptMessage, Role};

    #[test]
    fn flatten_prompt_joins_messages_with_blank_line_and_guards_leading_slash() {
        let prompt_result = GetPromptResult::new(vec![
            PromptMessage::new_text(Role::User, "/dangerous-local-skill arg1"),
            PromptMessage::new_text(Role::User, "Second paragraph."),
        ]);
        let input = flatten_prompt_result("srv", prompt_result);
        assert_eq!(input.parts.len(), 1);
        match &input.parts[0] {
            PromptPart::Paste { text } => {
                assert_eq!(text, "/dangerous-local-skill arg1\n\nSecond paragraph.");
            }
            other => panic!("leading '/' prompt must use PromptPart::Paste, got {other:?}"),
        }
    }

    #[test]
    fn parse_prompt_arguments_preserves_explicit_key_value_last_arg() {
        let declared = vec![
            CachedPromptArgument {
                name: "file".into(),
                description: None,
                required: true,
            },
            CachedPromptArgument {
                name: "focus".into(),
                description: None,
                required: false,
            },
        ];
        let parsed =
            parse_prompt_arguments("srv:review", &declared, "focus=security main.rs extra")
                .unwrap();
        assert_eq!(
            parsed.get("focus").and_then(Value::as_str),
            Some("security"),
            "explicitly named key=value last arg must not be mutated by trailing positional tokens"
        );
        assert_eq!(parsed.get("file").and_then(Value::as_str), Some("main.rs"));
    }
}
