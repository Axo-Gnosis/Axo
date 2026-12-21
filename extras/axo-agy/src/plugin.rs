//! Isolated `--gemini-dir` and `axo-bridge` plugin staging for `agy acp`.
//!
//! Keeps all `axo`-managed `agy` agents, hooks, and empty workspace directories strictly
//! inside the caller-supplied `data_dir`, never touching `~/.gemini/`.

use std::fmt::Write as _;
use std::fs;
use std::path::{Path, PathBuf};

use axo_acp::BuiltinToolPolicy;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::binary::{hex_lower, temp_suffix};
use crate::error::Error;

const PLUGIN_NAME: &str = "axo-bridge";
const PLUGIN_VERSION: &str = "0.1.0";
const HOOK_STAMP_FILE: &str = ".axo-agy-hook.sha256";

#[cfg(windows)]
const HOOK_BIN_NAME: &str = "axo-agy-hook.exe";
#[cfg(not(windows))]
const HOOK_BIN_NAME: &str = "axo-agy-hook";

/// Staged directories and plugin paths rooted under `AgyOptions::data_dir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StagedPlugin {
    /// Absolute path passed to `agy acp --gemini-dir`.
    pub gemini_dir: PathBuf,
    /// Absolute empty directory passed as ACP `session_cwd` so `agy` never discovers
    /// untrusted `.agents/hooks.json` or rules inside user workspaces.
    pub empty_ws: PathBuf,
    /// Absolute `<gemini_dir>/config/plugins/axo-bridge` directory.
    pub plugin_dir: PathBuf,
    /// Copied (never symlinked) `axo-agy-hook` executable inside `plugin_dir`.
    pub hook_binary: PathBuf,
}

/// Base directories staged without requiring `axo-agy-hook` (sufficient for `axo-search`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BaseStage {
    pub gemini_dir: PathBuf,
    pub empty_ws: PathBuf,
    pub plugin_dir: PathBuf,
}

/// Stages the isolated `--gemini-dir` layout (`plugin.json`, `agents/axo.md`,
/// `agents/axo-search.md`, and `empty-ws/`) without staging `axo-agy-hook` or `hooks.json`.
pub(crate) fn stage_base(
    data_dir: &Path,
    builtin_policy: &BuiltinToolPolicy,
) -> Result<BaseStage, Error> {
    let abs_root = absolutize(data_dir)?;
    let gemini_dir = abs_root.join("gemini");
    let empty_ws = abs_root.join("empty-ws");
    let plugin_dir = gemini_dir.join("config").join("plugins").join(PLUGIN_NAME);
    let agents_dir = plugin_dir.join("agents");

    fs::create_dir_all(&agents_dir)?;
    fs::create_dir_all(&empty_ws)?;

    let gemini_dir = fs::canonicalize(&gemini_dir).unwrap_or(gemini_dir);
    let empty_ws = fs::canonicalize(&empty_ws).unwrap_or(empty_ws);
    let plugin_dir = fs::canonicalize(&plugin_dir).unwrap_or(plugin_dir);
    let agents_dir = plugin_dir.join("agents");

    let plugin_json = serde_json::to_string_pretty(&json!({
        "name": PLUGIN_NAME,
        "version": PLUGIN_VERSION,
    }))? + "\n";
    write_if_changed(&plugin_dir.join("plugin.json"), plugin_json.as_bytes())?;

    let axo_agent_md = render_axo_agent_md(builtin_policy);
    write_if_changed(&agents_dir.join("axo.md"), axo_agent_md.as_bytes())?;

    let search_agent_md = render_search_agent_md();
    write_if_changed(
        &agents_dir.join("axo-search.md"),
        search_agent_md.as_bytes(),
    )?;

    Ok(BaseStage {
        gemini_dir,
        empty_ws,
        plugin_dir,
    })
}

/// Stages the full isolated `--gemini-dir` and `axo-bridge` plugin, including a real
/// content-hashed copy (never a symlink) of `axo-agy-hook` and `hooks.json`.
pub fn stage(
    data_dir: &Path,
    hook_binary: Option<&Path>,
    builtin_policy: &BuiltinToolPolicy,
) -> Result<StagedPlugin, Error> {
    let base = stage_base(data_dir, builtin_policy)?;
    let src_hook = resolve_hook_binary(hook_binary)?;
    let dest_hook = stage_hook_binary(&src_hook, &base.plugin_dir)?;

    let hooks_json = render_hooks_json()?;
    write_if_changed(&base.plugin_dir.join("hooks.json"), hooks_json.as_bytes())?;

    Ok(StagedPlugin {
        gemini_dir: base.gemini_dir,
        empty_ws: base.empty_ws,
        plugin_dir: base.plugin_dir,
        hook_binary: dest_hook,
    })
}

fn absolutize(path: &Path) -> Result<PathBuf, Error> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        Ok(std::env::current_dir()?.join(path))
    }
}

fn render_axo_agent_md(builtin_policy: &BuiltinToolPolicy) -> String {
    let mut out = String::from(
        "---\n\
         name: axo\n\
         description: axo managed Antigravity agent\n\
         mainAgent: true\n\
         subagent: false\n\
         excludeDefaultComponents: true\n\
         inheritMcp: true\n",
    );

    match builtin_policy {
        BuiltinToolPolicy::AllowList(tools) if !tools.is_empty() => {
            out.push_str("tools:\n");
            for tool in tools {
                let trimmed = tool.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if is_plain_yaml_token(trimmed) {
                    let _ = writeln!(out, "  - {trimmed}");
                } else if let Ok(quoted) = serde_json::to_string(trimmed) {
                    let _ = writeln!(out, "  - {quoted}");
                }
            }
        }
        _ => {
            out.push_str("tools: []\n");
        }
    }

    out.push_str(
        "---\n\
         You operate inside axo. Follow all system instructions and invoke axo tools via call_mcp_tool(ServerName=\"axo\", ToolName=..., Arguments=...).\n",
    );
    out
}

fn render_search_agent_md() -> &'static str {
    "---\n\
     name: axo-search\n\
     description: Read-only web search specialist for axo\n\
     mainAgent: true\n\
     subagent: false\n\
     excludeDefaultComponents: true\n\
     inheritMcp: false\n\
     tools:\n\
       - search_web\n\
     ---\n\
     You are a concise web search specialist. Use search_web to verify facts and return a clear, cited answer.\n"
}

fn hook_command(event: &str) -> String {
    #[cfg(windows)]
    {
        format!("cmd /c {HOOK_BIN_NAME} {event}")
    }
    #[cfg(not(windows))]
    {
        format!("./{HOOK_BIN_NAME} {event}")
    }
}

fn render_hooks_json() -> Result<String, Error> {
    let value = json!({
        PLUGIN_NAME: {
            "PreToolUse": [
                {
                    "matcher": "*",
                    "hooks": [
                        {
                            "command": hook_command("PreToolUse"),
                            "timeout": 3
                        }
                    ]
                }
            ],
            "PreInvocation": [
                {
                    "command": hook_command("PreInvocation"),
                    "timeout": 3
                }
            ],
            "Stop": [
                {
                    "command": hook_command("Stop"),
                    "timeout": 3
                }
            ]
        }
    });
    Ok(serde_json::to_string_pretty(&value)? + "\n")
}

fn resolve_hook_binary(explicit: Option<&Path>) -> Result<PathBuf, Error> {
    if let Some(path) = explicit {
        if path.is_file() {
            return Ok(path.to_path_buf());
        }
        return Err(Error::HookBinaryNotFound(format!(
            "configured hook binary does not exist: {}",
            path.display()
        )));
    }

    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join(HOOK_BIN_NAME);
        if sibling.is_file() {
            return Ok(sibling);
        }
        // Cargo test/example binaries live under `target/<profile>/deps` or `examples`,
        // while `[[bin]]` artifacts live one directory up in `target/<profile>`.
        if dir
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| matches!(n, "deps" | "examples"))
            && let Some(parent) = dir.parent()
        {
            let target_bin = parent.join(HOOK_BIN_NAME);
            if target_bin.is_file() {
                return Ok(target_bin);
            }
        }
    }

    if let Some(path_var) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let candidate = dir.join(HOOK_BIN_NAME);
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }

    Err(Error::HookBinaryNotFound(format!(
        "could not locate {HOOK_BIN_NAME} next to current executable or on PATH; set AgyOptions::hook_binary"
    )))
}

fn stage_hook_binary(src: &Path, plugin_dir: &Path) -> Result<PathBuf, Error> {
    let bytes = fs::read(src)?;
    let expected_hash = hex_lower(&Sha256::digest(&bytes));
    let dest = plugin_dir.join(HOOK_BIN_NAME);
    let stamp = plugin_dir.join(HOOK_STAMP_FILE);

    let up_to_date = fs::symlink_metadata(&dest).ok().is_some_and(|meta| {
        if !meta.file_type().is_file() || meta.len() != bytes.len() as u64 {
            return false;
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o111 == 0 {
                return false;
            }
        }
        fs::read_to_string(&stamp)
            .ok()
            .is_some_and(|recorded| recorded.trim() == expected_hash)
    });

    if up_to_date {
        return Ok(dest);
    }

    // Never leave or follow a symlink at destination (safe against Nix GC).
    if let Ok(meta) = fs::symlink_metadata(&dest)
        && meta.file_type().is_symlink()
    {
        let _ = fs::remove_file(&dest);
    }

    write_atomic(&dest, &bytes, true)?;
    write_atomic(&stamp, format!("{expected_hash}\n").as_bytes(), false)?;

    Ok(dest)
}

fn write_if_changed(path: &Path, content: &[u8]) -> Result<(), Error> {
    if let Ok(meta) = fs::symlink_metadata(path) {
        if meta.file_type().is_symlink() {
            let _ = fs::remove_file(path);
        } else if meta.file_type().is_file() && fs::read(path).ok().as_deref() == Some(content) {
            return Ok(());
        }
    }
    write_atomic(path, content, false)
}

fn write_atomic(dest: &Path, content: &[u8], executable: bool) -> Result<(), Error> {
    let parent = dest
        .parent()
        .ok_or_else(|| std::io::Error::other("missing parent directory"))?;
    let name = dest.file_name().and_then(|n| n.to_str()).unwrap_or("file");
    let tmp = parent.join(format!(".{name}.{}.tmp", temp_suffix()));
    let write_res = (|| -> std::io::Result<()> {
        fs::write(&tmp, content)?;
        #[cfg(unix)]
        if executable {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&tmp, fs::Permissions::from_mode(0o755))?;
        }
        #[cfg(not(unix))]
        let _ = executable;
        fs::rename(&tmp, dest)
    })();
    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    Ok(())
}

fn is_plain_yaml_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}
