//! Isolated `--gemini-dir` and `axo-bridge` plugin staging for `agy acp`.
//!
//! Keeps all `axo`-managed `agy` agents, hooks, and empty workspace directories strictly
//! inside the caller-supplied `data_dir`, never touching `~/.gemini/`.

use std::ffi::OsStr;
use std::fmt::Write as _;
use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Component, Path, PathBuf};
use std::time::SystemTime;

use axo_acp::BuiltinToolPolicy;
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::agy::Credentials;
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
    /// Isolated home directory staged for [`Credentials::Separate`].
    pub auth_home: Option<PathBuf>,
}

/// Stages the isolated `--gemini-dir` layout (`plugin.json`, `agents/axo.md`,
/// `agents/axo-search.md`, `agents/axo-complete.md`, and `empty-ws/`) without staging
/// `axo-agy-hook` or `hooks.json`.
///
/// Always roots `--gemini-dir` at `<data_dir>/home/.gemini` (with `home/` at `0700` on Unix)
/// so `Credentials::Shared` and `Credentials::Separate` share one conversation store, while
/// `Credentials::Separate` also points `HOME` / XDG at `<data_dir>/home` so `agy login` /
/// `usage` / `models` (which read `$HOME/.gemini`) and `agy acp --gemini-dir` use the same
/// isolated directory.
pub(crate) fn stage_base(
    data_dir: &Path,
    credentials: Credentials,
    builtin_policy: &BuiltinToolPolicy,
) -> Result<BaseStage, Error> {
    let abs_root = absolutize(data_dir)?;
    let home = stage_auth_home(&abs_root.join("home"))?;
    let gemini_dir = home.join(".gemini");
    let auth_home = match credentials {
        Credentials::Shared => None,
        Credentials::Separate => Some(home),
    };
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

    let complete_agent_md = render_complete_agent_md();
    write_if_changed(
        &agents_dir.join("axo-complete.md"),
        complete_agent_md.as_bytes(),
    )?;

    Ok(BaseStage {
        gemini_dir,
        empty_ws,
        plugin_dir,
        auth_home,
    })
}

fn stage_auth_home(home: &Path) -> Result<PathBuf, Error> {
    fs::create_dir_all(home)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(home, fs::Permissions::from_mode(0o700))?;
    }
    fs::create_dir_all(home.join(".config"))?;
    fs::create_dir_all(home.join(".local").join("share"))?;
    fs::create_dir_all(home.join(".cache"))?;
    Ok(fs::canonicalize(home).unwrap_or_else(|_| home.to_path_buf()))
}

/// Stages the full isolated `--gemini-dir` and `axo-bridge` plugin, including a real
/// content-hashed copy (never a symlink) of `axo-agy-hook` and `hooks.json`.
pub fn stage(
    data_dir: &Path,
    hook_binary: Option<&Path>,
    builtin_policy: &BuiltinToolPolicy,
) -> Result<StagedPlugin, Error> {
    stage_for(data_dir, Credentials::Shared, hook_binary, builtin_policy)
}

pub(crate) fn stage_for(
    data_dir: &Path,
    credentials: Credentials,
    hook_binary: Option<&Path>,
    builtin_policy: &BuiltinToolPolicy,
) -> Result<StagedPlugin, Error> {
    let base = stage_base(data_dir, credentials, builtin_policy)?;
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
            "PostInvocation": [
                {
                    "command": hook_command("PostInvocation"),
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

pub(crate) fn resolve_hook_binary(explicit: Option<&Path>) -> Result<PathBuf, Error> {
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

fn render_complete_agent_md() -> &'static str {
    "---\n\
     name: axo-complete\n\
     description: axo managed toolless Antigravity completion agent\n\
     mainAgent: true\n\
     subagent: false\n\
     excludeDefaultComponents: true\n\
     inheritMcp: false\n\
     tools: []\n\
     ---\n\
     Follow the instructions directly and answer without calling any tools.\n"
}

/// Prunes oldest `cli-*.log` files under `<gemini_dir>/antigravity-cli/log/`, keeping the
/// newest `keep` files by modification time. Ignores missing directories and I/O errors and
/// never follows symlinks outside `log/`.
pub fn prune_logs(gemini_dir: &Path, keep: usize) {
    let Ok(canonical_root) = fs::canonicalize(gemini_dir) else {
        return;
    };
    let Ok(Some(cli_dir)) = real_subdir(&canonical_root, "antigravity-cli", &canonical_root) else {
        return;
    };
    let Ok(Some(log_dir)) = real_subdir(&cli_dir, "log", &canonical_root) else {
        return;
    };
    let Ok(read_dir) = fs::read_dir(&log_dir) else {
        return;
    };

    let mut logs: Vec<(SystemTime, String, PathBuf)> = Vec::new();
    for entry in read_dir.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.starts_with("cli-") || !name_str.ends_with(".log") {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        // `symlink_metadata` reports `is_file() == false` for symlinks and directories.
        if !meta.file_type().is_file() {
            continue;
        }
        let modified = meta.modified().unwrap_or(SystemTime::UNIX_EPOCH);
        logs.push((modified, name_str.to_owned(), path));
    }

    logs.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    for (_, _, path) in logs.into_iter().skip(keep) {
        let _ = fs::remove_file(path);
    }
}

/// Deletes stored artifacts for one `agy` conversation strictly inside `gemini_dir`:
/// - `antigravity-cli/conversations/<id>.pb`, `<id>.pb.*`, `<id>.db`, `<id>.db-*`, `<id>.db.*`
/// - `antigravity-cli/brain/<id>`
/// - `antigravity-cli/annotations/<id>` and `<id>.*`
///
/// Rejects invalid `conversation_id` segments and refuses to traverse symlinks.
pub async fn cleanup_conversation(gemini_dir: &Path, conversation_id: &str) -> Result<(), Error> {
    validate_conversation_id(conversation_id)?;
    let gemini_dir = gemini_dir.to_path_buf();
    let conversation_id = conversation_id.to_owned();
    tokio::task::spawn_blocking(move || cleanup_conversation_sync(&gemini_dir, &conversation_id))
        .await
        .map_err(|err| Error::Io(io::Error::other(format!("cleanup task failed: {err}"))))?
}

fn cleanup_conversation_sync(gemini_dir: &Path, conversation_id: &str) -> Result<(), Error> {
    let canonical_root = match fs::canonicalize(gemini_dir) {
        Ok(root) => root,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(err.into()),
    };
    let Some(cli_dir) = real_subdir(&canonical_root, "antigravity-cli", &canonical_root)? else {
        return Ok(());
    };

    if let Some(conv_dir) = real_subdir(&cli_dir, "conversations", &canonical_root)? {
        let pb_exact = format!("{conversation_id}.pb");
        let pb_prefix = format!("{conversation_id}.pb.");
        let db_exact = format!("{conversation_id}.db");
        let db_dash_prefix = format!("{conversation_id}.db-");
        let db_dot_prefix = format!("{conversation_id}.db.");
        remove_matching_files(&conv_dir, |name| {
            name == pb_exact
                || name.starts_with(&pb_prefix)
                || name == db_exact
                || name.starts_with(&db_dash_prefix)
                || name.starts_with(&db_dot_prefix)
        })?;
    }

    if let Some(brain_dir) = real_subdir(&cli_dir, "brain", &canonical_root)? {
        let target = brain_dir.join(conversation_id);
        match fs::symlink_metadata(&target) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(invalid_input(format!(
                    "refusing to remove symlink {}",
                    target.display()
                )));
            }
            Ok(meta) if meta.is_dir() => remove_dir_if_exists(&target)?,
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }

    if let Some(ann_dir) = real_subdir(&cli_dir, "annotations", &canonical_root)? {
        let prefix = format!("{conversation_id}.");
        for entry in fs::read_dir(&ann_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let is_exact = name_str == conversation_id;
            let is_ext = name_str.starts_with(&prefix);
            if !is_exact && !is_ext {
                continue;
            }
            let path = entry.path();
            let meta = match fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };
            if meta.file_type().is_symlink() {
                return Err(invalid_input(format!(
                    "refusing to remove symlink {}",
                    path.display()
                )));
            }
            if meta.is_dir() && is_exact {
                remove_dir_if_exists(&path)?;
            } else if meta.file_type().is_file() {
                remove_file_if_exists(&path)?;
            }
        }
    }

    Ok(())
}

fn validate_conversation_id(conversation_id: &str) -> Result<(), Error> {
    if conversation_id.is_empty()
        || conversation_id == "."
        || conversation_id == ".."
        || conversation_id.contains(['/', '\\', '\0'])
    {
        return Err(invalid_input(format!(
            "invalid conversation id: {conversation_id:?}"
        )));
    }
    let mut components = Path::new(conversation_id).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(seg)), None) if seg == OsStr::new(conversation_id) => Ok(()),
        _ => Err(invalid_input(format!(
            "invalid conversation id: {conversation_id:?}"
        ))),
    }
}

fn real_subdir(parent: &Path, name: &str, canonical_root: &Path) -> Result<Option<PathBuf>, Error> {
    let candidate = parent.join(name);
    let meta = match fs::symlink_metadata(&candidate) {
        Ok(meta) => meta,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    if meta.file_type().is_symlink() {
        return Err(invalid_input(format!(
            "refusing to traverse symlink {}",
            candidate.display()
        )));
    }
    if !meta.is_dir() {
        return Ok(None);
    }
    let canonical = fs::canonicalize(&candidate)?;
    if !canonical.starts_with(canonical_root) {
        return Err(invalid_input(format!(
            "path escapes gemini_dir: {}",
            candidate.display()
        )));
    }
    Ok(Some(canonical))
}

fn remove_matching_files(dir: &Path, matches: impl Fn(&str) -> bool) -> Result<(), Error> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !matches(name_str) {
            continue;
        }
        let path = entry.path();
        let meta = match fs::symlink_metadata(&path) {
            Ok(meta) => meta,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(err) => return Err(err.into()),
        };
        if meta.file_type().is_symlink() {
            return Err(invalid_input(format!(
                "refusing to remove symlink {}",
                path.display()
            )));
        }
        if meta.file_type().is_file() {
            remove_file_if_exists(&path)?;
        }
    }
    Ok(())
}

fn remove_file_if_exists(path: &Path) -> Result<(), Error> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn remove_dir_if_exists(path: &Path) -> Result<(), Error> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err.into()),
    }
}

fn invalid_input(msg: String) -> Error {
    Error::Io(io::Error::new(ErrorKind::InvalidInput, msg))
}

fn is_plain_yaml_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn stage_base_writes_axo_complete_profile() {
        let dir = tempfile::tempdir().unwrap();
        let base = stage_base(
            dir.path(),
            Credentials::Shared,
            &BuiltinToolPolicy::BlockAll,
        )
        .unwrap();
        let md = fs::read_to_string(base.plugin_dir.join("agents/axo-complete.md")).unwrap();
        assert!(md.contains("name: axo-complete\n"));
        assert!(md.contains("description: axo managed toolless Antigravity completion agent\n"));
        assert!(md.contains("mainAgent: true\n"));
        assert!(md.contains("subagent: false\n"));
        assert!(md.contains("excludeDefaultComponents: true\n"));
        assert!(md.contains("inheritMcp: false\n"));
        assert!(md.contains("tools: []\n"));
    }

    #[test]
    fn prune_logs_keeps_newest_and_ignores_symlinks() {
        let dir = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let gemini_dir = dir.path().join("gemini");
        let log_dir = gemini_dir.join("antigravity-cli/log");
        fs::create_dir_all(&log_dir).unwrap();

        let outside_log = outside.path().join("cli-outside.log");
        fs::write(&outside_log, "keep me").unwrap();

        let now = SystemTime::now();
        for i in 0..4 {
            let p = log_dir.join(format!("cli-{i}.log"));
            fs::write(&p, format!("log {i}")).unwrap();
            let ts = now - Duration::from_secs((10 - i) * 60);
            fs::OpenOptions::new()
                .write(true)
                .open(&p)
                .unwrap()
                .set_modified(ts)
                .unwrap();
        }
        let non_matching = log_dir.join("other.log");
        fs::write(&non_matching, "keep").unwrap();

        #[cfg(unix)]
        {
            let link = log_dir.join("cli-link.log");
            std::os::unix::fs::symlink(&outside_log, &link).unwrap();
        }

        // Missing dir is ignored.
        prune_logs(&dir.path().join("does-not-exist"), 1);

        prune_logs(&gemini_dir, 2);

        assert!(!log_dir.join("cli-0.log").exists());
        assert!(!log_dir.join("cli-1.log").exists());
        assert!(log_dir.join("cli-2.log").exists());
        assert!(log_dir.join("cli-3.log").exists());
        assert!(non_matching.exists());
        assert!(outside_log.exists());
        #[cfg(unix)]
        assert!(fs::symlink_metadata(log_dir.join("cli-link.log")).is_ok());
    }

    #[tokio::test]
    async fn cleanup_conversation_rejects_traversal_and_cleans_only_target() {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        let outside = tempfile::tempdir().unwrap();
        let gemini_dir = dir.path().join("gemini");
        let cli_dir = gemini_dir.join("antigravity-cli");
        let conv_dir = cli_dir.join("conversations");
        let brain_dir = cli_dir.join("brain");
        let ann_dir = cli_dir.join("annotations");
        fs::create_dir_all(&conv_dir).unwrap();
        fs::create_dir_all(&brain_dir).unwrap();
        fs::create_dir_all(&ann_dir).unwrap();

        for bad in ["", ".", "..", "../escape", "a/b", "a\\b", "a\0b"] {
            let err = cleanup_conversation(&gemini_dir, bad)
                .await
                .expect_err(&format!("expected rejection for {bad:?}"));
            assert!(
                err.to_string().contains("invalid conversation id"),
                "unexpected error for {bad:?}: {err}"
            );
        }

        // Target artifacts
        fs::write(conv_dir.join("abc.pb"), "pb").unwrap();
        fs::write(conv_dir.join("abc.pb.tmp"), "tmp").unwrap();
        fs::write(conv_dir.join("abc.db"), "db").unwrap();
        fs::write(conv_dir.join("abc.db-wal"), "wal").unwrap();
        fs::write(conv_dir.join("abc.db-shm"), "shm").unwrap();
        fs::create_dir_all(brain_dir.join("abc/sub")).unwrap();
        fs::write(brain_dir.join("abc/sub/file.txt"), "note").unwrap();
        fs::write(ann_dir.join("abc"), "ann").unwrap();
        fs::write(ann_dir.join("abc.pbtxt"), "ann2").unwrap();

        // Similar prefix sibling artifacts that must survive
        fs::write(conv_dir.join("abc2.pb"), "keep").unwrap();
        fs::write(conv_dir.join("abc2.db"), "keep").unwrap();
        fs::create_dir_all(brain_dir.join("abc2")).unwrap();
        fs::write(ann_dir.join("abc2.pbtxt"), "keep").unwrap();

        // Symlink target must be rejected rather than traversed
        #[cfg(unix)]
        {
            let outside_dir = outside.path().join("victim");
            fs::create_dir_all(&outside_dir).unwrap();
            fs::write(outside_dir.join("keep.txt"), "safe").unwrap();
            std::os::unix::fs::symlink(&outside_dir, brain_dir.join("sym")).unwrap();

            cleanup_conversation(&gemini_dir, "sym")
                .await
                .expect_err("symlink brain target must be rejected");
            assert!(outside_dir.join("keep.txt").exists());
        }

        cleanup_conversation(&gemini_dir, "abc").await.unwrap();

        assert!(!conv_dir.join("abc.pb").exists());
        assert!(!conv_dir.join("abc.pb.tmp").exists());
        assert!(!conv_dir.join("abc.db").exists());
        assert!(!conv_dir.join("abc.db-wal").exists());
        assert!(!conv_dir.join("abc.db-shm").exists());
        assert!(!brain_dir.join("abc").exists());
        assert!(!ann_dir.join("abc").exists());
        assert!(!ann_dir.join("abc.pbtxt").exists());

        assert!(conv_dir.join("abc2.pb").exists());
        assert!(conv_dir.join("abc2.db").exists());
        assert!(brain_dir.join("abc2").exists());
        assert!(ann_dir.join("abc2.pbtxt").exists());
    }
}
