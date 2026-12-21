//! Quota usage parsing and fetching via `agy usage --json`.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use axo::exec::host::ExecSpec;
use axo::{EnvMap, ProcessSupervisor};
use axo_ai::{AccountUsage, UsageLimit, now_ms};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;

use crate::error::Error;

const USAGE_TIMEOUT: Duration = Duration::from_secs(20);
const MAX_OUTPUT_BYTES: u64 = 1024 * 1024;
const FIVE_HOURS_MS: u64 = 5 * 3600 * 1000;
const WEEKLY_MS: u64 = 7 * 86400 * 1000;

#[derive(Debug, Deserialize)]
struct UsagePayload {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    error: Option<serde_json::Value>,
    #[serde(default)]
    command: Option<UsageCommand>,
}

#[derive(Debug, Deserialize)]
struct UsageCommand {
    #[serde(default)]
    data: Option<UsageData>,
}

#[derive(Debug, Deserialize)]
struct UsageData {
    #[serde(default)]
    groups: Vec<UsageGroup>,
}

#[derive(Debug, Deserialize)]
struct UsageGroup {
    #[serde(default)]
    name: String,
    #[serde(default)]
    buckets: Vec<UsageBucket>,
}

#[derive(Debug, Deserialize)]
struct UsageBucket {
    id: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    window: Option<String>,
    #[serde(default)]
    remaining_fraction: Option<f64>,
    #[serde(default)]
    reset_time: Option<String>,
}

/// Parses stdout from `agy usage --json` into an [`AccountUsage`] snapshot.
///
/// Returns `Ok(None)` when `stdout` is empty or `command.data.groups` is missing/empty
/// (for example when authenticated with a raw Gemini API key where quota pools do not apply).
pub fn parse_usage_json(stdout: &str, plan: Option<String>) -> Result<Option<AccountUsage>, Error> {
    let trimmed = stdout.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }

    let payload: UsagePayload = serde_json::from_str(trimmed)?;
    if let Some(status) = payload.status.as_deref()
        && !status.eq_ignore_ascii_case("success")
    {
        let detail = error_detail(&payload);
        if is_no_quota_mode(&detail) || is_no_quota_mode(trimmed) {
            return Ok(None);
        }
        return Err(Error::CommandFailed(if detail.is_empty() {
            format!("agy usage returned status {status}")
        } else {
            format!("agy usage returned status {status}: {detail}")
        }));
    }

    let Some(groups) = payload.command.and_then(|cmd| cmd.data).map(|d| d.groups) else {
        return Ok(None);
    };

    let mut limits = Vec::new();
    for group in groups {
        let group_name = group.name.trim();
        for bucket in group.buckets {
            let window = bucket
                .window
                .as_deref()
                .map(str::trim)
                .filter(|w| !w.is_empty());
            let bucket_name = bucket.name.trim();
            let label = match (group_name, window) {
                (g, Some(w)) if !g.is_empty() => format!("{g} ({w})"),
                (g, None) if !g.is_empty() && !bucket_name.is_empty() => {
                    format!("{g} ({bucket_name})")
                }
                (g, None) if !g.is_empty() => g.to_owned(),
                _ if !bucket_name.is_empty() => bucket_name.to_owned(),
                _ => bucket.id.clone(),
            };
            let used = bucket
                .remaining_fraction
                .filter(|rem| rem.is_finite())
                .map(|rem| (1.0 - rem).clamp(0.0, 2.0));
            let resets_at = bucket
                .reset_time
                .as_deref()
                .map(str::trim)
                .filter(|ts| !ts.is_empty())
                .and_then(|ts| jiff::Timestamp::from_str(ts).ok())
                .map(|ts| ts.as_millisecond());
            let window_ms = match window {
                Some("5h") => Some(FIVE_HOURS_MS),
                Some("weekly") => Some(WEEKLY_MS),
                _ => None,
            };

            limits.push(UsageLimit {
                id: bucket.id,
                label,
                used,
                remaining: None,
                resets_at,
                window_ms,
                model: (!group_name.is_empty()).then(|| group.name.clone()),
                spend: None,
            });
        }
    }

    if limits.is_empty() {
        return Ok(None);
    }

    Ok(Some(AccountUsage {
        plan,
        account: None,
        limits,
        fetched_at: Some(now_ms()),
        observed_at: None,
    }))
}

/// Runs `<binary> usage --json` under `supervisor` and parses the reported quota buckets.
///
/// Returns `Ok(None)` when `agy` reports API-key / no-quota mode.
pub async fn fetch_usage(
    binary: &Path,
    supervisor: &Arc<ProcessSupervisor>,
    env: &EnvMap,
    plan: Option<String>,
    cancel: CancellationToken,
) -> Result<Option<AccountUsage>, Error> {
    if cancel.is_cancelled() {
        return Err(Error::CommandFailed("usage fetch cancelled".into()));
    }

    let spec = ExecSpec {
        program: binary.to_path_buf(),
        args: vec![OsString::from("usage"), OsString::from("--json")],
        cwd: usage_cwd(),
        env: env.clone(),
        sandbox: None,
    };

    let mut process = supervisor.spawn(spec).await.map_err(Error::CommandFailed)?;
    let stdout = process.stdout.take();
    let stderr = process.stderr.take();

    let run = async {
        let (status, stdout_bytes, stderr_bytes) =
            tokio::join!(process.wait(), read_capped(stdout), read_capped(stderr));
        status.map(|status| (status, stdout_bytes, stderr_bytes))
    };

    let outcome = tokio::select! {
        biased;
        () = cancel.cancelled() => Err(Error::CommandFailed("usage fetch cancelled".into())),
        res = tokio::time::timeout(USAGE_TIMEOUT, run) => match res {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(err)) => Err(Error::Io(err)),
            Err(_) => Err(Error::CommandFailed(format!(
                "{} usage --json timed out after {}s",
                binary.display(),
                USAGE_TIMEOUT.as_secs()
            ))),
        },
    };

    process.container().kill();
    process.close().await;

    let (status, stdout_bytes, stderr_bytes) = outcome?;
    let stdout = String::from_utf8_lossy(&stdout_bytes);
    let stderr = String::from_utf8_lossy(&stderr_bytes);

    if !status.success() {
        if is_no_quota_mode(&stdout) || is_no_quota_mode(&stderr) {
            return Ok(None);
        }
        let detail = first_non_empty(&[stderr.trim(), stdout.trim()]);
        return Err(Error::CommandFailed(if detail.is_empty() {
            format!("{} usage --json exited with {status}", binary.display())
        } else {
            format!(
                "{} usage --json exited with {status}: {detail}",
                binary.display()
            )
        }));
    }

    if stdout.trim().is_empty() {
        return Ok(None);
    }

    parse_usage_json(&stdout, plan)
}

async fn read_capped<R: AsyncRead + Unpin>(reader: Option<R>) -> Vec<u8> {
    let Some(reader) = reader else {
        return Vec::new();
    };
    let mut buf = Vec::new();
    let _ = reader.take(MAX_OUTPUT_BYTES).read_to_end(&mut buf).await;
    buf
}

fn usage_cwd() -> PathBuf {
    let temp = std::env::temp_dir();
    if temp.is_dir() {
        temp
    } else {
        PathBuf::from("/")
    }
}

fn error_detail(payload: &UsagePayload) -> String {
    if let Some(msg) = payload
        .message
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return msg.to_owned();
    }
    match &payload.error {
        Some(serde_json::Value::String(s)) => s.trim().to_owned(),
        Some(other) if !other.is_null() => other.to_string(),
        _ => String::new(),
    }
}

fn first_non_empty<'a>(candidates: &[&'a str]) -> &'a str {
    candidates
        .iter()
        .copied()
        .find(|s| !s.is_empty())
        .unwrap_or("")
}

fn is_no_quota_mode(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("api key")
        || lower.contains("api-key")
        || lower.contains("api_key")
        || lower.contains("no quota")
        || lower.contains("quota unavailable")
        || lower.contains("quota is not available")
        || lower.contains("quota pools do not apply")
        || (lower.contains("quota") && lower.contains("not available"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    const CAPTURED_USAGE_JSON: &str = r#"{
  "status": "SUCCESS",
  "command": {
    "name": "usage",
    "data": {
      "groups": [
        {
          "name": "Gemini Models",
          "buckets": [
            { "id": "gemini-weekly", "name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 0.7063513994216919, "reset_time": "2026-12-27T14:51:52Z" },
            { "id": "gemini-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 0.3588338792324066, "reset_time": "2026-12-21T20:00:57Z" }
          ]
        },
        {
          "name": "Claude and GPT models",
          "buckets": [
            { "id": "3p-weekly", "name": "Weekly Limit Remaining", "window": "weekly", "remaining_fraction": 1 },
            { "id": "3p-5h", "name": "Five Hour Limit Remaining", "window": "5h", "remaining_fraction": 1 }
          ]
        }
      ]
    }
  }
}"#;

    #[test]
    fn parse_captured_usage_fixture() {
        let usage = parse_usage_json(CAPTURED_USAGE_JSON, Some("AI Ultra".into()))
            .expect("valid usage JSON")
            .expect("expected account usage");

        assert_eq!(usage.plan.as_deref(), Some("AI Ultra"));
        assert_eq!(usage.account, None);
        assert!(usage.fetched_at.is_some());
        assert_eq!(usage.observed_at, None);
        assert_eq!(usage.limits.len(), 4);

        let weekly_reset = jiff::Timestamp::from_str("2026-12-27T14:51:52Z")
            .unwrap()
            .as_millisecond();
        let five_hour_reset = jiff::Timestamp::from_str("2026-12-21T20:00:57Z")
            .unwrap()
            .as_millisecond();

        let l0 = &usage.limits[0];
        assert_eq!(l0.id, "gemini-weekly");
        assert_eq!(l0.label, "Gemini Models (weekly)");
        assert!((l0.used.unwrap() - (1.0 - 0.7063513994216919)).abs() < 1e-12);
        assert_eq!(l0.resets_at, Some(weekly_reset));
        assert_eq!(l0.window_ms, Some(7 * 86400 * 1000));
        assert_eq!(l0.model.as_deref(), Some("Gemini Models"));

        let l1 = &usage.limits[1];
        assert_eq!(l1.id, "gemini-5h");
        assert_eq!(l1.label, "Gemini Models (5h)");
        assert!((l1.used.unwrap() - (1.0 - 0.3588338792324066)).abs() < 1e-12);
        assert_eq!(l1.resets_at, Some(five_hour_reset));
        assert_eq!(l1.window_ms, Some(5 * 3600 * 1000));
        assert_eq!(l1.model.as_deref(), Some("Gemini Models"));

        let l2 = &usage.limits[2];
        assert_eq!(l2.id, "3p-weekly");
        assert_eq!(l2.label, "Claude and GPT models (weekly)");
        assert_eq!(l2.used, Some(0.0));
        assert_eq!(l2.resets_at, None);
        assert_eq!(l2.window_ms, Some(7 * 86400 * 1000));
        assert_eq!(l2.model.as_deref(), Some("Claude and GPT models"));

        let l3 = &usage.limits[3];
        assert_eq!(l3.id, "3p-5h");
        assert_eq!(l3.label, "Claude and GPT models (5h)");
        assert_eq!(l3.used, Some(0.0));
        assert_eq!(l3.resets_at, None);
        assert_eq!(l3.window_ms, Some(5 * 3600 * 1000));
        assert_eq!(l3.model.as_deref(), Some("Claude and GPT models"));
    }

    #[test]
    fn parse_empty_and_api_key_json_returns_none() {
        for payload in [
            "",
            "{}",
            r#"{"status":"SUCCESS","command":{"name":"usage","data":{}}}"#,
            r#"{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[]}}}"#,
            r#"{"status":"ERROR","message":"Quota usage is not available with GEMINI_API_KEY authentication"}"#,
        ] {
            assert_eq!(
                parse_usage_json(payload, Some("Pro".into())).expect("should not fail"),
                None,
                "payload should yield None: {payload}"
            );
        }
    }

    #[test]
    fn parse_malformed_json_returns_err() {
        assert!(parse_usage_json("{not valid json", None).is_err());
        assert!(parse_usage_json("plain error text", None).is_err());
    }

    #[tokio::test]
    async fn fetch_usage_runs_binary_and_handles_no_quota() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);
        let env: EnvMap = std::env::vars_os().collect();

        // 1. Success fixture
        let ok_bin = dir.path().join("fake-agy-ok");
        std::fs::write(
            &ok_bin,
            format!(
                "#!/bin/sh\nif [ \"$1\" = \"usage\" ] && [ \"$2\" = \"--json\" ]; then\ncat <<'EOF'\n{CAPTURED_USAGE_JSON}\nEOF\nelse\nexit 2\nfi\n"
            ),
        )
        .unwrap();
        let mut perms = std::fs::metadata(&ok_bin).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&ok_bin, perms).unwrap();

        let fetched = fetch_usage(
            &ok_bin,
            &supervisor,
            &env,
            Some("AI Pro".into()),
            CancellationToken::new(),
        )
        .await
        .expect("fetch succeeds")
        .expect("usage present");
        assert_eq!(fetched.plan.as_deref(), Some("AI Pro"));
        assert_eq!(fetched.limits.len(), 4);

        // 2. API-key / no-quota mode returns Ok(None)
        let apikey_bin = dir.path().join("fake-agy-apikey");
        std::fs::write(
            &apikey_bin,
            "#!/bin/sh\necho 'Quota is not available when using an API key' >&2\nexit 1\n",
        )
        .unwrap();
        let mut perms = std::fs::metadata(&apikey_bin).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&apikey_bin, perms).unwrap();

        let none = fetch_usage(
            &apikey_bin,
            &supervisor,
            &env,
            None,
            CancellationToken::new(),
        )
        .await
        .expect("api-key mode returns Ok(None)");
        assert_eq!(none, None);
    }
}
