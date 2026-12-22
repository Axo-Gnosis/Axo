//! `agy` CLI authentication (`login --status`, `login --no-browser`, `logout`).

use std::path::Path;
use std::process::ExitStatus;
use std::time::Duration;

use axo::exec::host::{Pipe, PipeChunk, Process};
use axo::{EnvMap, ProcessSupervisor};
use axo_ai::auth::provider::{LoginInteraction, LoginPrompt};
use axo_ai::{AuthActions, AuthState, CredentialSource, ProviderStatus};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;

use crate::command::{self, Capture};
use crate::error::Error;

const STATUS_TIMEOUT: Duration = Duration::from_secs(10);
const LOGOUT_TIMEOUT: Duration = Duration::from_secs(15);
const LOGIN_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const LOGIN_FINISH_TIMEOUT: Duration = Duration::from_secs(60);
const PROMPT_FALLBACK_DELAY: Duration = Duration::from_millis(500);
const MAX_LOGIN_OUTPUT_BYTES: usize = 256 * 1024;

const STATUS_ARGS: &[&str] = &["login", "--status"];
const LOGIN_ARGS: &[&str] = &["login", "--no-browser"];
const LOGOUT_ARGS: &[&str] = &["logout"];

const EXTERNAL_SOURCE_LABEL: &str = "agy";
const LOGIN_PROMPT_MARKER: &str = "paste the authorization code";
const LOGIN_INSTRUCTIONS: &str =
    "Sign in with Google and paste the authorization code (or full callback URL) below.";

/// Checks whether `agy` is signed in by running `agy login --status`; `None` (no binary)
/// reports `SignedOut` with no actions enabled.
pub(crate) async fn auth_status(
    binary: Option<&Path>,
    supervisor: &ProcessSupervisor,
    env: &EnvMap,
) -> Result<ProviderStatus, Error> {
    let Some(binary) = binary else {
        return Ok(ProviderStatus {
            state: AuthState::SignedOut,
            source: None,
            actions: AuthActions {
                set_key: false,
                login: false,
                logout: false,
            },
        });
    };

    let output = command::run(
        binary,
        STATUS_ARGS,
        supervisor,
        env,
        STATUS_TIMEOUT,
        Capture::StderrTail,
    )
    .await?;

    Ok(if output.status.success() {
        ProviderStatus {
            state: AuthState::SignedIn,
            source: Some(CredentialSource::External(EXTERNAL_SOURCE_LABEL.into())),
            actions: AuthActions {
                set_key: false,
                login: true,
                logout: true,
            },
        }
    } else {
        ProviderStatus {
            state: AuthState::SignedOut,
            source: None,
            actions: AuthActions {
                set_key: false,
                login: true,
                logout: false,
            },
        }
    })
}

/// Runs interactive OAuth login via `agy login --no-browser` over piped stdio.
///
/// Emits the authorization URL through `interaction.open_url` as soon as a complete
/// `https://` URL is observed, prompts for the authorization code or callback URL via
/// `interaction.prompt`, writes it to stdin, closes stdin, and waits for exit. Dropping the
/// future kills the process group.
pub(crate) async fn login(
    binary: &Path,
    supervisor: &ProcessSupervisor,
    env: &EnvMap,
    interaction: &dyn LoginInteraction,
) -> Result<(), Error> {
    let mut process = supervisor
        .spawn_piped(command::spec(binary, LOGIN_ARGS, env))
        .await
        .map_err(Error::CommandFailed)?;
    let result = drive_login(&mut process, binary, interaction).await;
    process.container().kill();
    process.close().await;
    result
}

async fn drive_login(
    process: &mut Process,
    binary: &Path,
    interaction: &dyn LoginInteraction,
) -> Result<(), Error> {
    let stdin = process.stdin.take();
    let (mut output_rx, _output_tasks) = process.capture_output();
    let mut out = LoginOutput::default();

    let mut url_shown = false;
    let mut prompt_seen = false;
    let mut prompt_deadline: Option<tokio::time::Instant> = None;

    loop {
        if !url_shown && let Some(url) = out.login_url(true) {
            url_shown = true;
            prompt_deadline = Some(tokio::time::Instant::now() + PROMPT_FALLBACK_DELAY);
            interaction.open_url(&url, Some(LOGIN_INSTRUCTIONS)).await;
        }
        if url_shown && prompt_seen {
            break;
        }

        let sleep_until_fallback = async {
            match prompt_deadline {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        let idle_timeout = async {
            if prompt_deadline.is_some() {
                std::future::pending().await
            } else {
                tokio::time::sleep(LOGIN_IDLE_TIMEOUT).await
            }
        };

        tokio::select! {
            biased;
            maybe_chunk = output_rx.recv() => match maybe_chunk {
                Some(Ok(chunk)) => {
                    out.record(&chunk);
                    prompt_seen = prompt_seen || out.has_prompt_marker();
                }
                Some(Err(err)) => return Err(Error::Io(err)),
                None => {
                    if !url_shown && let Some(url) = out.login_url(false) {
                        url_shown = true;
                        interaction.open_url(&url, Some(LOGIN_INSTRUCTIONS)).await;
                    }
                    if url_shown {
                        break;
                    }
                    // Output closed without a login URL; the exit status explains why.
                    let status = tokio::time::timeout(LOGIN_IDLE_TIMEOUT, process.wait())
                        .await
                        .map_err(|_| {
                            timed_out(binary, "waiting to exit", LOGIN_IDLE_TIMEOUT)
                        })??;
                    return check_exit(binary, status, &out);
                }
            },
            () = sleep_until_fallback => break,
            () = idle_timeout => {
                return Err(timed_out(binary, "waiting for login URL", LOGIN_IDLE_TIMEOUT));
            }
        }
    }

    let prompt = LoginPrompt {
        message: "Authorization code".into(),
        placeholder: Some("Paste code or callback URL".into()),
        secret: true,
    };
    let code = tokio::select! {
        biased;
        res = interaction.prompt(&prompt) => {
            res.map_err(|err| Error::CommandFailed(format!("login prompt failed: {err}")))?
        }
        status = process.wait() => {
            let status = status?;
            drain_briefly(&mut output_rx, &mut out).await;
            return check_exit(binary, status, &out);
        }
    };

    if let Some(mut stdin) = stdin {
        let line = format!("{}\n", code.trim());
        match stdin.write_all(line.as_bytes()).await {
            Ok(()) => {
                let _ = stdin.flush().await;
            }
            Err(err) if err.kind() == std::io::ErrorKind::BrokenPipe => {}
            Err(err) => return Err(Error::Io(err)),
        }
    }

    let drain = async {
        while let Some(chunk) = output_rx.recv().await {
            if let Ok(chunk) = chunk {
                out.record(&chunk);
            }
        }
    };
    let finish = async {
        let (status, ()) = tokio::join!(process.wait(), drain);
        status
    };
    let status = tokio::time::timeout(LOGIN_FINISH_TIMEOUT, finish)
        .await
        .map_err(|_| timed_out(binary, "completing sign-in", LOGIN_FINISH_TIMEOUT))??;
    check_exit(binary, status, &out)
}

/// Signs out of `agy` by running `agy logout`.
pub(crate) async fn logout(
    binary: &Path,
    supervisor: &ProcessSupervisor,
    env: &EnvMap,
) -> Result<(), Error> {
    let output = command::run(
        binary,
        LOGOUT_ARGS,
        supervisor,
        env,
        LOGOUT_TIMEOUT,
        Capture::All,
    )
    .await?;
    if output.status.success() {
        Ok(())
    } else {
        Err(command::failure(
            binary,
            LOGOUT_ARGS,
            output.status,
            &output.stdout,
            &output.stderr,
        ))
    }
}

/// Login output captured so far, each pipe capped.
#[derive(Default)]
struct LoginOutput {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

impl LoginOutput {
    fn record(&mut self, chunk: &PipeChunk) {
        let buf = match chunk.pipe {
            Pipe::Stdout => &mut self.stdout,
            Pipe::Stderr => &mut self.stderr,
        };
        let take = chunk
            .bytes
            .len()
            .min(MAX_LOGIN_OUTPUT_BYTES.saturating_sub(buf.len()));
        buf.extend_from_slice(&chunk.bytes[..take]);
    }

    /// The first login URL on stdout, else on stderr (never spliced across pipes).
    fn login_url(&self, require_trailing_whitespace: bool) -> Option<String> {
        [&self.stdout, &self.stderr].into_iter().find_map(|buf| {
            find_login_url(&String::from_utf8_lossy(buf), require_trailing_whitespace)
        })
    }

    fn has_prompt_marker(&self) -> bool {
        [&self.stdout, &self.stderr].into_iter().any(|buf| {
            String::from_utf8_lossy(buf)
                .to_ascii_lowercase()
                .contains(LOGIN_PROMPT_MARKER)
        })
    }
}

async fn drain_briefly(
    output_rx: &mut mpsc::Receiver<std::io::Result<PipeChunk>>,
    out: &mut LoginOutput,
) {
    let _ = tokio::time::timeout(Duration::from_millis(200), async {
        while let Some(chunk) = output_rx.recv().await {
            if let Ok(chunk) = chunk {
                out.record(&chunk);
            }
        }
    })
    .await;
}

fn check_exit(binary: &Path, status: ExitStatus, out: &LoginOutput) -> Result<(), Error> {
    if status.success() {
        Ok(())
    } else {
        Err(command::failure(
            binary,
            LOGIN_ARGS,
            status,
            &out.stdout,
            &out.stderr,
        ))
    }
}

fn timed_out(binary: &Path, phase: &str, timeout: Duration) -> Error {
    Error::CommandFailed(format!(
        "{} {} timed out after {}s {phase}",
        binary.display(),
        LOGIN_ARGS.join(" "),
        timeout.as_secs()
    ))
}

fn find_login_url(text: &str, require_trailing_whitespace: bool) -> Option<String> {
    for (start, _) in text.match_indices("https://") {
        let rest = &text[start..];
        let end = rest.find(char::is_whitespace);
        let raw = match (end, require_trailing_whitespace) {
            (Some(idx), _) => &rest[..idx],
            (None, true) => continue,
            (None, false) => rest,
        };
        let cleaned = raw.trim_end_matches(['"', '\'', '>', ')', ']', ',', ';']);
        if let Ok(parsed) = url::Url::parse(cleaned)
            && parsed.scheme() == "https"
            && parsed.host_str().is_some_and(|host| !host.is_empty())
        {
            return Some(cleaned.to_owned());
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::sync::Mutex;

    use async_trait::async_trait;
    use axo_ai::auth::provider::{DeviceCode, LoginSelect};

    #[derive(Default)]
    struct MockInteraction {
        opened_urls: Mutex<Vec<(String, Option<String>)>>,
        prompts: Mutex<Vec<LoginPrompt>>,
        reply: Mutex<Option<String>>,
    }

    impl MockInteraction {
        fn with_reply(reply: &str) -> Self {
            Self {
                opened_urls: Mutex::new(Vec::new()),
                prompts: Mutex::new(Vec::new()),
                reply: Mutex::new(Some(reply.to_owned())),
            }
        }
    }

    #[async_trait]
    impl LoginInteraction for MockInteraction {
        async fn open_url(&self, url: &str, instructions: Option<&str>) {
            self.opened_urls
                .lock()
                .unwrap()
                .push((url.to_owned(), instructions.map(str::to_owned)));
        }

        async fn device_code(&self, _code: &DeviceCode) {}

        async fn prompt(&self, prompt: &LoginPrompt) -> Result<String, axo_ai::Error> {
            self.prompts.lock().unwrap().push(prompt.clone());
            self.reply
                .lock()
                .unwrap()
                .take()
                .ok_or(axo_ai::Error::InputUnavailable)
        }

        async fn select(&self, _select: &LoginSelect) -> Result<String, axo_ai::Error> {
            Err(axo_ai::Error::InputUnavailable)
        }

        async fn progress(&self, _message: &str) {}
    }

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, body).unwrap();
        let mut perms = std::fs::metadata(&path).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&path, perms).unwrap();
        path
    }

    fn test_env() -> EnvMap {
        std::env::vars_os().collect()
    }

    async fn retry_etxtbsy<T, F, Fut>(mut op: F) -> Result<T, Error>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T, Error>>,
    {
        for attempt in 0..10 {
            match op().await {
                Err(Error::CommandFailed(ref msg))
                    if attempt < 9 && msg.contains("Text file busy") =>
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                other => return other,
            }
        }
        unreachable!()
    }

    fn pipes(stdout: &[u8], stderr: &[u8]) -> LoginOutput {
        LoginOutput {
            stdout: stdout.to_vec(),
            stderr: stderr.to_vec(),
        }
    }

    #[test]
    fn extract_login_url_handles_agy_output_and_edge_cases() {
        let sample = "\
Open this URL in a browser to sign in with Google:

  https://accounts.google.com/o/oauth2/auth?client_id=123&redirect_uri=http%3A%2F%2F127.0.0.1&scope=openid+email

Paste the authorization code (or full callback URL) and press Enter:
";
        assert_eq!(
            find_login_url(sample, false).as_deref(),
            Some(
                "https://accounts.google.com/o/oauth2/auth?client_id=123&redirect_uri=http%3A%2F%2F127.0.0.1&scope=openid+email"
            )
        );
        assert_eq!(
            find_login_url("Open (https://example.com/auth?code=1), then paste", false).as_deref(),
            Some("https://example.com/auth?code=1")
        );
        assert_eq!(find_login_url("no url here", false), None);
        assert_eq!(find_login_url("http://insecure.example.com", false), None);
        assert_eq!(find_login_url("https:// ", false), None);
        // Streaming helper waits for trailing whitespace before finalizing.
        assert_eq!(
            pipes(b"https://example.com/part", b"").login_url(true),
            None
        );
        assert_eq!(
            pipes(b"https://example.com/done\n", b"")
                .login_url(true)
                .as_deref(),
            Some("https://example.com/done")
        );
        // Stderr noise does not splice into a split URL on stdout.
        assert_eq!(
            pipes(
                b"https://example.com/part&state=ok\n",
                b"warning: keyring notice\n"
            )
            .login_url(true)
            .as_deref(),
            Some("https://example.com/part&state=ok")
        );
    }

    #[tokio::test]
    async fn auth_status_missing_signed_in_and_signed_out() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);
        let env = test_env();

        // Missing binary
        let missing = auth_status(None, &supervisor, &env).await.unwrap();
        assert_eq!(
            missing,
            ProviderStatus {
                state: AuthState::SignedOut,
                source: None,
                actions: AuthActions {
                    set_key: false,
                    login: false,
                    logout: false,
                },
            }
        );

        // Signed in
        let signed_in_bin = write_script(
            dir.path(),
            "fake-agy-in",
            "#!/bin/sh\nif [ \"$1\" = \"login\" ] && [ \"$2\" = \"--status\" ]; then\n  echo 'Signed in as user@example.com (Google OAuth).'\n  exit 0\nfi\nexit 2\n",
        );
        let status_in = retry_etxtbsy(|| auth_status(Some(&signed_in_bin), &supervisor, &env))
            .await
            .unwrap();
        assert_eq!(
            status_in,
            ProviderStatus {
                state: AuthState::SignedIn,
                source: Some(CredentialSource::External("agy".into())),
                actions: AuthActions {
                    set_key: false,
                    login: true,
                    logout: true,
                },
            }
        );

        // Signed out
        let signed_out_bin = write_script(
            dir.path(),
            "fake-agy-out",
            "#!/bin/sh\nif [ \"$1\" = \"login\" ] && [ \"$2\" = \"--status\" ]; then\n  echo 'Not signed in.' >&2\n  exit 1\nfi\nexit 2\n",
        );
        let status_out = retry_etxtbsy(|| auth_status(Some(&signed_out_bin), &supervisor, &env))
            .await
            .unwrap();
        assert_eq!(
            status_out,
            ProviderStatus {
                state: AuthState::SignedOut,
                source: None,
                actions: AuthActions {
                    set_key: false,
                    login: true,
                    logout: false,
                },
            }
        );
    }

    #[tokio::test]
    async fn login_round_trip_and_failure() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);
        let env = test_env();

        // Successful round trip with URL split across output writes and trimmed code written to stdin.
        let ok_bin = write_script(
            dir.path(),
            "fake-agy-login-ok",
            "#!/bin/sh\nif [ \"$1\" != \"login\" ] || [ \"$2\" != \"--no-browser\" ]; then\n  exit 2\nfi\nprintf 'Open this URL in a browser to sign in with Google:\\n\\n  https://accounts.google.com/o/oauth2/auth?client_id=abc'\nsleep 0.05\nprintf '&state=xyz\\n\\nPaste the authorization code (or full callback URL) and press Enter:\\n'\nIFS= read -r code\nif [ \"$code\" = \"secret-code-42\" ]; then\n  echo 'Signed in.'\n  exit 0\nfi\necho \"unexpected code: $code\" >&2\nexit 1\n",
        );

        let interaction = MockInteraction::with_reply("  secret-code-42  ");
        retry_etxtbsy(|| login(&ok_bin, &supervisor, &env, &interaction))
            .await
            .expect("login round trip succeeds");

        {
            let urls = interaction.opened_urls.lock().unwrap();
            assert_eq!(urls.len(), 1);
            assert_eq!(
                urls[0].0,
                "https://accounts.google.com/o/oauth2/auth?client_id=abc&state=xyz"
            );
            assert!(urls[0].1.is_some());

            let prompts = interaction.prompts.lock().unwrap();
            assert_eq!(prompts.len(), 1);
            assert_eq!(prompts[0].message, "Authorization code");
            assert!(prompts[0].secret);
        }

        // Non-zero exit surfaces stderr detail.
        let fail_bin = write_script(
            dir.path(),
            "fake-agy-login-fail",
            "#!/bin/sh\nprintf 'Open:\\n  https://accounts.google.com/o/oauth2/auth?x=1\\n\\nPaste the authorization code:\\n'\nIFS= read -r _\necho 'invalid authorization code' >&2\nexit 1\n",
        );
        let bad_interaction = MockInteraction::with_reply("bad");
        let err = retry_etxtbsy(|| login(&fail_bin, &supervisor, &env, &bad_interaction))
            .await
            .expect_err("bad code should fail");
        assert!(
            err.to_string().contains("invalid authorization code"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn logout_runs_and_surfaces_stderr_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let supervisor = ProcessSupervisor::new(axo::Supervision::ProcessGroup);
        let env = test_env();

        let ok_bin = write_script(
            dir.path(),
            "fake-agy-logout-ok",
            "#!/bin/sh\n[ \"$1\" = \"logout\" ] && exit 0\nexit 2\n",
        );
        retry_etxtbsy(|| logout(&ok_bin, &supervisor, &env))
            .await
            .expect("logout succeeds");

        let fail_bin = write_script(
            dir.path(),
            "fake-agy-logout-fail",
            "#!/bin/sh\necho 'keychain locked' >&2\nexit 1\n",
        );
        let err = retry_etxtbsy(|| logout(&fail_bin, &supervisor, &env))
            .await
            .expect_err("logout failure surfaces error");
        assert!(
            err.to_string().contains("keychain locked"),
            "unexpected error: {err}"
        );
    }
}
