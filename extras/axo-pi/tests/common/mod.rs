//! A real axo host for pi: `Models` with its own credential file, a process supervisor, and
//! `Pi::start` over one private directory, built from public APIs only. Shared by the
//! acceptance test and the live smoke example, which each use part of it.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axo::{EnvMap, ProcessSupervisor, Supervision};
use axo_ai::{
    AssistantEvent, FileCredentialStore, Model, Models, ModelsConfig, ModelsOptions, ProviderInfo,
    SimpleStreamOptions, Streamer, Transcript,
};
use axo_pi::{Credentials, HelperState, Options, Pi};
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

/// Covers a helper start and, in the smoke run, pi's catalog fetches.
const WAIT_LIMIT: Duration = Duration::from_secs(60);

pub struct Host {
    pub models: Arc<Models>,
    pub supervisor: Arc<ProcessSupervisor>,
    pub pi: Pi,
    /// What `pi` was started with.
    pub options: Options,
    temp: tempfile::TempDir,
}

impl Host {
    /// A host whose pi runs with `bun` over `<temp>/pi`, with shared credentials, no ambient
    /// keys and the offline environment of `offline_env`. `configure(temp, options)` may change
    /// the options, environment included, before the start.
    pub async fn start(bun: &Path, configure: impl FnOnce(&Path, &mut Options)) -> Self {
        // Under /tmp: the helper's socket path must stay below the Unix path limit.
        let temp = tempfile::Builder::new()
            .prefix("axopi")
            .tempdir_in("/tmp")
            .unwrap();
        for sub in ["home", "tmp"] {
            std::fs::create_dir(temp.path().join(sub)).unwrap();
        }
        // axo's own credential file: pi's sign-ins must never land here.
        let credentials = Arc::new(FileCredentialStore::new(temp.path().join("auth.json")));
        let models = Arc::new(
            Models::load(ModelsOptions {
                cache_dir: None,
                extended_context: false,
                config: ModelsConfig::default(),
                credentials,
                http_client: None,
                websocket_client: None,
            })
            .await
            .unwrap(),
        );
        let supervisor = ProcessSupervisor::new(Supervision::ProcessGroup);
        let mut options = Options {
            bun: bun.to_owned(),
            dir: temp.path().join("pi"),
            env: offline_env(temp.path()),
            credentials: Credentials::Shared,
            ambient: false,
        };
        configure(temp.path(), &mut options);
        let pi = Pi::start(&models, supervisor.clone(), options.clone()).unwrap();
        Self {
            models,
            supervisor,
            pi,
            options,
            temp,
        }
    }

    pub fn path(&self, sub: &str) -> PathBuf {
        self.temp.path().join(sub)
    }

    /// Waits until `check` holds, failing at once when the helper cannot start.
    pub async fn wait_for(&self, what: &str, mut check: impl FnMut() -> bool) {
        let start = Instant::now();
        while !check() {
            if let HelperState::Failed(error) = self.pi.status().helper {
                assert!(
                    !error.starts_with("cannot start"),
                    "waiting for {what}: {error}"
                );
            }
            assert!(start.elapsed() < WAIT_LIMIT, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Waits until the helper has answered `open`.
    pub async fn wait_running(&self) {
        self.wait_for("the pi helper", || {
            self.pi.status().helper == HelperState::Running
        })
        .await;
    }

    pub fn provider(&self, id: &str) -> Option<ProviderInfo> {
        self.models.providers().into_iter().find(|p| p.id == id)
    }

    /// Waits until provider `id` is published.
    pub async fn wait_provider(&self, id: &str) -> ProviderInfo {
        self.wait_for(id, || self.provider(id).is_some()).await;
        self.provider(id).unwrap()
    }

    /// Waits until provider `id` is gone.
    pub async fn wait_gone(&self, id: &str) {
        self.wait_for(&format!("{id} to go"), || self.provider(id).is_none())
            .await;
    }

    /// Every event of one request to `model`.
    pub async fn stream(
        &self,
        model: &Model,
        transcript: Transcript,
        options: SimpleStreamOptions,
    ) -> Vec<AssistantEvent> {
        let cancel = CancellationToken::new();
        Streamer::stream(&*self.models, model, transcript, options, cancel)
            .collect()
            .await
    }

    pub async fn close(self) {
        self.pi.shutdown().await;
    }
}

/// The least the helper needs: a home (`<temp>/home`), a temp directory (`<temp>/tmp`) and the
/// caller's `PATH`, with pi's catalog fetches off (`PI_OFFLINE`); requests still go out.
fn offline_env(temp: &Path) -> EnvMap {
    let mut env = EnvMap::new();
    env.insert("HOME".into(), temp.join("home").into());
    env.insert("TMPDIR".into(), temp.join("tmp").into());
    env.insert("PI_OFFLINE".into(), "1".into());
    if let Some(path) = std::env::var_os("PATH") {
        env.insert("PATH".into(), path);
    }
    env
}
