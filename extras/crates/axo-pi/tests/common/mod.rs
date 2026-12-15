//! A real axo host for the extension: `Models`, an `Axo` and an `Extensions` manager over one
//! private directory, built from public APIs only. Shared by the acceptance test and the live
//! smoke example.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axo::{Axo, EnabledExtension, EnvMap, JsonlStore};
use axo_ai::{
    AssistantEvent, FileCredentialStore, Model, Models, ModelsConfig, ModelsOptions,
    SimpleStreamOptions, Streamer, Transcript,
};
use axo_extensions::{ExtensionOptions, ExtensionPhase, Extensions};
use futures::StreamExt;
use tokio_util::sync::CancellationToken;

/// Covers a first `bun install` of pi over a slow connection.
const WAIT_LIMIT: Duration = Duration::from_secs(600);

pub struct Host {
    pub models: Arc<Models>,
    pub extensions: Arc<Extensions>,
    temp: tempfile::TempDir,
}

impl Host {
    /// A host whose runners get exactly `env`. `env` receives the host's directory first, so
    /// it can point `HOME` into it.
    pub async fn start(bun: &Path, env: impl FnOnce(&Path) -> EnvMap) -> Self {
        // Under /tmp: the runner's socket path must stay below the Unix path limit.
        let temp = tempfile::Builder::new()
            .prefix("axopi")
            .tempdir_in("/tmp")
            .unwrap();
        for sub in ["root", "data", "runtime", "sessions", "home", "tmp"] {
            std::fs::create_dir(temp.path().join(sub)).unwrap();
        }
        // axo's own credential file, where this provider's marker lands.
        let credentials = Arc::new(FileCredentialStore::new(temp.path().join("auth.json")));
        let models = Arc::new(
            Models::load(ModelsOptions {
                cache_dir: None,
                extended_context: false,
                config: ModelsConfig::default(),
                credentials,
                http_client: None,
            })
            .await
            .unwrap(),
        );
        let store = Arc::new(JsonlStore::new(temp.path().join("sessions")));
        let axo = Arc::new(Axo::builder(models.clone(), store).build());
        let extensions = Arc::new(
            Extensions::new(
                axo,
                ExtensionOptions {
                    bun: Some(bun.to_owned()),
                    roots: vec![temp.path().join("root")],
                    data_root: temp.path().join("data"),
                    runtime_dir: temp.path().join("runtime"),
                    env: Arc::new(env(temp.path())),
                    store: None,
                    auto_install: true,
                },
            )
            .unwrap(),
        );
        Self {
            models,
            extensions,
            temp,
        }
    }

    pub fn path(&self, sub: &str) -> PathBuf {
        self.temp.path().join(sub)
    }

    /// Writes the package into this host's extension root.
    pub fn write(&self, options: &axo_pi::Options) -> bool {
        axo_pi::write_extension(&self.path("root"), options).unwrap()
    }

    pub async fn enable(&self) {
        let enabled = EnabledExtension {
            id: axo_pi::EXTENSION_ID.into(),
            group: None,
        };
        self.extensions.configure(&[enabled]).await.unwrap();
    }

    /// Waits until `check` holds, failing at once when the extension cannot run.
    pub async fn wait_for(&self, what: &str, mut check: impl FnMut() -> bool) {
        let start = Instant::now();
        while !check() {
            for status in self.extensions.status() {
                assert!(
                    status.phase != ExtensionPhase::Disabled
                        && status.phase != ExtensionPhase::Unavailable,
                    "waiting for {what}: {status:?}"
                );
            }
            assert!(start.elapsed() < WAIT_LIMIT, "timed out waiting for {what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Waits until `selector` (`pi/<pi provider>/<pi model>`) is listed, or no longer is.
    pub async fn wait_model(&self, selector: &str, present: bool) -> Option<Model> {
        self.wait_for(selector, || self.models.find(selector).is_some() == present)
            .await;
        self.models.find(selector)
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
        self.extensions.shutdown().await;
    }
}

/// The least a runner needs: a home, a temp directory, the caller's `PATH`, and Bun's
/// download cache kept outside the host directory so later runs install without the network.
pub fn base_env(home: &Path, tmp: &Path) -> EnvMap {
    let mut env = EnvMap::new();
    env.insert("HOME".into(), home.into());
    env.insert("TMPDIR".into(), tmp.into());
    if let Some(path) = std::env::var_os("PATH") {
        env.insert("PATH".into(), path);
    }
    if let Some(home) = std::env::var_os("HOME") {
        let cache = Path::new(&home).join(".bun/install/cache");
        env.insert("BUN_INSTALL_CACHE_DIR".into(), cache.into());
    }
    env
}
