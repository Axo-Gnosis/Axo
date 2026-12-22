//! Host-level external driver factory registry, model caching, and throttled usage queries.

use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use axo_ai::auth::provider::LoginInteraction;
use axo_ai::{AccountUsage, AuthActions, AuthMethodInfo, AuthState, ProviderStatus, now_ms};
use axo_macros::expose;
use indexmap::IndexMap;
use serde_json::Value;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use super::{
    DriverAnswer, DriverCompleteRequest, DriverInfo, DriverInitContext, DriverModel, SessionDriver,
};
use crate::error::Error;

/// The shortest gap between two `SessionDriverFactory::usage` fetches per driver.
const USAGE_FETCH_INTERVAL_MS: i64 = 5 * 60 * 1000;

/// Factory registered on [`crate::Axo`] for one external session harness (e.g. `"agy"`).
#[async_trait]
pub trait SessionDriverFactory: Send + Sync {
    /// Colon-free, slash-free driver id (e.g. `"agy"`, `"claude-code"`).
    fn id(&self) -> &str;
    fn display_name(&self) -> &str;
    fn models(&self) -> Vec<DriverModel>;

    async fn refresh_models(&self) -> Result<Vec<DriverModel>, Error> {
        Ok(self.models())
    }

    async fn create(&self, cx: DriverInitContext) -> Result<Arc<dyn SessionDriver>, Error>;

    async fn resume(
        &self,
        cx: DriverInitContext,
        saved_state: Option<Value>,
    ) -> Result<Arc<dyn SessionDriver>, Error>;

    async fn usage(&self) -> Result<Option<AccountUsage>, Error> {
        Ok(None)
    }

    /// Runs a standalone one-shot completion without attaching to a live session.
    async fn complete(
        &self,
        _req: DriverCompleteRequest,
        _on_delta: Arc<dyn Fn(String) + Send + Sync>,
        _cancel: CancellationToken,
    ) -> Result<DriverAnswer, Error> {
        Err(Error::UnsupportedByBackend {
            capability: "complete".into(),
            backend: self.id().to_owned(),
        })
    }

    /// Authentication methods supported by this driver. `AuthMethodInfo::Login` means the
    /// driver accepts [`SessionDriverFactory::login`], wherever the credential is stored.
    fn auth_methods(&self) -> Vec<AuthMethodInfo> {
        Vec::new()
    }

    /// Current authentication status for this driver.
    async fn auth_status(&self) -> Result<ProviderStatus, Error> {
        Ok(ProviderStatus {
            state: AuthState::NotNeeded,
            source: None,
            actions: AuthActions::default(),
        })
    }

    /// Starts an interactive login flow for this driver.
    async fn login(&self, _interaction: &dyn LoginInteraction) -> Result<(), Error> {
        Err(Error::UnsupportedByBackend {
            capability: "login".into(),
            backend: self.id().to_owned(),
        })
    }

    /// Signs out of this driver, clearing any stored or external credentials.
    async fn logout(&self) -> Result<(), Error> {
        Err(Error::UnsupportedByBackend {
            capability: "logout".into(),
            backend: self.id().to_owned(),
        })
    }

    /// Best-effort deletion of remote/external session state saved in `Entry::DriverState`.
    async fn delete_session(&self, _saved_state: Value) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Default)]
struct TrackedDriverUsage {
    report: Option<AccountUsage>,
    attempted: Option<i64>,
}

struct RegisteredDriver {
    factory: Arc<dyn SessionDriverFactory>,
    /// Cached models from the latest successful `refresh_models`, if any.
    cached_models: Option<Vec<DriverModel>>,
    usage: TrackedDriverUsage,
}

/// Thread-safe registry of external [`SessionDriverFactory`] instances owned by [`crate::Axo`].
pub struct DriverRegistry {
    drivers: Mutex<IndexMap<String, RegisteredDriver>>,
    changes: watch::Sender<u64>,
    usage_changes: watch::Sender<u64>,
}

impl Default for DriverRegistry {
    fn default() -> Self {
        Self {
            drivers: Mutex::new(IndexMap::new()),
            changes: watch::channel(0).0,
            usage_changes: watch::channel(0).0,
        }
    }
}

fn validate_driver_id(id: &str) -> Result<(), Error> {
    let valid = !id.is_empty()
        && !matches!(id, "native" | "driven")
        && !id.contains([':', '/'])
        && !id.chars().any(char::is_whitespace);
    if valid {
        Ok(())
    } else {
        Err(Error::InvalidInput(format!(
            "Invalid driver id \"{id}\": must be non-empty, colon-free, slash-free, without whitespace, and not \"native\" or \"driven\""
        )))
    }
}

#[expose]
impl DriverRegistry {
    #[ext(skip = "host construction")]
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Registers a driver factory; validates that `factory.id()` is colon-free and slash-free.
    /// A native provider with the same id wins: `<id>/<model>` selectors resolve to it first.
    #[ext(skip = "takes a live SessionDriverFactory")]
    pub fn register(&self, factory: Arc<dyn SessionDriverFactory>) -> Result<(), Error> {
        let id = factory.id();
        validate_driver_id(id)?;
        self.drivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(
                id.to_owned(),
                RegisteredDriver {
                    factory,
                    cached_models: None,
                    usage: TrackedDriverUsage::default(),
                },
            );
        self.changes.send_modify(|rev| *rev += 1);
        Ok(())
    }

    #[ext(skip = "host registry mutation")]
    pub fn unregister(&self, id: &str) -> bool {
        let removed = self
            .drivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .shift_remove(id)
            .is_some();
        if removed {
            self.changes.send_modify(|rev| *rev += 1);
        }
        removed
    }

    #[ext(skip = "returns a live SessionDriverFactory")]
    pub fn get(&self, id: &str) -> Option<Arc<dyn SessionDriverFactory>> {
        self.drivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(id)
            .map(|entry| entry.factory.clone())
    }

    /// The factory registered under `id`, or `Error::DriverNotFound`.
    #[ext(skip = "returns a live SessionDriverFactory")]
    pub fn require(&self, id: &str) -> Result<Arc<dyn SessionDriverFactory>, Error> {
        self.get(id)
            .ok_or_else(|| Error::DriverNotFound(id.to_owned()))
    }

    /// Changes whenever a driver is registered or unregistered, or a refresh changes its
    /// model list.
    #[ext(skip = "live watch receiver")]
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changes.subscribe()
    }

    #[ext(skip = "host registry query")]
    pub fn drivers(&self) -> Vec<DriverInfo> {
        let entries: Vec<(String, String, Vec<DriverModel>)> = {
            let guard = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
            guard
                .values()
                .map(|entry| {
                    let models = entry
                        .cached_models
                        .clone()
                        .unwrap_or_else(|| entry.factory.models());
                    (
                        entry.factory.id().to_owned(),
                        entry.factory.display_name().to_owned(),
                        models,
                    )
                })
                .collect()
        };
        entries
            .into_iter()
            .map(|(id, display_name, models)| DriverInfo {
                id,
                display_name,
                models,
            })
            .collect()
    }

    #[ext(skip = "host registry query")]
    pub fn models(&self) -> Vec<DriverModel> {
        let guard = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .values()
            .flat_map(|entry| {
                entry
                    .cached_models
                    .clone()
                    .unwrap_or_else(|| entry.factory.models())
            })
            .collect()
    }

    #[ext(skip = "host registry query")]
    pub fn models_for(&self, driver: &str) -> Vec<DriverModel> {
        let guard = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(entry) = guard.get(driver) else {
            return Vec::new();
        };
        entry
            .cached_models
            .clone()
            .unwrap_or_else(|| entry.factory.models())
    }

    #[ext(skip = "host registry query")]
    pub fn find_model(&self, driver: &str, id: &str) -> Option<DriverModel> {
        self.models_for(driver)
            .into_iter()
            .find(|model| model.id == id)
    }

    #[ext(skip = "host registry query")]
    pub async fn refresh_models(&self, driver: &str) -> Result<Vec<DriverModel>, Error> {
        let models = self.require(driver)?.refresh_models().await?;
        let changed = {
            let mut guard = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
            guard.get_mut(driver).is_some_and(|entry| {
                entry.cached_models.replace(models.clone()).as_ref() != Some(&models)
            })
        };
        if changed {
            self.changes.send_modify(|rev| *rev += 1);
        }
        Ok(models)
    }

    #[ext(skip = "host registry query")]
    pub fn usage(&self, driver: &str) -> Option<AccountUsage> {
        let guard = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
        guard.get(driver)?.usage.report.clone()
    }

    /// Asks `driver` for its account usage unless attempted in the last 5 minutes,
    /// mirroring `axo_ai::Models::refresh_usage`.
    #[ext(skip = "host registry query")]
    pub async fn refresh_usage(&self, driver: &str) -> Result<Option<AccountUsage>, Error> {
        let now = now_ms();
        let (factory, due) = {
            let mut guard = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(entry) = guard.get_mut(driver) else {
                return Ok(None);
            };
            let due = entry
                .usage
                .attempted
                .is_none_or(|at| now - at >= USAGE_FETCH_INTERVAL_MS);
            if due {
                entry.usage.attempted = Some(now);
            }
            (entry.factory.clone(), due)
        };
        if due {
            let fetched = factory.usage().await?;
            let changed = {
                let mut guard = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
                if let Some(entry) = guard.get_mut(driver) {
                    let next = fetched.map(|report| AccountUsage {
                        fetched_at: Some(now_ms()),
                        ..report
                    });
                    let changed = entry.usage.report != next;
                    entry.usage.report = next;
                    changed
                } else {
                    false
                }
            };
            if changed {
                self.usage_changes.send_modify(|rev| *rev += 1);
            }
        }
        Ok(self.usage(driver))
    }

    #[ext(skip = "live watch receiver")]
    pub fn subscribe_usage(&self) -> watch::Receiver<u64> {
        self.usage_changes.subscribe()
    }
}
