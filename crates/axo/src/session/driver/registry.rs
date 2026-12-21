//! Host-level external driver factory registry, model caching, and throttled usage queries.

use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use axo_ai::{AccountUsage, now_ms};
use axo_macros::expose;
use indexmap::IndexMap;
use serde_json::Value;
use tokio::sync::watch;

use super::{DriverInfo, DriverInitContext, DriverModel, SessionDriver};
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
    usage_changes: watch::Sender<u64>,
}

impl Default for DriverRegistry {
    fn default() -> Self {
        Self {
            drivers: Mutex::new(IndexMap::new()),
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
            self.usage_changes.send_modify(|rev| *rev += 1);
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
        let factory = self
            .get(driver)
            .ok_or_else(|| Error::DriverNotFound(driver.to_owned()))?;
        let models = factory.refresh_models().await?;
        let mut guard = self.drivers.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(entry) = guard.get_mut(driver) {
            entry.cached_models = Some(models.clone());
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
