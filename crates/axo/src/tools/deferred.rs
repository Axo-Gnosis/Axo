//! Per-session deferred tools and requests for their documentation.

use std::sync::{Arc, Mutex};

use axo_agent::Tool;
use sha2::{Digest, Sha256};

use super::{Exposure, ToolGroupLoader};

#[derive(Clone)]
pub(crate) struct DeferredEntry {
    pub tool: Arc<dyn Tool>,
    pub exposure: Exposure,
    pub group: Option<String>,
    pub fingerprint: String,
}

impl DeferredEntry {
    pub(crate) fn new(tool: Arc<dyn Tool>, exposure: Exposure, group: Option<String>) -> Self {
        let fingerprint = tool_fingerprint(tool.as_ref());
        Self {
            tool,
            exposure,
            group,
            fingerprint,
        }
    }
}

pub(crate) fn tool_fingerprint(tool: &dyn Tool) -> String {
    let mut hasher = Sha256::new();
    let hash_opt_json = |hasher: &mut Sha256, value: Option<&serde_json::Value>| match value {
        Some(value) => {
            hasher.update([1]);
            if let Ok(bytes) = serde_json::to_vec(value) {
                hasher.update(&bytes);
            }
        }
        None => hasher.update([0]),
    };
    hasher.update(tool.description().as_bytes());
    hasher.update(b"\0");
    if let Ok(params) = serde_json::to_vec(tool.parameters()) {
        hasher.update(&params);
    }
    hasher.update(b"\0");
    for guideline in tool.prompt_guidelines() {
        hasher.update(guideline.len().to_le_bytes());
        hasher.update(guideline.as_bytes());
    }
    hasher.update(b"\0");
    hash_opt_json(&mut hasher, tool.top_level_output_schema());
    hasher.update(b"\0");
    hash_opt_json(&mut hasher, tool.output_schema());
    hasher.update(b"\0");
    match tool.raw_input() {
        Some(raw) => {
            hasher.update([1]);
            hasher.update(raw.as_bytes());
        }
        None => hasher.update([0]),
    }
    let digest = hasher.finalize();
    format!(
        "{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7]
    )
}

#[derive(Default)]
struct State {
    tools: Vec<DeferredEntry>,
    requested: Vec<String>,
    loaders: Vec<Arc<dyn ToolGroupLoader>>,
}

#[derive(Default)]
pub(crate) struct Deferred {
    state: Mutex<State>,
}

impl Deferred {
    pub(crate) fn set(&self, tools: Vec<DeferredEntry>) {
        self.state.lock().expect("deferred tools lock").tools = tools;
    }

    pub(crate) fn set_loaders(&self, loaders: Vec<Arc<dyn ToolGroupLoader>>) {
        self.state.lock().expect("deferred tools lock").loaders = loaders;
    }

    pub(crate) fn loaders(&self) -> Vec<Arc<dyn ToolGroupLoader>> {
        self.state
            .lock()
            .expect("deferred tools lock")
            .loaders
            .clone()
    }

    pub(crate) fn entries(&self) -> Vec<DeferredEntry> {
        self.state
            .lock()
            .expect("deferred tools lock")
            .tools
            .clone()
    }

    pub(crate) fn get(&self, name: &str) -> Option<DeferredEntry> {
        self.state
            .lock()
            .expect("deferred tools lock")
            .tools
            .iter()
            .find(|entry| entry.tool.name() == name)
            .cloned()
    }

    pub(crate) fn group(&self, group: &str) -> Vec<DeferredEntry> {
        self.state
            .lock()
            .expect("deferred tools lock")
            .tools
            .iter()
            .filter(|entry| entry.group.as_deref() == Some(group))
            .cloned()
            .collect()
    }

    /// Queues `name` for promotion only when it is a single `Exposure::Deferred` tool.
    /// `Exposure::Hidden` tools and group paths are never promoted into native declarations.
    pub(crate) fn request(&self, name: &str) {
        let mut state = self.state.lock().expect("deferred tools lock");
        if !state
            .tools
            .iter()
            .any(|entry| entry.tool.name() == name && entry.exposure == Exposure::Deferred)
        {
            return;
        }
        if !state.requested.iter().any(|requested| requested == name) {
            state.requested.push(name.to_owned());
        }
    }

    pub(crate) fn take_requested(&self) -> Vec<String> {
        std::mem::take(&mut self.state.lock().expect("deferred tools lock").requested)
    }
}

pub(crate) fn summary(tool: &dyn Tool) -> String {
    tool.description()
        .lines()
        .map(str::trim)
        .find(|line| {
            line.chars()
                .any(|ch| !ch.is_control() && !ch.is_whitespace())
        })
        .unwrap_or("")
        .chars()
        .filter(|ch| !ch.is_control())
        .take(200)
        .collect()
}
