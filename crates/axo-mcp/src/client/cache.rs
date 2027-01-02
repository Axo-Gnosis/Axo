//! Secret-free atomic disk catalog and negotiated-protocol cache for MCP servers.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::McpServerInfo;

const CACHE_VERSION: u32 = 1;
static TMP_NONCE: AtomicU64 = AtomicU64::new(1);

/// Cached snapshot of one server's advertised primitives and negotiated protocol version.
/// Never stores auth tokens, custom header values, or environment secrets.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CachedCatalog {
    pub(crate) version: u32,
    pub(crate) negotiated_protocol: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) server_info: Option<McpServerInfo>,
    pub(crate) instructions: Option<String>,
    pub(crate) supports_resources: bool,
    pub(crate) tools: Vec<CachedTool>,
    pub(crate) resources: Vec<CachedResource>,
    pub(crate) resource_templates: Vec<CachedResourceTemplate>,
    pub(crate) prompts: Vec<CachedPrompt>,
    pub(crate) skills: Vec<CachedSkill>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CachedTool {
    pub(crate) raw_name: String,
    pub(crate) description: Option<String>,
    pub(crate) input_schema: serde_json::Map<String, Value>,
    pub(crate) output_schema: Option<serde_json::Map<String, Value>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CachedResource {
    pub(crate) uri: String,
    pub(crate) name: String,
    pub(crate) title: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) mime_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CachedResourceTemplate {
    pub(crate) uri_template: String,
    pub(crate) name: String,
    pub(crate) title: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) mime_type: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CachedPrompt {
    pub(crate) name: String,
    pub(crate) title: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) arguments: Vec<CachedPromptArgument>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CachedPromptArgument {
    pub(crate) name: String,
    pub(crate) description: Option<String>,
    pub(crate) required: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CachedSkill {
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) uri: Option<String>,
}

pub(crate) struct DiscoveredCatalog {
    pub(crate) negotiated_protocol: Option<String>,
    pub(crate) server_info: Option<McpServerInfo>,
    pub(crate) instructions: Option<String>,
    pub(crate) supports_resources: bool,
    pub(crate) tools: Vec<rmcp::model::Tool>,
    pub(crate) resources: Vec<rmcp::model::Resource>,
    pub(crate) resource_templates: Vec<rmcp::model::ResourceTemplate>,
    pub(crate) prompts: Vec<rmcp::model::Prompt>,
    pub(crate) skills: Vec<rmcp::model::Skill>,
}

impl CachedCatalog {
    pub(crate) fn from_discovered(discovered: DiscoveredCatalog) -> Self {
        Self {
            version: CACHE_VERSION,
            negotiated_protocol: discovered.negotiated_protocol,
            server_info: discovered.server_info,
            instructions: discovered.instructions,
            supports_resources: discovered.supports_resources,
            tools: discovered.tools.into_iter().map(Into::into).collect(),
            resources: discovered.resources.into_iter().map(Into::into).collect(),
            resource_templates: discovered
                .resource_templates
                .into_iter()
                .map(Into::into)
                .collect(),
            prompts: discovered.prompts.into_iter().map(Into::into).collect(),
            skills: discovered.skills.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<rmcp::model::Tool> for CachedTool {
    fn from(t: rmcp::model::Tool) -> Self {
        Self {
            raw_name: t.name.into_owned(),
            description: t.description.map(|d| d.into_owned()),
            input_schema: t.input_schema.as_ref().clone(),
            output_schema: t.output_schema.map(|s| s.as_ref().clone()),
        }
    }
}

impl From<rmcp::model::Resource> for CachedResource {
    fn from(r: rmcp::model::Resource) -> Self {
        Self {
            uri: r.uri,
            name: r.name,
            title: r.title,
            description: r.description,
            mime_type: r.mime_type,
        }
    }
}

impl From<rmcp::model::ResourceTemplate> for CachedResourceTemplate {
    fn from(t: rmcp::model::ResourceTemplate) -> Self {
        Self {
            uri_template: t.uri_template,
            name: t.name,
            title: t.title,
            description: t.description,
            mime_type: t.mime_type,
        }
    }
}

impl From<rmcp::model::Prompt> for CachedPrompt {
    fn from(p: rmcp::model::Prompt) -> Self {
        Self {
            name: p.name,
            title: p.title,
            description: p.description,
            arguments: p
                .arguments
                .unwrap_or_default()
                .into_iter()
                .map(|a| CachedPromptArgument {
                    name: a.name,
                    description: a.description,
                    required: a.required.unwrap_or(false),
                })
                .collect(),
        }
    }
}

impl From<rmcp::model::Skill> for CachedSkill {
    fn from(s: rmcp::model::Skill) -> Self {
        Self {
            name: s.name().to_owned(),
            description: s.frontmatter.description,
            uri: Some(s.uri),
        }
    }
}

/// Manages disk cache files under a host-supplied directory, keyed by `cache_identity_hash`.
#[derive(Debug, Clone)]
pub(crate) struct DiskCatalogCache {
    dir: PathBuf,
}

impl DiskCatalogCache {
    pub(crate) fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    fn path_for(&self, key: &str) -> PathBuf {
        self.dir.join(format!("{key}.json"))
    }

    pub(crate) fn load(&self, key: &str) -> Option<CachedCatalog> {
        let path = self.path_for(key);
        let bytes = std::fs::read(&path).ok()?;
        let catalog: CachedCatalog = serde_json::from_slice(&bytes).ok()?;
        if catalog.version != CACHE_VERSION {
            return None;
        }
        Some(catalog)
    }

    pub(crate) fn save_async(&self, key: String, catalog: Arc<CachedCatalog>) {
        let cache = self.clone();
        tokio::task::spawn_blocking(move || {
            if let Err(err) = cache.save(&key, &catalog) {
                tracing::warn!(cache_key = %key, %err, "failed to write MCP disk catalog cache");
            }
        });
    }

    pub(crate) fn remove_async(&self, key: String) {
        let cache = self.clone();
        tokio::task::spawn_blocking(move || {
            let _ = std::fs::remove_file(cache.path_for(&key));
        });
    }

    fn save(&self, key: &str, catalog: &CachedCatalog) -> std::io::Result<()> {
        let mut owned;
        let to_write = if catalog.version == CACHE_VERSION {
            catalog
        } else {
            owned = catalog.clone();
            owned.version = CACHE_VERSION;
            &owned
        };
        std::fs::create_dir_all(&self.dir)?;
        let target = self.path_for(key);
        let nonce = TMP_NONCE.fetch_add(1, Ordering::Relaxed);
        let tmp = self
            .dir
            .join(format!(".{key}.{}.{nonce}.tmp", std::process::id()));
        let bytes = serde_json::to_vec(to_write)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
        write_atomic(&tmp, &target, &bytes)
    }
}

fn write_atomic(tmp: &Path, target: &Path, bytes: &[u8]) -> std::io::Result<()> {
    std::fs::write(tmp, bytes)?;
    if let Err(err) = std::fs::rename(tmp, target) {
        let _ = std::fs::remove_file(tmp);
        return Err(err);
    }
    Ok(())
}
