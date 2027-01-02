//! MCP-bundled Skills (SEP-2640) backed by `axo::SkillReader` with SHA-256 digest verification.

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axo::{SchemeRead, Skill, SkillReader};
use axo_agent::ToolError;
use rmcp::model::{
    GetSkillRequestParams, GetSkillResult, ReadResourceDirectoryRequestParams, SKILL_MD,
    SkillResource, SkillResources,
};
use tokio::sync::Mutex;

use super::cache::CachedSkill;
use super::naming::normalize_mcp_skill_name;
use super::pool::ManagerInner;
use super::resources::convert_read_resource_result;

/// Builds virtual `axo::Skill` definitions for every SEP-2640 skill advertised by `server_name`,
/// reusing cached `Arc<dyn SkillReader>` handles from `reader_cache` so `Skill::eq` stays stable.
pub(crate) fn build_mcp_skills(
    manager: Weak<ManagerInner>,
    session_id: &Arc<str>,
    server_name: &str,
    skills: &[CachedSkill],
    reader_cache: &mut std::collections::HashMap<(String, String), Arc<dyn SkillReader>>,
) -> Vec<Skill> {
    let mut out = Vec::with_capacity(skills.len());
    for cached in skills {
        let Some(skill_uri) = cached.uri.clone() else {
            continue;
        };
        let normalized_name = normalize_mcp_skill_name(server_name, &cached.name);
        let description = if cached.description.trim().is_empty() {
            format!("MCP skill '{}' from server '{server_name}'", cached.name)
        } else {
            cached.description.clone()
        };
        let cache_key = (server_name.to_owned(), skill_uri.clone());
        let reader = Arc::clone(reader_cache.entry(cache_key).or_insert_with(|| {
            Arc::new(McpSkillReader {
                manager: manager.clone(),
                session_id: Arc::clone(session_id),
                server_name: server_name.to_owned(),
                skill_uri,
                cached_manifest: Mutex::new(None),
            }) as Arc<dyn SkillReader>
        }));
        out.push(Skill {
            name: normalized_name,
            description,
            path: None,
            reader: Some(reader),
            disable_model_invocation: false,
            argument_hint: None,
            origin: Some(format!("mcp:{server_name}")),
        });
    }
    out
}

/// Async virtual reader for one MCP-bundled SEP-2640 skill.
/// Honors `GetSkillResult::ttl_ms` and verifies SHA-256 digests via `rmcp`'s `SkillResource::verify`.
struct McpSkillReader {
    manager: Weak<ManagerInner>,
    session_id: Arc<str>,
    server_name: String,
    skill_uri: String,
    cached_manifest: Mutex<Option<(GetSkillResult, Instant)>>,
}

/// Default manifest cache TTL when a server's `skills/get` response omits `ttl_ms` (5 minutes).
const DEFAULT_SKILL_MANIFEST_TTL: Duration = Duration::from_secs(300);

impl McpSkillReader {
    fn manager(&self) -> Result<Arc<ManagerInner>, ToolError> {
        self.manager
            .upgrade()
            .ok_or_else(|| ToolError("MCP manager shut down".into()))
    }

    async fn fetch_manifest(
        &self,
        force_refresh: bool,
    ) -> Result<(GetSkillResult, bool), ToolError> {
        if !force_refresh {
            let guard = self.cached_manifest.lock().await;
            if let Some((result, fetched_at)) = guard.as_ref() {
                let valid = match result.ttl_ms {
                    Some(0) => false,
                    Some(ms) => fetched_at.elapsed() < Duration::from_millis(ms),
                    None => fetched_at.elapsed() < DEFAULT_SKILL_MANIFEST_TTL,
                };
                if valid {
                    return Ok((result.clone(), true));
                }
            }
        }

        let manager = self.manager()?;
        let params = GetSkillRequestParams::new(self.skill_uri.clone());
        let result = manager
            .get_skill(&self.session_id, &self.server_name, params)
            .await
            .map_err(ToolError)?;
        result
            .skill
            .validate()
            .map_err(|err| ToolError(format!("Invalid MCP skill manifest: {err}")))?;

        if result.ttl_ms != Some(0) {
            let mut guard = self.cached_manifest.lock().await;
            *guard = Some((result.clone(), Instant::now()));
        }
        Ok((result, false))
    }

    fn base_dir_uri(skill_uri: &str) -> Result<&str, ToolError> {
        skill_uri.strip_suffix(SKILL_MD).ok_or_else(|| {
            ToolError(format!(
                "Skill URI '{skill_uri}' does not end with {SKILL_MD}"
            ))
        })
    }

    async fn read_with_manifest(
        &self,
        relative_path: Option<&str>,
        force_refresh: bool,
    ) -> Result<(SchemeRead, Option<(String, SkillResource)>, bool), ToolError> {
        let (manifest, from_cache) = self.fetch_manifest(force_refresh).await?;
        let base_dir = Self::base_dir_uri(&manifest.skill.uri)?;
        let target_uri = match relative_path {
            None => manifest.skill.uri.clone(),
            Some(rel) => format!("{base_dir}{rel}"),
        };

        let expected_resource = match &manifest.skill.resources {
            SkillResources::Files(files) => {
                let entry = files
                    .iter()
                    .find(|entry| entry.uri == target_uri)
                    .ok_or_else(|| {
                        ToolError(format!(
                            "File '{}' is not listed in MCP skill manifest for '{}'",
                            relative_path.unwrap_or(SKILL_MD),
                            manifest.skill.name()
                        ))
                    })?;
                Some((manifest.skill.name().to_owned(), entry.clone()))
            }
            SkillResources::Dynamic => None,
            _ => None,
        };

        let manager = self.manager()?;
        let read_res = manager
            .read_resource(&self.session_id, &self.server_name, &target_uri)
            .await
            .map_err(ToolError)?;
        let content = convert_read_resource_result(&self.server_name, &target_uri, read_res)?;
        Ok((content, expected_resource, from_cache))
    }
}

#[async_trait]
impl SkillReader for McpSkillReader {
    async fn read(&self, relative_path: Option<&str>) -> Result<SchemeRead, ToolError> {
        let (content, expected, from_cache) = self.read_with_manifest(relative_path, false).await?;
        if let Some((skill_name, entry)) = expected {
            let bytes: &[u8] = match &content {
                SchemeRead::Text(text) => text.as_bytes(),
                SchemeRead::Binary { bytes, .. } => bytes.as_slice(),
            };
            if let Err(first_err) = entry.verify(bytes) {
                if !from_cache {
                    return Err(ToolError(format!(
                        "MCP skill integrity check failed for '{skill_name}': {first_err}"
                    )));
                }
                // Retry once with a freshly fetched manifest in case the server rotated the skill
                // while our manifest was cached; genuine tampering will still fail verification.
                let (fresh_content, fresh_expected, _) =
                    self.read_with_manifest(relative_path, true).await?;
                if let Some((fresh_name, fresh_entry)) = fresh_expected {
                    let fresh_bytes: &[u8] = match &fresh_content {
                        SchemeRead::Text(text) => text.as_bytes(),
                        SchemeRead::Binary { bytes, .. } => bytes.as_slice(),
                    };
                    fresh_entry.verify(fresh_bytes).map_err(|err| {
                        ToolError(format!(
                            "MCP skill integrity check failed for '{fresh_name}': {err}"
                        ))
                    })?;
                    return Ok(fresh_content);
                }
                return Err(ToolError(format!(
                    "MCP skill integrity check failed for '{skill_name}': {first_err}"
                )));
            }
        }
        Ok(content)
    }

    async fn list(&self) -> Result<Vec<String>, ToolError> {
        let (manifest, _) = self.fetch_manifest(false).await?;
        let base_dir = Self::base_dir_uri(&manifest.skill.uri)?;
        match &manifest.skill.resources {
            SkillResources::Files(files) => {
                let mut rels = Vec::new();
                for file in files {
                    if let Some(rel) = file.uri.strip_prefix(base_dir)
                        && rel != SKILL_MD
                        && !rel.is_empty()
                    {
                        rels.push(rel.to_owned());
                    }
                }
                Ok(rels)
            }
            SkillResources::Dynamic => {
                let manager = self.manager()?;
                // Best-effort `resources/directory/read` if server supports it; otherwise empty list.
                let dir_uri = base_dir.to_owned();
                match manager
                    .read_resource_directory(
                        &self.session_id,
                        &self.server_name,
                        ReadResourceDirectoryRequestParams::new(dir_uri),
                    )
                    .await
                {
                    Ok(dir_res) => Ok(dir_res
                        .resources
                        .into_iter()
                        .filter_map(|r| r.uri.strip_prefix(base_dir).map(str::to_owned))
                        .filter(|rel| rel != SKILL_MD && !rel.is_empty())
                        .collect()),
                    Err(_) => Ok(Vec::new()),
                }
            }
            _ => Ok(Vec::new()),
        }
    }
}
