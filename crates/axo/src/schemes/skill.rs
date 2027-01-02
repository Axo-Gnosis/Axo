//! Read-only URLs for discovered skills and their supporting files.

use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use axo_agent::ToolError;

use super::{Scheme, SchemeContext, SchemeRead, SchemeUrl, Target, join_contained};
use crate::context::definitions::LiveDefinitions;
use crate::context::skills::Skill;

/// Resolves every loaded skill, including skills hidden from model invocation.
pub struct SkillScheme {
    definitions: Arc<LiveDefinitions>,
}

impl SkillScheme {
    pub(crate) fn new(definitions: Arc<LiveDefinitions>) -> Self {
        Self { definitions }
    }

    fn lookup(&self, url: &SchemeUrl) -> Result<Skill, ToolError> {
        let defs = self.definitions.get();
        defs.skills
            .iter()
            .filter(|skill| {
                let name = &skill.name;
                url.path == *name
                    || url
                        .path
                        .strip_prefix(name.as_str())
                        .is_some_and(|rest| rest.starts_with('/'))
            })
            .max_by_key(|skill| skill.name.len())
            .cloned()
            .ok_or_else(|| {
                let name = url
                    .path
                    .split_once('/')
                    .map_or(url.path.as_str(), |(name, _)| name);
                ToolError(format!(
                    "Unknown skill: {name}. Available: {}",
                    super::available(defs.skills.iter().map(|skill| skill.name.clone()).collect())
                ))
            })
    }
}

/// Validates the relative path after `skill://<name>` for a virtual skill:
/// `Ok(None)` for `skill://<name>` or `skill://<name>/`, `Ok(Some(rel))` for a safe relative path.
fn virtual_rel<'a>(url: &'a SchemeUrl, skill_name: &str) -> Result<Option<&'a str>, ToolError> {
    if url.path == skill_name {
        return Ok(None);
    }
    let rest = &url.path[skill_name.len()..];
    let Some(rel) = rest.strip_prefix('/') else {
        return Err(ToolError(format!("Invalid skill URL: {url}")));
    };
    if rel.is_empty() {
        return Ok(None);
    }
    if rel.starts_with('/')
        || rel.contains('\\')
        || rel
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(ToolError(format!(
            "Path traversal or invalid relative path is not allowed in skill:// URLs: {url}"
        )));
    }
    Ok(Some(rel))
}

#[async_trait]
impl Scheme for SkillScheme {
    fn name(&self) -> &str {
        "skill"
    }

    fn prompt_doc(&self) -> &str {
        "`skill://<name>`: a skill's instructions; `skill://<name>/` is its directory (list it with `find`, or `read` for virtual skills), `skill://<name>/<path>` its other files; read-only."
    }

    async fn resolve(&self, url: &SchemeUrl, _cx: &SchemeContext) -> Result<Target, ToolError> {
        let skill = self.lookup(url)?;
        if let Some(skill_path) = &skill.path {
            let path = if url.path == skill.name {
                skill_path.clone()
            } else {
                let rest = url.path[skill.name.len()..].trim_start_matches('/');
                let root = skill_path.parent().unwrap_or_else(|| Path::new("."));
                join_contained(root, url, rest, false)?
            };
            return Ok(Target::File {
                path,
                writable: false,
            });
        }
        if skill.reader.is_some() {
            virtual_rel(url, &skill.name)?;
            return Ok(Target::Virtual);
        }
        Err(ToolError(format!(
            "Skill '{}' has neither a file path nor a virtual reader",
            skill.name
        )))
    }

    async fn read(&self, url: &SchemeUrl, _cx: &SchemeContext) -> Result<SchemeRead, ToolError> {
        let skill = self.lookup(url)?;
        let Some(reader) = &skill.reader else {
            return Err(ToolError(format!("{url} cannot be read virtually")));
        };
        if url.path == skill.name {
            return reader.read(None).await;
        }
        let Some(rel) = virtual_rel(url, &skill.name)? else {
            let files = reader.list().await?;
            if files.is_empty() {
                return Ok(SchemeRead::Text(format!(
                    "Skill '{}' has no supporting files.",
                    skill.name
                )));
            }
            let mut text = format!("Supporting files for skill://{}/:", skill.name);
            for file in files {
                text.push_str(&format!("\n- {file}"));
            }
            return Ok(SchemeRead::Text(text));
        };
        reader.read(Some(rel)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::definitions::ResolvedDefinitions;
    use crate::context::skills::Skill;
    use std::path::PathBuf;

    #[tokio::test]
    async fn nested_skill_names_resolve_to_the_longest_match() {
        let skills = [
            ("team", "/s/team/SKILL.md"),
            ("team/deploy", "/s/deploy/SKILL.md"),
        ]
        .into_iter()
        .map(|(name, path)| Skill {
            name: name.into(),
            description: String::new(),
            path: Some(path.into()),
            reader: None,
            disable_model_invocation: false,
            argument_hint: None,
            origin: None,
        })
        .collect();
        let scheme = SkillScheme::new(Arc::new(LiveDefinitions::new(ResolvedDefinitions {
            skills,
            ..Default::default()
        })));
        let context = SchemeContext {
            session_id: "t".into(),
            root_session_id: "t".into(),
            session_dir: "/x".into(),
            cwd: "/x".into(),
        };
        for (path, expected) in [
            ("team/deploy", Ok("/s/deploy/SKILL.md")),
            ("team/", Ok("/s/team")),
            ("team/deploy/", Ok("/s/deploy")),
            ("team/deploy/ref.md", Ok("/s/deploy/ref.md")),
            ("team/notes.md", Ok("/s/team/notes.md")),
            (
                "nope/x",
                Err("Unknown skill: nope. Available: team, team/deploy"),
            ),
        ] {
            let url = SchemeUrl {
                scheme: "skill".into(),
                path: path.into(),
            };
            let expected = expected
                .map(|path| Target::File {
                    path: PathBuf::from(path),
                    writable: false,
                })
                .map_err(str::to_owned);
            assert_eq!(
                scheme
                    .resolve(&url, &context)
                    .await
                    .map_err(|error| error.0),
                expected,
                "{url}"
            );
        }
    }

    struct MemReader {
        files: Vec<&'static str>,
    }

    #[async_trait]
    impl crate::context::skills::SkillReader for MemReader {
        async fn read(&self, relative_path: Option<&str>) -> Result<SchemeRead, ToolError> {
            match relative_path {
                None => Ok(SchemeRead::Text("SKILL".into())),
                Some(rel) => Ok(SchemeRead::Text(format!("FILE:{rel}"))),
            }
        }
        async fn list(&self) -> Result<Vec<String>, ToolError> {
            Ok(self.files.iter().map(|s| (*s).to_owned()).collect())
        }
    }

    #[tokio::test]
    async fn virtual_skills_validate_paths_in_resolve_and_read() {
        let make_scheme = |files: Vec<&'static str>| {
            SkillScheme::new(Arc::new(LiveDefinitions::new(ResolvedDefinitions {
                skills: vec![Skill {
                    name: "virt".into(),
                    description: "virtual".into(),
                    path: None,
                    reader: Some(Arc::new(MemReader { files })),
                    disable_model_invocation: false,
                    argument_hint: None,
                    origin: Some("host".into()),
                }],
                ..Default::default()
            })))
        };
        let context = SchemeContext {
            session_id: "t".into(),
            root_session_id: "t".into(),
            session_dir: "/x".into(),
            cwd: "/x".into(),
        };
        let url = |path: &str| SchemeUrl {
            scheme: "skill".into(),
            path: path.into(),
        };

        let scheme = make_scheme(vec!["notes/a.md", "ref.txt"]);
        assert_eq!(
            scheme.resolve(&url("virt"), &context).await.unwrap(),
            Target::Virtual
        );
        assert_eq!(
            scheme.resolve(&url("virt/"), &context).await.unwrap(),
            Target::Virtual
        );
        assert_eq!(
            scheme
                .resolve(&url("virt/notes/a.md"), &context)
                .await
                .unwrap(),
            Target::Virtual
        );
        assert_eq!(
            scheme.read(&url("virt"), &context).await.unwrap(),
            SchemeRead::Text("SKILL".into())
        );
        assert_eq!(
            scheme.read(&url("virt/"), &context).await.unwrap(),
            SchemeRead::Text("Supporting files for skill://virt/:\n- notes/a.md\n- ref.txt".into())
        );
        assert_eq!(
            scheme
                .read(&url("virt/notes/a.md"), &context)
                .await
                .unwrap(),
            SchemeRead::Text("FILE:notes/a.md".into())
        );

        let empty = make_scheme(vec![]);
        assert_eq!(
            empty.read(&url("virt/"), &context).await.unwrap(),
            SchemeRead::Text("Skill 'virt' has no supporting files.".into())
        );

        for bad in [
            "virt//a",
            "virt/a//b",
            "virt/.",
            "virt/./a",
            "virt/..",
            "virt/a/../b",
            r"virt/a\b",
        ] {
            assert!(
                scheme.resolve(&url(bad), &context).await.is_err(),
                "resolve should reject {bad}"
            );
            assert!(
                scheme.read(&url(bad), &context).await.is_err(),
                "read should reject {bad}"
            );
        }
    }
}
