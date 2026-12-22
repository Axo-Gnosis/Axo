//! `agy` model catalog: live discovery via `agy models`, orchestrator filtering, and the
//! offline fallback list.

use std::path::Path;
use std::time::Duration;

use axo::{DriverModel, EnvMap, ProcessSupervisor};
use axo_ai::ThinkingLevel;

use crate::agy::DRIVER_ID;
use crate::command::{self, Capture};
use crate::error::Error;

const MODELS_TIMEOUT: Duration = Duration::from_secs(20);
const MODELS_ARGS: &[&str] = &["models"];
const GEMINI_CONTEXT_WINDOW: u64 = 1_048_576;

/// Orchestrator models expect `agy`'s built-in tools that `axo-agy` blocks, so exclude them
/// from both catalog discovery and ACP session options.
pub(crate) fn is_blocked_model(id: &str) -> bool {
    id.split('-')
        .any(|segment| segment.eq_ignore_ascii_case("orchestrator"))
}

/// Offline fallback catalog used before `agy models` has run (or when the binary is absent).
pub(crate) fn builtin_models() -> Vec<DriverModel> {
    let low_to_xhigh = vec![
        ThinkingLevel::Low,
        ThinkingLevel::Medium,
        ThinkingLevel::High,
        ThinkingLevel::XHigh,
    ];
    let low_to_high = vec![
        ThinkingLevel::Low,
        ThinkingLevel::Medium,
        ThinkingLevel::High,
    ];

    vec![
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-4-neon".into(),
            name: "Gemini Neon".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: low_to_xhigh.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-4-carbon".into(),
            name: "Gemini Carbon".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: low_to_high.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-helium".into(),
            name: "Gemini Helium".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: low_to_xhigh.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "gemini-4-hydrogen".into(),
            name: "Gemini Hydrogen".into(),
            context_window: Some(GEMINI_CONTEXT_WINDOW),
            thinking_levels: low_to_xhigh,
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "claude-opus-5-5".into(),
            name: "Claude Opus 5.5".into(),
            context_window: None,
            thinking_levels: low_to_high.clone(),
        },
        DriverModel {
            driver: DRIVER_ID.into(),
            id: "claude-sonnet-5-5".into(),
            name: "Claude Sonnet 5.5".into(),
            context_window: None,
            thinking_levels: low_to_high,
        },
    ]
}

/// Fetches the live model catalog from `agy models`.
pub(crate) async fn fetch_models(
    binary: &Path,
    supervisor: &ProcessSupervisor,
    env: &EnvMap,
) -> Result<Vec<DriverModel>, Error> {
    let output = command::run(
        binary,
        MODELS_ARGS,
        supervisor,
        env,
        MODELS_TIMEOUT,
        Capture::All,
    )
    .await?;
    if !output.status.success() {
        return Err(command::failure(
            binary,
            MODELS_ARGS,
            output.status,
            &output.stdout,
            &output.stderr,
        ));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let models = parse_models_output(&stdout);
    if models.is_empty() {
        return Err(Error::CommandFailed(
            "agy models returned no supported models".into(),
        ));
    }
    Ok(models)
}

/// Parses `agy models` stdout (`<id>\t<display name>` per line) into grouped [`DriverModel`]s,
/// dropping blocked models and sorting each model's thinking levels in canonical order.
pub(crate) fn parse_models_output(stdout: &str) -> Vec<DriverModel> {
    let mut models: Vec<DriverModel> = Vec::new();

    for raw_line in stdout.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let (raw_id, raw_name) = match line.split_once('\t') {
            Some((id, name)) => (id.trim(), name.trim()),
            None => (line, ""),
        };
        if raw_id.is_empty() {
            continue;
        }

        let (base_id, effort) = split_model_effort(raw_id);
        if base_id.is_empty() || is_blocked_model(base_id) {
            continue;
        }

        let clean_name = if raw_name.is_empty() {
            base_id.to_owned()
        } else if effort.is_some() {
            strip_effort_label(raw_name).to_owned()
        } else {
            raw_name.to_owned()
        };

        if let Some(existing) = models.iter_mut().find(|m| m.id == base_id) {
            if let Some(level) = effort
                && !existing.thinking_levels.contains(&level)
            {
                existing.thinking_levels.push(level);
            }
        } else {
            models.push(DriverModel {
                driver: DRIVER_ID.into(),
                id: base_id.to_owned(),
                name: clean_name,
                context_window: known_context_window(base_id),
                thinking_levels: effort.into_iter().collect(),
            });
        }
    }

    for model in &mut models {
        model.thinking_levels.sort_by_key(|level| {
            ThinkingLevel::ALL
                .iter()
                .position(|candidate| candidate == level)
                .unwrap_or(usize::MAX)
        });
    }

    models
}

fn known_context_window(model_id: &str) -> Option<u64> {
    model_id
        .starts_with("gemini-")
        .then_some(GEMINI_CONTEXT_WINDOW)
}

fn split_model_effort(raw_id: &str) -> (&str, Option<ThinkingLevel>) {
    let Some((base, suffix)) = raw_id.rsplit_once('-') else {
        return (raw_id, None);
    };
    if base.is_empty() {
        return (raw_id, None);
    }
    match parse_effort_token(suffix) {
        Some(level) => (base, Some(level)),
        None => (raw_id, None),
    }
}

fn parse_effort_token(raw: &str) -> Option<ThinkingLevel> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "off" | "none" => Some(ThinkingLevel::Off),
        "minimal" | "min" => Some(ThinkingLevel::Minimal),
        "low" => Some(ThinkingLevel::Low),
        "medium" | "med" => Some(ThinkingLevel::Medium),
        "high" => Some(ThinkingLevel::High),
        "xhigh" | "extra" | "extra_high" | "extra high" | "very_high" => Some(ThinkingLevel::XHigh),
        "max" => Some(ThinkingLevel::Max),
        _ => None,
    }
}

fn strip_effort_label(name: &str) -> &str {
    let Some(without_close) = name.strip_suffix(')') else {
        return name;
    };
    let Some((prefix, label)) = without_close.rsplit_once(" (") else {
        return name;
    };
    if !prefix.is_empty() && parse_effort_token(label).is_some() {
        prefix.trim_end()
    } else {
        name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_models_groups_sorts_and_blocks_orchestrators() {
        let sample = "\
gemini-4-neon-high\tGemini Neon (High)
gemini-4-neon-xhigh\tGemini Neon (XHigh)
gemini-4-neon-medium\tGemini Neon (Medium)
gemini-4-neon-low\tGemini Neon (Low)
gemini-4-carbon-medium\tGemini Carbon (Medium)
gemini-4-carbon-high\tGemini Carbon (High)
gemini-4-carbon-low\tGemini Carbon (Low)
gemini-helium-high\tGemini Helium (High)
gemini-helium-xhigh\tGemini Helium (XHigh)
gemini-helium-medium\tGemini Helium (Medium)
gemini-helium-low\tGemini Helium (Low)
gemini-pro-orchestrator-neon\tOrchestrator (Neon)
gemini-pro-orchestrator\tOrchestrator (Carbon)
claude-opus-5-5-low\tClaude Opus 5.5 (Low)
claude-opus-5-5-medium\tClaude Opus 5.5 (Medium)
claude-opus-5-5-high\tClaude Opus 5.5 (High)
";
        let models = parse_models_output(sample);
        let ids: Vec<&str> = models.iter().map(|m| m.id.as_str()).collect();
        assert_eq!(
            ids,
            vec![
                "gemini-4-neon",
                "gemini-4-carbon",
                "gemini-helium",
                "claude-opus-5-5",
            ]
        );

        assert_eq!(models[0].name, "Gemini Neon");
        assert_eq!(models[0].context_window, Some(GEMINI_CONTEXT_WINDOW));
        assert_eq!(
            models[0].thinking_levels,
            vec![
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
                ThinkingLevel::XHigh,
            ]
        );

        assert_eq!(models[1].name, "Gemini Carbon");
        assert_eq!(
            models[1].thinking_levels,
            vec![
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
            ]
        );

        assert_eq!(models[2].name, "Gemini Helium");
        assert_eq!(
            models[2].thinking_levels,
            vec![
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
                ThinkingLevel::XHigh,
            ]
        );

        assert_eq!(models[3].name, "Claude Opus 5.5");
        assert_eq!(models[3].context_window, None);
        assert_eq!(
            models[3].thinking_levels,
            vec![
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
            ]
        );
    }

    #[test]
    fn strip_effort_label_preserves_non_effort_parentheticals() {
        assert_eq!(strip_effort_label("Gemini Neon (XHigh)"), "Gemini Neon");
        assert_eq!(
            strip_effort_label("Gemini Preview (Beta)"),
            "Gemini Preview (Beta)"
        );
    }

    #[test]
    fn builtin_models_excludes_orchestrators() {
        let models = builtin_models();
        assert!(!models.is_empty());
        assert!(models.iter().all(|m| !is_blocked_model(&m.id)));
    }
}
