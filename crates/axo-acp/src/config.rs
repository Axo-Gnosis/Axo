//! ACP session configuration snapshot (`model` and `thought_level` options).

use std::collections::HashMap;

use agent_client_protocol_schema::v1::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelectOption,
    SessionConfigSelectOptions,
};
use axo::DriverModel;
use axo_ai::ThinkingLevel;

use crate::adapter::AcpAdapter;

#[derive(Debug, Clone)]
pub(crate) struct ConfigSnapshot {
    pub(crate) model_config_id: String,
    pub(crate) thinking_config_id: String,
    pub(crate) has_model_option: bool,
    pub(crate) has_thinking_option: bool,
    pub(crate) config_options_seen: bool,
    pub(crate) available_models: Vec<DriverModel>,
    pub(crate) available_thinking: Vec<ThinkingLevel>,
    thinking_value_ids: HashMap<ThinkingLevel, String>,
    pub(crate) current_model: Option<DriverModel>,
    pub(crate) current_thinking: Option<ThinkingLevel>,
}

impl ConfigSnapshot {
    pub(crate) fn initial(adapter: &dyn AcpAdapter) -> Self {
        Self {
            model_config_id: adapter.model_config_id().to_owned(),
            thinking_config_id: adapter.thinking_config_id().to_owned(),
            has_model_option: false,
            has_thinking_option: false,
            config_options_seen: false,
            available_models: adapter.models(),
            available_thinking: Vec::new(),
            thinking_value_ids: HashMap::new(),
            current_model: None,
            current_thinking: None,
        }
    }

    pub(crate) fn apply_options(
        &mut self,
        adapter: &dyn AcpAdapter,
        options: &[SessionConfigOption],
    ) {
        self.config_options_seen = true;
        let known_models = adapter.models();

        // Parse thinking levels first so models discovered from config_options can inherit them.
        if let Some(thinking_opt) = find_config_option(
            options,
            adapter.thinking_config_id(),
            SessionConfigOptionCategory::ThoughtLevel,
        ) {
            self.thinking_config_id = thinking_opt.id.0.to_string();
            self.has_thinking_option = true;
            if let SessionConfigKind::Select(select) = &thinking_opt.kind {
                let mut levels = Vec::new();
                let mut value_ids = HashMap::new();
                for opt in flatten_select_options(&select.options) {
                    if let Some(level) = parse_thinking_level(opt.value.0.as_ref()) {
                        if !levels.contains(&level) {
                            levels.push(level);
                        }
                        value_ids
                            .entry(level)
                            .or_insert_with(|| opt.value.0.to_string());
                    }
                }
                self.available_thinking = levels;
                self.thinking_value_ids = value_ids;
                self.current_thinking = parse_thinking_level(select.current_value.0.as_ref());
            }
        } else {
            self.has_thinking_option = false;
            self.available_thinking.clear();
            self.thinking_value_ids.clear();
            self.current_thinking = None;
            if let Some(model) = &mut self.current_model {
                model.thinking_levels.clear();
            }
        }

        if let Some(model_opt) = find_config_option(
            options,
            adapter.model_config_id(),
            SessionConfigOptionCategory::Model,
        ) {
            self.model_config_id = model_opt.id.0.to_string();
            self.has_model_option = true;
            if let SessionConfigKind::Select(select) = &model_opt.kind {
                let current_id = select.current_value.0.as_ref();
                let mut models = Vec::new();
                for opt in flatten_select_options(&select.options) {
                    let id = opt.value.0.as_ref();
                    if !adapter.accepts_model(id) {
                        continue;
                    }
                    let base = known_models.iter().find(|m| m.id == id);
                    // ACP only reports `thought_level` for the active model; keep each other
                    // known model's own levels instead of overwriting them with the active one's.
                    let thinking_levels = if id == current_id {
                        if !self.available_thinking.is_empty() {
                            self.available_thinking.clone()
                        } else if self.config_options_seen && !self.has_thinking_option {
                            Vec::new()
                        } else {
                            base.map_or_else(Vec::new, |m| m.thinking_levels.clone())
                        }
                    } else if let Some(base) = base {
                        base.thinking_levels.clone()
                    } else if !self.available_thinking.is_empty() {
                        self.available_thinking.clone()
                    } else {
                        Vec::new()
                    };
                    models.push(DriverModel {
                        driver: adapter.id().to_owned(),
                        id: id.to_owned(),
                        name: if opt.name.is_empty() {
                            base.map_or_else(|| id.to_owned(), |m| m.name.clone())
                        } else {
                            opt.name.clone()
                        },
                        context_window: base.and_then(|m| m.context_window),
                        thinking_levels,
                    });
                }
                self.current_model =
                    models
                        .iter()
                        .find(|m| m.id == current_id)
                        .cloned()
                        .or_else(|| {
                            (!current_id.is_empty() && adapter.accepts_model(current_id)).then(
                                || DriverModel {
                                    driver: adapter.id().to_owned(),
                                    id: current_id.to_owned(),
                                    name: current_id.to_owned(),
                                    context_window: known_models
                                        .iter()
                                        .find(|m| m.id == current_id)
                                        .and_then(|m| m.context_window),
                                    thinking_levels: self.available_thinking.clone(),
                                },
                            )
                        });
                if !models.is_empty() {
                    self.available_models = models;
                }
            }
        } else {
            self.has_model_option = false;
        }
    }

    pub(crate) fn resolve_model(&self, adapter: &dyn AcpAdapter, model_id: &str) -> DriverModel {
        self.available_models
            .iter()
            .find(|m| m.id == model_id)
            .cloned()
            .or_else(|| adapter.models().into_iter().find(|m| m.id == model_id))
            .unwrap_or_else(|| DriverModel {
                driver: adapter.id().to_owned(),
                id: model_id.to_owned(),
                name: model_id.to_owned(),
                context_window: None,
                thinking_levels: self.available_thinking.clone(),
            })
    }

    pub(crate) fn thinking_wire_value(&self, level: ThinkingLevel) -> String {
        self.thinking_value_ids
            .get(&level)
            .cloned()
            .unwrap_or_else(|| level.as_str().to_owned())
    }

    pub(crate) fn clamp_thinking(&self, level: ThinkingLevel) -> ThinkingLevel {
        if let Some(model) = &self.current_model
            && !model.thinking_levels.is_empty()
        {
            return model.clamp_thinking(level);
        }
        if self.available_thinking.is_empty() || self.available_thinking.contains(&level) {
            return level;
        }
        let index = ThinkingLevel::ALL
            .iter()
            .position(|candidate| *candidate == level)
            .unwrap_or(0);
        ThinkingLevel::ALL[index..]
            .iter()
            .chain(ThinkingLevel::ALL[..index].iter().rev())
            .copied()
            .find(|candidate| self.available_thinking.contains(candidate))
            .unwrap_or(self.available_thinking[0])
    }
}

fn find_config_option<'a>(
    options: &'a [SessionConfigOption],
    preferred_id: &str,
    category: SessionConfigOptionCategory,
) -> Option<&'a SessionConfigOption> {
    options
        .iter()
        .find(|opt| opt.id.0.as_ref() == preferred_id)
        .or_else(|| {
            options
                .iter()
                .find(|opt| opt.category.as_ref() == Some(&category))
        })
}

fn flatten_select_options(options: &SessionConfigSelectOptions) -> Vec<&SessionConfigSelectOption> {
    match options {
        SessionConfigSelectOptions::Ungrouped(list) => list.iter().collect(),
        SessionConfigSelectOptions::Grouped(groups) => {
            groups.iter().flat_map(|g| g.options.iter()).collect()
        }
        _ => Vec::new(),
    }
}

fn parse_thinking_level(raw: &str) -> Option<ThinkingLevel> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "off" | "none" | "disabled" | "0" => Some(ThinkingLevel::Off),
        "minimal" | "min" => Some(ThinkingLevel::Minimal),
        "low" => Some(ThinkingLevel::Low),
        "medium" | "med" | "default" => Some(ThinkingLevel::Medium),
        "high" => Some(ThinkingLevel::High),
        "xhigh" | "very_high" | "extra_high" => Some(ThinkingLevel::XHigh),
        "max" => Some(ThinkingLevel::Max),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use agent_client_protocol_schema::v1::SessionConfigSelect;
    use async_trait::async_trait;
    use axo::DriverInitContext;

    use super::*;
    use crate::{AcpLaunchSpec, AcpMcpEndpoint};

    struct TestAdapter {
        models: Vec<DriverModel>,
    }

    #[async_trait]
    impl AcpAdapter for TestAdapter {
        fn id(&self) -> &str {
            "test"
        }

        fn display_name(&self) -> &str {
            "Test"
        }

        fn models(&self) -> Vec<DriverModel> {
            self.models.clone()
        }

        fn accepts_model(&self, model_id: &str) -> bool {
            !model_id.contains("orchestrator")
        }

        async fn prepare_launch(
            &self,
            _cx: &DriverInitContext,
            _mcp: &AcpMcpEndpoint,
            _hook_env: &BTreeMap<String, String>,
        ) -> Result<AcpLaunchSpec, axo::Error> {
            Ok(AcpLaunchSpec {
                program: PathBuf::from("true"),
                args: Vec::new(),
                env: BTreeMap::new(),
                cwd: PathBuf::from("."),
                session_cwd: None,
            })
        }
    }

    #[test]
    fn apply_options_filters_blocked_models_and_preserves_other_model_thinking() {
        let adapter = TestAdapter {
            models: vec![
                DriverModel {
                    driver: "test".into(),
                    id: "neon".into(),
                    name: "Neon".into(),
                    context_window: Some(1_000_000),
                    thinking_levels: vec![ThinkingLevel::Low, ThinkingLevel::High],
                },
                DriverModel {
                    driver: "test".into(),
                    id: "claude".into(),
                    name: "Claude".into(),
                    context_window: None,
                    thinking_levels: vec![
                        ThinkingLevel::Low,
                        ThinkingLevel::Medium,
                        ThinkingLevel::High,
                    ],
                },
            ],
        };
        let mut snap = ConfigSnapshot::initial(&adapter);
        let options = vec![
            SessionConfigOption::new(
                "model",
                "Model",
                SessionConfigKind::Select(SessionConfigSelect::new(
                    "neon",
                    SessionConfigSelectOptions::Ungrouped(vec![
                        SessionConfigSelectOption::new("neon", "Neon"),
                        SessionConfigSelectOption::new("claude", "Claude"),
                        SessionConfigSelectOption::new("orchestrator-neon", "Orchestrator"),
                    ]),
                )),
            )
            .category(SessionConfigOptionCategory::Model),
            SessionConfigOption::new(
                "thought_level",
                "Thinking Level",
                SessionConfigKind::Select(SessionConfigSelect::new(
                    "high",
                    SessionConfigSelectOptions::Ungrouped(vec![
                        SessionConfigSelectOption::new("low", "Low"),
                        SessionConfigSelectOption::new("medium", "Medium"),
                        SessionConfigSelectOption::new("high", "High"),
                        SessionConfigSelectOption::new("xhigh", "Extra"),
                    ]),
                )),
            )
            .category(SessionConfigOptionCategory::ThoughtLevel),
        ];

        snap.apply_options(&adapter, &options);

        let ids: Vec<&str> = snap
            .available_models
            .iter()
            .map(|m| m.id.as_str())
            .collect();
        assert_eq!(ids, vec!["neon", "claude"]);
        assert_eq!(
            snap.available_models[0].thinking_levels,
            vec![
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
                ThinkingLevel::XHigh,
            ]
        );
        assert_eq!(
            snap.available_models[1].thinking_levels,
            vec![
                ThinkingLevel::Low,
                ThinkingLevel::Medium,
                ThinkingLevel::High,
            ]
        );
    }
}
