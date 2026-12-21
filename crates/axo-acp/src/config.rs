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
                let mut models = Vec::new();
                for opt in flatten_select_options(&select.options) {
                    let id = opt.value.0.as_ref();
                    let base = known_models.iter().find(|m| m.id == id);
                    let thinking_levels = if !self.available_thinking.is_empty() {
                        self.available_thinking.clone()
                    } else if self.config_options_seen && !self.has_thinking_option {
                        Vec::new()
                    } else if let Some(base) = base {
                        base.thinking_levels.clone()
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
                let current_id = select.current_value.0.as_ref();
                self.current_model =
                    models
                        .iter()
                        .find(|m| m.id == current_id)
                        .cloned()
                        .or_else(|| {
                            (!current_id.is_empty()).then(|| DriverModel {
                                driver: adapter.id().to_owned(),
                                id: current_id.to_owned(),
                                name: current_id.to_owned(),
                                context_window: known_models
                                    .iter()
                                    .find(|m| m.id == current_id)
                                    .and_then(|m| m.context_window),
                                thinking_levels: self.available_thinking.clone(),
                            })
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
