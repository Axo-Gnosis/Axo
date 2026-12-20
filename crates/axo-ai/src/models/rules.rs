//! How models.dev v2 rows become [`Model`]s. Every per-model difference
//! comes from feed data; never add a rule keyed on a model id or name. A model that needs
//! different metadata is fixed in the mapping below, by a host `models.jsonc` override, or
//! upstream in models.dev.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;

use crate::auth::resolve::resolve_config_value;
use crate::model::{
    ApiKind, Compat, Cost, CostTier, InputKind, Model, ThinkingLevelMap, tier_wire,
    valid_tier_multiplier,
};
use crate::types::{ServiceTier, ThinkingLevel};

use super::catalog::{DevApi, DevCost, DevModel, DevOverride, DevProvider};

/// One catalog fetch, mapped: what a rebuild needs from the feed without keeping the feed.
pub(crate) struct CatalogModels {
    /// Every row axo can serve, in feed order.
    pub models: Arc<[Arc<Model>]>,
    /// Each provider that contributed a model.
    pub providers: HashMap<String, CatalogProvider>,
}

/// What the catalog says about a provider beside its models.
pub(crate) struct CatalogProvider {
    /// API-key environment variables; may be empty.
    pub env: Vec<String>,
    /// Display name, when the catalog has one.
    pub name: Option<String>,
}

/// Maps every catalog row axo can serve.
pub(super) fn map_catalog<'a>(
    catalog: impl Iterator<Item = (String, DevProvider<'a>)>,
) -> CatalogModels {
    let mut models = Vec::new();
    let mut providers = HashMap::new();
    let today = jiff::Timestamp::now().strftime("%Y-%m-%d").to_string();

    for (provider_id, provider) in catalog {
        let before = models.len();
        for (model_id, raw) in provider.models {
            let dev = match serde_json::from_str::<DevModel>(raw.get()) {
                Ok(dev) => dev,
                Err(error) => {
                    tracing::debug!(
                        "skipping malformed models.dev model {provider_id}/{model_id}: {error}"
                    );
                    continue;
                }
            };
            if let Some(model) = catalog_model(&provider_id, &model_id, dev, &today) {
                models.push(Arc::new(model));
            }
        }
        if models.len() > before {
            providers.insert(
                provider_id,
                CatalogProvider {
                    env: provider.env,
                    name: provider.name,
                },
            );
        }
    }
    CatalogModels {
        models: models.into(),
        providers,
    }
}

/// Without extended context, stop at the lowest context price tier's threshold.
pub(crate) fn cap_at_price_tier(model: &mut Arc<Model>) {
    if let Some(threshold) = model
        .cost
        .as_ref()
        .and_then(|cost| cost.tiers.iter().map(|tier| tier.input_tokens_above).min())
        && threshold < model.context_window
    {
        Arc::make_mut(model).context_window = threshold;
    }
}

/// `api` keys axo serves, in the order tried when the recommended entry is not servable:
/// a model's native wire before the OpenAI-compatible shim.
const WIRES: [(&str, ApiKind); 4] = [
    ("messages", ApiKind::AnthropicMessages),
    ("generate-content", ApiKind::GoogleGenerativeAi),
    ("responses", ApiKind::OpenAiResponses),
    ("chat-completions", ApiKind::OpenAiCompletions),
];

/// SDK packages whose entries are not the wire their key names, or need auth axo lacks.
const UNSERVED_SDKS: [&str; 7] = [
    // GitLab API paths, not OpenAI/Anthropic ones.
    "gitlab-ai-provider",
    // IBM watsonx paths and IAM tokens.
    "watsonx-ai-provider",
    // SAP AI Core deployment URLs and OAuth.
    "@jerome-benoit/sap-ai-provider-v2",
    // Google Cloud credentials, not an API key.
    "@ai-sdk/google-vertex",
    // rawPredict URLs and Google Cloud credentials.
    "@ai-sdk/google-vertex/anthropic",
    // An `api-key` header, not a bearer key.
    "@ai-sdk/azure",
    // AWS credentials.
    "@ai-sdk/amazon-bedrock/mantle",
];

/// The entry to serve a row through: the recommended one when axo serves it, else the
/// first servable one in `WIRES` order. Returns the wire, the entry and its resolved URL.
fn served_entry<'a>(
    provider_id: &str,
    model_id: &str,
    dev: &'a DevModel,
) -> Option<(ApiKind, &'a DevApi, String)> {
    let servable = |key: &str| {
        let &(_, api) = WIRES.iter().find(|(wire, _)| *wire == key)?;
        let entry = dev.api.get(key)?;
        if entry
            .sdk
            .aisdk
            .as_deref()
            .is_some_and(|sdk| UNSERVED_SDKS.contains(&sdk))
        {
            return None;
        }
        let raw_url = entry.base_url.as_deref()?;
        // Some rows template the host from the environment, e.g. `https://${AZURE_RESOURCE_NAME}…`.
        let url = if raw_url.contains('$') || raw_url.starts_with('!') {
            match resolve_config_value(raw_url) {
                Ok(url) => url,
                Err(error) => {
                    tracing::debug!(
                        "skipping models.dev entry {provider_id}/{model_id} ({key}): {error}"
                    );
                    return None;
                }
            }
        } else {
            raw_url.to_owned()
        };
        Some((api, entry, url))
    };
    dev.recommended_api
        .as_deref()
        .and_then(servable)
        .or_else(|| WIRES.iter().find_map(|(key, _)| servable(key)))
}

/// The model one catalog row describes, or `None` when it is not a tool-calling chat model
/// with an entry on a wire axo serves at a resolvable URL.
fn catalog_model(provider_id: &str, model_id: &str, dev: DevModel, today: &str) -> Option<Model> {
    if dev.kind.as_deref() != Some("chat") || !dev.capabilities.tools.supported {
        return None;
    }
    let (api, entry, url) = served_entry(provider_id, model_id, &dev)?;
    let url = url.trim_end_matches('/');
    // `@ai-sdk/anthropic` URLs include `/v1`; the Anthropic adapter appends `/v1/messages`.
    let url = match api {
        ApiKind::AnthropicMessages => url.strip_suffix("/v1").unwrap_or(url),
        _ => url,
    };

    let reasoning = &dev.capabilities.reasoning;
    let mut compat = Compat::default();
    // First-party Responses takes developer items mid-conversation (A27 evidence is OpenAI
    // only), and serves WebSocket mode on the same endpoint (OpenAI's WebSocket mode guide).
    if api == ApiKind::OpenAiResponses && provider_id == "openai" {
        compat.supports_mid_convo_system_messages = Some(true);
        compat.websocket = Some(true);
    }
    let thinking_level_map = match api {
        ApiKind::AnthropicMessages => {
            messages_compat(&dev, entry, &mut compat);
            // Adaptive thinking takes an effort; budget thinking keeps the default levels.
            let adaptive = !reasoning.effort.is_empty() && reasoning.budget.is_none();
            adaptive.then(|| {
                compat.force_adaptive_thinking = Some(true);
                thinking_map(&reasoning.effort, reasoning.toggle)
            })
        }
        // A budget that cannot reach 0 cannot turn thinking off.
        ApiKind::GoogleGenerativeAi
            if reasoning.effort.is_empty()
                && !reasoning.toggle
                && reasoning
                    .budget
                    .as_ref()
                    .and_then(|budget| budget["min"].as_f64())
                    .is_some_and(|min| min > 0.0) =>
        {
            Some(ThinkingLevelMap::from([(ThinkingLevel::Off, None)]))
        }
        _ => (!reasoning.effort.is_empty()).then(|| {
            thinking_map(
                &reasoning.effort,
                reasoning.toggle || reasoning.budget.is_some(),
            )
        }),
    };
    let image = dev
        .modalities
        .input
        .iter()
        .any(|kind| kind == "image" || kind.starts_with("image/"));
    let limit = &dev.limit;
    Some(Model {
        prompt_cache: None,
        tool_changes: None,
        rank: None,
        label: None,
        id: model_id.to_owned(),
        name: dev
            .name
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| model_id.to_owned()),
        api,
        provider: provider_id.to_owned(),
        provider_options: None,
        base_url: url.to_owned(),
        reasoning: reasoning.supported,
        thinking_level_map,
        input: if image {
            vec![InputKind::Text, InputKind::Image]
        } else {
            vec![InputKind::Text]
        },
        cost: catalog_cost(&dev.cost),
        service_tiers: catalog_tiers(&dev.cost, api, today),
        context_window: limit
            .context
            .filter(|&context| context > 0)
            .map(|context| {
                limit
                    .input
                    .filter(|&input| input > 0)
                    .map_or(context, |input| context.min(input))
            })
            .unwrap_or(4096),
        max_tokens: limit.output.filter(|&output| output > 0).unwrap_or(4096),
        compat,
    })
}

/// Anthropic Messages request-shape flags; an `api` entry's capability wins over the row's.
fn messages_compat(dev: &DevModel, entry: &DevApi, compat: &mut Compat) {
    let model = &dev.capabilities;
    if model.temperature == Some(false) {
        compat.supports_temperature = Some(false);
    }
    if entry.capabilities.system_updates.or(model.system_updates) == Some(true) {
        compat.supports_mid_convo_system_messages = Some(true);
    }
    if entry.capabilities.effort_updates.or(model.effort_updates) == Some(true) {
        compat.supports_mid_convo_effort = Some(true);
    }
    let updates = &entry.capabilities.tools.updates;
    if ["add", "remove", "replace"]
        .iter()
        .all(|kind| updates.iter().any(|update| update == kind))
    {
        compat.supports_mid_convo_tool_changes = Some(true);
    }
}

/// Thinking levels from a list of reasoning efforts: each named level maps to itself and
/// the rest are unsupported. Off maps to `"none"` when listed; otherwise it stays unmapped
/// (the provider's way to disable thinking) when `off` says the model can turn thinking
/// off, and is unsupported when it cannot. Unknown effort strings are ignored.
fn thinking_map(efforts: &[impl AsRef<str>], off: bool) -> ThinkingLevelMap {
    let listed = |name: &str| efforts.iter().any(|effort| effort.as_ref() == name);
    let mut map: ThinkingLevelMap = ThinkingLevel::ALL[1..]
        .iter()
        .map(|&level| {
            let name = level.as_str();
            (level, listed(name).then(|| name.to_owned()))
        })
        .collect();
    if listed("none") {
        map.insert(ThinkingLevel::Off, Some("none".to_owned()));
    } else if !off {
        map.insert(ThinkingLevel::Off, None);
    }
    map
}

/// Base prices plus context-size tiers. Returns `None` when the feed omits both input and
/// output prices. Tier rates the feed omits keep the base price. Service-tier overrides are
/// ignored here and read by [`catalog_tiers`].
fn catalog_cost(cost: &DevCost) -> Option<Cost> {
    let (input, output) = (&cost.text.input, &cost.text.output);
    if input.price.is_none() && output.price.is_none() {
        return None;
    }
    let base = CostTier {
        input_tokens_above: 0,
        input: input.price.unwrap_or(0.0),
        output: output.price.unwrap_or(0.0),
        cache_read: input.cache.read.unwrap_or(0.0),
        cache_write: cache_write(input.cache.write.as_ref()).unwrap_or(0.0),
    };
    let mut tiers: BTreeMap<u64, CostTier> = BTreeMap::new();
    for (rate, is_input) in [(input, true), (output, false)] {
        for raw in &rate.overrides {
            let Ok(entry) = DevOverride::deserialize(raw) else {
                continue;
            };
            let Some(threshold) = context_threshold(&entry.when) else {
                continue;
            };
            let tier = tiers.entry(threshold).or_insert_with(|| CostTier {
                input_tokens_above: threshold,
                ..base.clone()
            });
            if !is_input {
                tier.output = entry.price.unwrap_or(tier.output);
                continue;
            }
            tier.input = entry.price.unwrap_or(tier.input);
            tier.cache_read = entry.cache.read.unwrap_or(tier.cache_read);
            tier.cache_write = cache_write(entry.cache.write.as_ref()).unwrap_or(tier.cache_write);
        }
    }
    Some(Cost {
        input: base.input,
        output: base.output,
        cache_read: base.cache_read,
        cache_write: base.cache_write,
        tiers: tiers.into_values().collect(),
    })
}

/// The tier a catalog `service_tier` name means on `api`, when axo knows its wire form.
fn tier_named(api: ApiKind, name: &str) -> Option<ServiceTier> {
    ServiceTier::ALL
        .into_iter()
        .find(|&tier| tier_wire(api, tier) == Some(name))
}

/// Tier multipliers from `cost.multipliers`, else derived from per-tier input prices.
fn catalog_tiers(cost: &DevCost, api: ApiKind, today: &str) -> BTreeMap<ServiceTier, f64> {
    let tier_for = |when: &Value, allow_date: bool| {
        let when = when.as_object()?;
        let tier = when.get("service_tier")?.as_object()?;
        if tier.len() != 1 {
            return None;
        }
        let tier = tier_named(api, tier.get("equals")?.as_str()?)?;
        match when.len() {
            1 => Some(tier),
            2 if allow_date => {
                let date = when
                    .get("date")?
                    .as_object()
                    .filter(|date| date.len() == 1)?;
                let (op, value) = date.iter().next()?;
                let value = value.as_str()?;
                if value.len() != 10 || value.parse::<jiff::civil::Date>().is_err() {
                    return None;
                }
                match op.as_str() {
                    "lt" if today < value => Some(tier),
                    "gte" if today >= value => Some(tier),
                    _ => None,
                }
            }
            _ => None,
        }
    };
    let mut tiers = BTreeMap::new();
    for entry in &cost.multipliers {
        if let Some(tier) = tier_for(&entry["when"], true)
            && let Some(factor) = entry["factor"]
                .as_f64()
                .or_else(|| entry["factor"]["text"].as_f64())
            && valid_tier_multiplier(factor)
        {
            tiers.entry(tier).or_insert(factor);
        }
    }
    let input = &cost.text.input;
    if let Some(base) = input.price.filter(|&price| price > 0.0) {
        for entry in &input.overrides {
            if let Some(tier) = tier_for(&entry["when"], false)
                && let Some(price) = entry["price"].as_f64()
            {
                // ponytail: input-price ratio stands in for the whole table; store per-tier rates if cost display for these gateways matters
                let factor = price / base;
                if valid_tier_multiplier(factor) {
                    tiers.entry(tier).or_insert(factor);
                }
            }
        }
    }
    tiers
}

/// A cache-write price: a number, or an object keyed by TTL where the 5-minute price wins
/// and otherwise the first listed one.
fn cache_write(write: Option<&Value>) -> Option<f64> {
    match write? {
        Value::Object(by_ttl) => by_ttl
            .get("5m")
            .or_else(|| by_ttl.values().next())?
            .as_f64(),
        price => price.as_f64(),
    }
}

/// The input size above which an override applies, when its only condition is
/// `{"context": {"gt": N}}` or `{"context": {"gte": N}}`.
fn context_threshold(when: &Value) -> Option<u64> {
    let when = when.as_object().filter(|when| when.len() == 1)?;
    let context = when
        .get("context")?
        .as_object()
        .filter(|context| context.len() == 1)?;
    match context.get("gt") {
        Some(above) => above.as_u64(),
        None => Some(context.get("gte")?.as_u64()?.saturating_sub(1)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_tiers_read_multipliers_and_price_lists() {
        use serde_json::json;

        let today = "2026-11-22";
        let chat = ApiKind::OpenAiCompletions;
        let messages = ApiKind::AnthropicMessages;
        let cost = |value| serde_json::from_value::<DevCost>(value).unwrap();
        let priority = cost(json!({"multipliers": [
            {"when": {"service_tier": {"equals": "priority"}}, "factor": {"text": 2}},
            {"when": {"service_tier": {"equals": "flex"}, "region": {"equals": "us"}}, "factor": 4}
        ]}));
        assert_eq!(
            catalog_tiers(&priority, chat, today),
            BTreeMap::from([(ServiceTier::Fast, 2.0)])
        );

        let dated = cost(json!({"multipliers": [
            {"when": {"service_tier": {"equals": "ultrafast"}, "date": {"lt": "2027-03-01"}}, "factor": 3},
            {"when": {"service_tier": {"equals": "ultrafast"}, "date": {"gte": "2027-03-01"}}, "factor": 6}
        ]}));
        for (day, factor) in [(today, 3.0), ("2027-03-01", 6.0)] {
            assert_eq!(
                catalog_tiers(&dated, chat, day),
                BTreeMap::from([(ServiceTier::Ultrafast, factor)])
            );
        }

        let fast = cost(json!({"multipliers": [
            {"when": {"service_tier": {"equals": "fast"}}, "factor": 2}
        ]}));
        assert_eq!(
            catalog_tiers(&fast, messages, today),
            BTreeMap::from([(ServiceTier::Fast, 2.0)])
        );
        assert!(catalog_tiers(&fast, chat, today).is_empty());

        let prices = cost(json!({"text": {"input": {"price": 4, "overrides": [
            {"when": {"service_tier": {"equals": "priority"}}, "price": 10}
        ]}}}));
        assert_eq!(
            catalog_tiers(&prices, chat, today),
            BTreeMap::from([(ServiceTier::Fast, 2.5)])
        );

        for (price, base) in [(0.0, 4.0), (-1.0, 4.0), (1e308, 1e-308)] {
            let prices = cost(json!({"text": {"input": {"price": base, "overrides": [
                {"when": {"service_tier": {"equals": "priority"}}, "price": price}
            ]}}}));
            assert!(catalog_tiers(&prices, chat, today).is_empty());
        }
        let recovered = cost(json!({"text": {"input": {"price": 4, "overrides": [
            {"when": {"service_tier": {"equals": "priority"}}, "price": 0},
            {"when": {"service_tier": {"equals": "priority"}}, "price": 10}
        ]}}}));
        assert_eq!(
            catalog_tiers(&recovered, chat, today),
            BTreeMap::from([(ServiceTier::Fast, 2.5)])
        );
    }

    #[test]
    fn catalog_entry_choice() {
        use serde_json::json;

        let entry = |url: &str, sdk: &str| json!({"base_url": url, "sdk": {"aisdk": sdk}});
        let cases = [
            (
                "recommended servable",
                json!({"recommended_api": "messages", "api": {
                    "messages": entry("https://a.example/v1", "@ai-sdk/anthropic"),
                    "chat-completions": entry("https://c.example", "@ai-sdk/openai-compatible"),
                }}),
                Some((ApiKind::AnthropicMessages, "https://a.example")),
            ),
            (
                "other SDK on a served wire",
                json!({"recommended_api": "chat-completions", "api": {
                    "chat-completions": entry("https://o.example/api/v1", "@openrouter/ai-sdk-provider"),
                }}),
                Some((ApiKind::OpenAiCompletions, "https://o.example/api/v1")),
            ),
            (
                "unserved recommendation falls back",
                json!({"recommended_api": "converse", "api": {
                    "converse": entry("https://b.example", "@ai-sdk/amazon-bedrock"),
                    "messages": entry("https://m.example", "@ai-sdk/anthropic"),
                }}),
                Some((ApiKind::AnthropicMessages, "https://m.example")),
            ),
            (
                "denied SDK only",
                json!({"recommended_api": "chat-completions", "api": {
                    "chat-completions": entry("https://g.example", "gitlab-ai-provider"),
                }}),
                None,
            ),
            (
                "native wire first",
                json!({"recommended_api": "unknown", "api": {
                    "chat-completions": entry("https://c.example", "@ai-sdk/openai-compatible"),
                    "messages": entry("https://m.example", "@ai-sdk/anthropic"),
                }}),
                Some((ApiKind::AnthropicMessages, "https://m.example")),
            ),
        ];
        for (name, mut row, expected) in cases {
            row["type"] = json!("chat");
            row["capabilities"] = json!({"tools": {"supported": true}});
            let dev = DevModel::deserialize(&row).unwrap();
            let model = catalog_model("p", "m", dev, "2026-11-24");
            assert_eq!(
                model.map(|model| (model.api, model.base_url)),
                expected.map(|(api, url)| (api, url.to_owned())),
                "{name}"
            );
        }
    }

    #[test]
    fn catalog_command_endpoints_are_skipped() {
        for base_url in ["!${X}", "!echo https://example.invalid"] {
            let catalog = serde_json::to_vec(&serde_json::json!({
                "command-provider": {
                    "models": {"model": {
                        "type": "chat",
                        "capabilities": {"tools": {"supported": true}},
                        "recommended_api": "chat-completions",
                        "api": {"chat-completions": {
                            "base_url": base_url,
                            "sdk": {"aisdk": "@ai-sdk/openai-compatible"}
                        }}
                    }}
                }
            }))
            .unwrap();
            let mapped = crate::models::catalog::parse(&catalog).unwrap();
            assert!(
                mapped
                    .models
                    .iter()
                    .all(|model| model.provider != "command-provider")
            );
            assert!(!mapped.providers.contains_key("command-provider"));
        }
    }
}
