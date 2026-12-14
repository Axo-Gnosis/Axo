//! Response cost from usage and model prices. Port of pi `models.ts` `calculateCost` and
//! `utils/openrouter-cost.ts`.

use serde_json::Value;

use crate::model::Model;
use crate::types::{AssistantMessage, UsageCost};

/// OpenRouter by provider id, which survives base URL overrides, or by the host of the
/// URL the request goes to (`StreamOptions::base_url`), which covers regional endpoints.
pub(crate) fn is_open_router(provider: &str, base_url: &str) -> bool {
    provider == "openrouter" || base_url.contains("openrouter.ai")
}

/// The amount OpenRouter billed for one response, when its usage carries complete, valid
/// accounting: the charged `cost`, plus the upstream cost when the user's own provider key
/// was used.
pub(crate) fn openrouter_billed_total(usage: &Value) -> Option<f64> {
    let valid = |value: &Value| {
        value
            .as_f64()
            .filter(|cost| cost.is_finite() && *cost >= 0.0)
    };
    let cost = valid(&usage["cost"])?;
    match usage["is_byok"].as_bool()? {
        false => Some(cost),
        true => {
            let details = usage["cost_details"].as_object()?;
            let upstream = match details.get("upstream_inference_cost") {
                Some(Value::Null) => {
                    valid(details.get("upstream_inference_prompt_cost")?)?
                        + valid(details.get("upstream_inference_completions_cost")?)?
                }
                Some(upstream) => valid(upstream)?,
                None => return None,
            };
            Some(cost + upstream)
        }
    }
}

/// Replace the catalog total of an OpenRouter response (`open_router`, from
/// [`is_open_router`]) with the billed one. An unpriced model gets the billed total alone.
pub(crate) fn apply_billed_total(open_router: bool, message: &mut AssistantMessage, usage: &Value) {
    if open_router && let Some(total) = openrouter_billed_total(usage) {
        let cost = message.usage.cost.get_or_insert_default();
        cost.total = total;
        cost.total_from_provider = true;
    }
}

/// Compute `usage.cost` from the model's prices, or clear it when pricing is unknown.
///
/// The highest pricing tier whose input threshold the request exceeds applies to the
/// whole request. 1h cache writes cost twice the base input price (Anthropic). The
/// message's recorded service tier scales every component. A total the provider billed
/// is kept; only the components are refreshed.
pub(crate) fn calculate_cost(model: &Model, message: &mut AssistantMessage) {
    let usage = &mut message.usage;
    let billed = usage
        .cost
        .filter(|cost| cost.total_from_provider)
        .map(|cost| cost.total);
    let Some(cost) = &model.cost else {
        usage.cost = billed.map(|total| UsageCost {
            total,
            total_from_provider: true,
            ..Default::default()
        });
        return;
    };
    let input_tokens = usage.input + usage.cache_read + usage.cache_write;
    let (mut input, mut output, mut cache_read, mut cache_write) =
        (cost.input, cost.output, cost.cache_read, cost.cache_write);
    let mut matched: Option<u64> = None;
    for tier in &cost.tiers {
        if input_tokens > tier.input_tokens_above
            && matched.is_none_or(|threshold| tier.input_tokens_above > threshold)
        {
            (input, output, cache_read, cache_write) =
                (tier.input, tier.output, tier.cache_read, tier.cache_write);
            matched = Some(tier.input_tokens_above);
        }
    }

    let long_write = usage.cache_write_1h.unwrap_or(0) as f64;
    let short_write = usage.cache_write as f64 - long_write;
    let multiplier = model
        .service_tiers
        .get(&message.service_tier)
        .copied()
        .unwrap_or(1.0);
    let mut result = UsageCost {
        input: input / 1_000_000.0 * usage.input as f64 * multiplier,
        output: output / 1_000_000.0 * usage.output as f64 * multiplier,
        cache_read: cache_read / 1_000_000.0 * usage.cache_read as f64 * multiplier,
        cache_write: (cache_write * short_write + input * 2.0 * long_write) / 1_000_000.0
            * multiplier,
        total: 0.0,
        total_from_provider: billed.is_some(),
    };
    result.total =
        billed.unwrap_or(result.input + result.output + result.cache_read + result.cache_write);
    usage.cost = Some(result);
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::types::Usage;

    #[test]
    fn open_router_is_named_by_provider_id_or_host() {
        assert!(is_open_router("openrouter", "http://127.0.0.1:1"));
        assert!(is_open_router("lab", "https://eu.openrouter.ai/api/v1"));
        assert!(!is_open_router("lab", "https://api.openai.com/v1"));

        // Another provider's response keeps its catalog total.
        let mut message = AssistantMessage::empty(&crate::testing::fixture_model(
            "lab",
            "m",
            "M",
            crate::model::ApiKind::OpenAiCompletions,
            "http://unused".into(),
            1000,
        ));
        let before = message.usage.cost;
        apply_billed_total(false, &mut message, &json!({"cost": 0.5, "is_byok": false}));
        assert_eq!(message.usage.cost, before);
    }

    #[test]
    fn open_router_billed_total_replaces_the_catalog_total() {
        let mut model = crate::testing::fixture_model(
            "openrouter",
            "m",
            "M",
            crate::model::ApiKind::OpenAiCompletions,
            "http://unused".into(),
            1000,
        );
        model.cost = None;
        let mut message = AssistantMessage::empty(&model);
        message.usage.input = 1_000_000;

        // Unpriced: the billed total alone, and a later re-pricing keeps it.
        apply_billed_total(true, &mut message, &json!({"cost": 0.5, "is_byok": false}));
        calculate_cost(&model, &mut message);
        let cost = message.usage.cost.unwrap();
        assert_eq!(
            (cost.total, cost.total_from_provider, cost.input),
            (0.5, true, 0.0)
        );

        // Own key: the upstream cost is added; incomplete accounting changes nothing.
        model.cost = Some(crate::model::Cost {
            input: 2.0,
            ..Default::default()
        });
        message.usage.cost = None;
        calculate_cost(&model, &mut message);
        apply_billed_total(true, &mut message, &json!({"cost": 0.1, "is_byok": true}));
        assert_eq!(message.usage.cost.unwrap().total, 2.0);
        let byok = json!({"cost": 0.1, "is_byok": true, "cost_details": {
            "upstream_inference_cost": null,
            "upstream_inference_prompt_cost": 1.0,
            "upstream_inference_completions_cost": 0.5,
        }});
        apply_billed_total(true, &mut message, &byok);
        let cost = message.usage.cost.unwrap();
        assert_eq!(
            (cost.total, cost.input, cost.total_from_provider),
            (1.6, 2.0, true)
        );

        // A rollup is provider-billed only when every part is.
        let mut total = Usage::default();
        total += &message.usage;
        assert!(total.cost.unwrap().total_from_provider);
        total += &Usage {
            total_tokens: 1,
            ..Default::default()
        };
        assert!(!total.cost.unwrap().total_from_provider);
    }
}
