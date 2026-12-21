//! Account usage for pi-hosted OAuth subscriptions.
//!
//! pi itself exports no usage API; [`PiUsage`] asks the helper for fresh request auth through
//! pi's runtime (so pi owns OAuth/DPoP refresh under its credential lock) and hands that
//! [`ModelAuth`] to a provider-specific [`ProviderUsage`] implementation.

use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use axo_ai::{AccountUsage, Error, ModelAuth, ProviderUsage, UsageLimit};
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderMap, HeaderName, HeaderValue};
use serde_json::{Value, json};
use url::Url;

use crate::helper::shut_down;
use crate::wire::{Account, ResolvedAuth};
use crate::{Inner, Method};

const TIMEOUT: Duration = Duration::from_secs(10);
const GOOGLE_AI_ULTRA_ORIGIN: &str = "https://generativelanguage.googleapis.com";

/// The [`ProviderUsage`] for `account`, when this crate knows how to query its subscription.
pub(crate) fn for_account(
    account: &Account,
    pi: &Weak<Inner>,
    http: &reqwest::Client,
) -> Option<Arc<dyn ProviderUsage>> {
    if account.method != Method::Oauth {
        return None;
    }
    let inner: Arc<dyn ProviderUsage> = match account.provider.as_str() {
        "google-ai-ultra" => Arc::new(GoogleAiUltraUsage { http: http.clone() }),
        _ => return None,
    };
    Some(Arc::new(PiUsage {
        pi: pi.clone(),
        provider: account.provider.clone(),
        inner,
    }))
}

/// Resolves fresh auth from pi's helper on demand, then delegates to a vendor usage fetcher.
struct PiUsage {
    pi: Weak<Inner>,
    provider: String,
    inner: Arc<dyn ProviderUsage>,
}

#[async_trait]
impl ProviderUsage for PiUsage {
    async fn fetch(&self, _auth: ModelAuth) -> Result<AccountUsage, Error> {
        let inner = self.pi.upgrade().ok_or_else(shut_down)?;
        let value = inner
            .helper
            .call("auth", json!({ "provider": self.provider }), None)
            .await?;
        let auth: Option<ResolvedAuth> = serde_json::from_value(value)?;
        let auth = auth.ok_or_else(|| {
            Error::Auth(format!("no credential for pi provider {}", self.provider))
        })?;
        self.inner.fetch(auth.into()).await
    }
}

/// Google AI Ultra plan usage: `GET {origin}/v1alpha:getUsagePerUserQuota` with the account's
/// OAuth bearer token (no DPoP).
struct GoogleAiUltraUsage {
    http: reqwest::Client,
}

#[async_trait]
impl ProviderUsage for GoogleAiUltraUsage {
    async fn fetch(&self, auth: ModelAuth) -> Result<AccountUsage, Error> {
        let url = format!("{}/v1alpha:getUsagePerUserQuota", google_origin(&auth));
        let headers = bearer_headers(&auth)?;
        let body: Value = self
            .http
            .get(url)
            .headers(headers)
            .timeout(TIMEOUT)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        google_report(&body)
    }
}

fn google_origin(auth: &ModelAuth) -> String {
    auth.base_url
        .as_deref()
        .and_then(|raw| Url::parse(raw).ok())
        .map(|url| url.origin().ascii_serialization())
        .filter(|origin| origin != "null")
        .unwrap_or_else(|| GOOGLE_AI_ULTRA_ORIGIN.to_owned())
}

fn bearer_headers(auth: &ModelAuth) -> Result<HeaderMap, Error> {
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
    let mut has_auth = false;
    for (name, value) in &auth.headers {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| Error::Auth(format!("invalid auth header {name:?}: {e}")))?;
        let header_value = HeaderValue::from_str(value)
            .map_err(|e| Error::Auth(format!("invalid auth header value for {name:?}: {e}")))?;
        if header_name == AUTHORIZATION {
            has_auth = true;
        }
        headers.insert(header_name, header_value);
    }
    if !has_auth {
        let token = auth
            .api_key
            .as_deref()
            .filter(|t| !t.is_empty())
            .ok_or_else(|| Error::Auth("Google AI Ultra auth has no access token".into()))?;
        let value = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|e| Error::Auth(format!("invalid Google AI Ultra access token: {e}")))?;
        headers.insert(AUTHORIZATION, value);
    }
    Ok(headers)
}

/// Parses the `v1alpha:getUsagePerUserQuota` body.
///
/// `modelUsages` reports each model's share of usage so far (not independent per-model limits),
/// so it is intentionally not mapped to separate `UsageLimit` rows.
fn google_report(body: &Value) -> Result<AccountUsage, Error> {
    let remaining = body["remainingPercentage"]
        .as_f64()
        .filter(|value| value.is_finite())
        .ok_or_else(|| {
            Error::Auth("Google AI Ultra usage response has no remainingPercentage".into())
        })?;
    let remaining_tenths = (remaining.clamp(0.0, 100.0) * 10.0).round();
    let used = (1000.0 - remaining_tenths) / 1000.0;
    let resets_at = body["resetTime"]
        .as_str()
        .and_then(|at| at.parse::<jiff::Timestamp>().ok())
        .map(|at| at.as_millisecond());
    Ok(AccountUsage {
        plan: Some("Google AI Ultra".into()),
        account: None,
        limits: vec![UsageLimit {
            id: "monthly".into(),
            label: "Monthly allowance".into(),
            used: Some(used),
            resets_at,
            ..Default::default()
        }],
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn google_ai_ultra_report_normalizes_allowance_and_ignores_model_shares() {
        let body = json!({
            "remainingPercentage": 20,
            "resetTime": "2027-01-01T08:00:00Z",
            "modelUsages": [
                {"modelId": "gemini-4-hydrogen", "usedPercentage": 50},
                {"modelId": "gemini-4-neon", "usedPercentage": 50}
            ]
        });
        let report = google_report(&body).unwrap();
        assert_eq!(report.plan.as_deref(), Some("Google AI Ultra"));
        assert_eq!(
            report.limits,
            [UsageLimit {
                id: "monthly".into(),
                label: "Monthly allowance".into(),
                used: Some(0.8),
                resets_at: Some(1_798_790_400_000),
                ..Default::default()
            }]
        );
    }

    #[test]
    fn google_ai_ultra_report_handles_tenths_bounds_and_missing_fields() {
        for (remaining, expected_used) in [
            (100.0, 0.0),
            (105.0, 0.0),
            (94.9, 0.051),
            (0.1, 0.999),
            (0.0, 1.0),
            (-1.0, 1.0),
        ] {
            let report =
                google_report(&json!({"remainingPercentage": remaining, "resetTime": "invalid"}))
                    .unwrap();
            assert_eq!(report.limits[0].used, Some(expected_used));
            assert_eq!(report.limits[0].resets_at, None);
        }

        for invalid in [
            json!({}),
            json!({"resetTime": "2027-01-01T08:00:00Z"}),
            json!({"remainingPercentage": "20"}),
        ] {
            assert!(google_report(&invalid).is_err());
        }
    }

    #[test]
    fn google_origin_uses_base_url_origin_or_default() {
        assert_eq!(
            google_origin(&ModelAuth::default()),
            "https://generativelanguage.googleapis.com"
        );
        assert_eq!(
            google_origin(&ModelAuth {
                base_url: Some("https://example.test:8443/v1beta".into()),
                ..Default::default()
            }),
            "https://example.test:8443"
        );
    }
}
