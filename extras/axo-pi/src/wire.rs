//! The helper's wire values: call arguments and replies, and the frames the helper sends.

use std::collections::BTreeMap;

use axo_ai::{Message, Model, ModelAuth, SimpleStreamOptions};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{Credentials, Method};

/// One pi provider on file, as `accounts` returns it and the cache file keeps it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Account {
    /// pi's provider id.
    pub provider: String,
    pub name: String,
    pub method: Method,
    pub can_sign_out: bool,
    /// Already `provider == PREFIX + provider`.
    pub models: Vec<Model>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignInOption {
    pub provider: String,
    pub name: String,
    pub methods: Vec<SignInMethod>,
}

#[derive(Debug, Deserialize)]
pub struct SignInMethod {
    pub method: Method,
    pub label: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenArgs<'a> {
    pub credentials: Credentials,
    pub dir: &'a str,
    pub ambient: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Opened {
    pub set_up: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Accounts {
    pub set_up: bool,
    pub accounts: Vec<Account>,
}

/// Request auth resolved by the helper's `auth` call.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedAuth {
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub base_url: Option<String>,
}

impl From<ResolvedAuth> for ModelAuth {
    fn from(value: ResolvedAuth) -> Self {
        Self {
            api_key: value.api_key,
            headers: value.headers,
            base_url: value.base_url,
            credential_metadata: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct StreamArgs<'a> {
    pub provider: &'a str,
    pub model: &'a Model,
    pub messages: &'a [Message],
    pub options: &'a SimpleStreamOptions,
}

#[derive(Debug, Deserialize)]
pub struct Hello {
    pub hello: String,
    pub pi: String,
}

/// `openUrl` ask arguments.
#[derive(Debug, Deserialize)]
pub struct AskUrl {
    pub url: String,
    #[serde(default)]
    pub instructions: Option<String>,
}

/// `progress` ask arguments.
#[derive(Debug, Deserialize)]
pub struct AskProgress {
    pub message: String,
}

/// A frame from the helper.
#[derive(Debug, PartialEq)]
pub enum Incoming {
    /// Call `id` finished.
    Ok { id: u64, value: Value },
    /// Call `id` failed.
    Error { id: u64, message: String },
    /// One `AssistantEvent` of stream call `id`, still undecoded.
    Event { id: u64, event: Value },
    /// A login UI request `ask` on behalf of call `call`.
    Ask {
        ask: u64,
        call: u64,
        ui: String,
        args: Value,
    },
    /// Ask `ask` of call `call` is no longer needed.
    Withdraw { call: u64, ask: u64 },
    /// pi's files changed.
    Changed,
}

impl Incoming {
    /// `None` for a frame that matches no shape of the contract.
    pub fn parse(frame: Value) -> Option<Self> {
        let Value::Object(mut map) = frame else {
            return None;
        };
        let number = |map: &Map<String, Value>, key: &str| map.get(key).and_then(Value::as_u64);
        if let Some(id) = number(&map, "id") {
            if let Some(value) = map.remove("ok") {
                return Some(Self::Ok { id, value });
            }
            if let Some(error) = map.remove("error") {
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("pi helper call failed")
                    .to_owned();
                return Some(Self::Error { id, message });
            }
            if let Some(event) = map.remove("event") {
                return Some(Self::Event { id, event });
            }
        }
        if let (Some(ask), Some(call)) = (number(&map, "ask"), number(&map, "for")) {
            let ui = map.get("ui")?.as_str()?.to_owned();
            let args = map.remove("args").unwrap_or(Value::Null);
            return Some(Self::Ask {
                ask,
                call,
                ui,
                args,
            });
        }
        if let (Some(call), Some(ask)) = (number(&map, "id"), number(&map, "withdraw")) {
            return Some(Self::Withdraw { call, ask });
        }
        (map.get("changed") == Some(&Value::Bool(true))).then_some(Self::Changed)
    }
}

/// Whether an `event` frame's event ends its call.
pub fn is_terminal(event: &Value) -> bool {
    matches!(
        event.get("type").and_then(Value::as_str),
        Some("done" | "error")
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn parses_every_helper_frame() {
        let cases = [
            (
                json!({"id": 1, "ok": null}),
                Incoming::Ok {
                    id: 1,
                    value: Value::Null,
                },
            ),
            (
                json!({"id": 2, "error": {"message": "no"}}),
                Incoming::Error {
                    id: 2,
                    message: "no".into(),
                },
            ),
            (
                json!({"id": 3, "event": {"type": "done"}}),
                Incoming::Event {
                    id: 3,
                    event: json!({"type": "done"}),
                },
            ),
            (
                json!({"ask": 4, "for": 3, "ui": "prompt", "args": {"x": 1}}),
                Incoming::Ask {
                    ask: 4,
                    call: 3,
                    ui: "prompt".into(),
                    args: json!({"x": 1}),
                },
            ),
            (
                json!({"id": 3, "withdraw": 4}),
                Incoming::Withdraw { call: 3, ask: 4 },
            ),
            (json!({"changed": true}), Incoming::Changed),
        ];
        for (frame, expected) in cases {
            assert_eq!(Incoming::parse(frame), Some(expected));
        }
        assert_eq!(Incoming::parse(json!({"id": 1})), None);
        // A withdraw names its call.
        assert_eq!(Incoming::parse(json!({"withdraw": 4})), None);
        assert_eq!(Incoming::parse(json!([1])), None);
    }
}
