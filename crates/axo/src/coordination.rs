//! Typed receipts shared by host operations and model coordination tools.

use axo_macros::expose;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
pub struct KillReceipt {
    pub id: String,
    pub stopping: bool,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum SendKind {
    Steer,
    FollowUp,
    Mail,
}

/// Scope of a coordination room.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    specta::Type,
    schemars::JsonSchema,
)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RoomScope {
    Board,
    Team {
        owner_session_id: String,
        team_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
}

#[expose]
impl RoomScope {
    /// Stable room key: `"board"` or `"team:{owner}:{team_id}"`.
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn key(&self) -> String {
        match self {
            Self::Board => "board".to_owned(),
            Self::Team {
                owner_session_id,
                team_id,
                ..
            } => format!("team:{owner_session_id}:{team_id}"),
        }
    }

    pub(crate) fn display_label(&self) -> String {
        match self {
            Self::Board => "# board".to_owned(),
            Self::Team {
                name: Some(name), ..
            } => format!("# {name}"),
            Self::Team {
                name: None,
                team_id,
                ..
            } => format!("# {team_id}"),
        }
    }

    pub(crate) fn matches_room(&self, other: &RoomScope) -> bool {
        match (self, other) {
            (Self::Board, Self::Board) => true,
            (
                Self::Team {
                    owner_session_id: a_owner,
                    team_id: a_team,
                    ..
                },
                Self::Team {
                    owner_session_id: b_owner,
                    team_id: b_team,
                    ..
                },
            ) => a_owner == b_owner && a_team == b_team,
            _ => false,
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Sender {
    User,
    Agent {
        session_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        job_id: Option<String>,
        label: String,
    },
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum MessageKind {
    Broadcast,
    Task,
    Message,
    Steer,
    FollowUp,
    Note,
    Result,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum RecipientStatus {
    Queued,
    QueuedAfterTurn,
    Delivered { at_ms: i64 },
    SkippedIdle,
    SkippedStopped,
    SkippedUnsupported,
    Dropped,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct RecipientDelivery {
    pub session_id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_ref: Option<String>,
    pub status: RecipientStatus,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct CoordinationMessage {
    pub seq: u64,
    pub id: String,
    pub at_ms: i64,
    pub scope: RoomScope,
    pub from: Sender,
    pub kind: MessageKind,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wake: Vec<String>,
    pub text: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub text_truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ref_id: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recipients: Vec<RecipientDelivery>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct CoordinationReceiptUpdate {
    pub message_id: String,
    pub session_id: String,
    pub status: RecipientStatus,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct TeamSummary {
    pub owner_session_id: String,
    pub team_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub member: String,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct ParticipantRecord {
    pub session_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<TeamSummary>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct CoordinationSnapshot {
    pub root_session_id: String,
    pub participants: Vec<ParticipantRecord>,
    pub messages: Vec<CoordinationMessage>,
    #[serde(default)]
    pub has_more: bool,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct CoordinationPage {
    pub messages: Vec<CoordinationMessage>,
    pub has_more: bool,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(
    tag = "kind",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum CoordinationEvent {
    Participant(ParticipantRecord),
    Message(CoordinationMessage),
    Receipt(CoordinationReceiptUpdate),
}

/// Who originated a submission, independent of roster names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SubmissionProvenance {
    /// A user submission, optionally linked to a coordination message and room.
    User {
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "coordinationId"
        )]
        coordination_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        room: Option<RoomScope>,
    },
    /// An inter-agent routed submission (`send` or `mail`).
    Agent {
        #[serde(rename = "sessionId")]
        session_id: String,
        route: SendKind,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
        /// Tool call id in `session_id` that sent this message (`None` for host `Session::send`).
        #[serde(default, skip_serializing_if = "Option::is_none", rename = "callId")]
        call_id: Option<String>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            rename = "coordinationId"
        )]
        coordination_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        room: Option<RoomScope>,
    },
    /// A submission sent by an extension through `Session::invoke`.
    Extension { id: String },
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub struct SendReceipt {
    pub to: String,
    pub scope: RoomScope,
    pub message_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub held: bool,
    pub deliveries: Vec<RecipientDelivery>,
}

#[expose]
impl SendReceipt {
    #[ext(skip = "derivable from the value in TypeScript")]
    pub fn text(&self) -> String {
        if self.held {
            let room = self.scope.display_label();
            let hint = match &self.scope {
                RoomScope::Team { .. } => " (no need to read board://team)",
                RoomScope::Board => " (no need to read board://)",
            };
            return format!(
                "Not posted: new {room} messages arrived while you were composing and are delivered immediately below{hint}. Review them and resend only if still needed."
            );
        }
        match &self.scope {
            RoomScope::Board if self.to == "parent" => "Sent to your parent.".into(),
            RoomScope::Board if self.to != "all" => {
                let Some(delivery) = self.deliveries.first() else {
                    return format!("Sent to {}.", self.to);
                };
                match delivery.status {
                    RecipientStatus::QueuedAfterTurn => {
                        format!("Queued for {} (after current turn).", self.to)
                    }
                    RecipientStatus::SkippedIdle => format!("Skipped {} (idle).", self.to),
                    RecipientStatus::SkippedStopped => format!("Skipped {} (stopped).", self.to),
                    RecipientStatus::SkippedUnsupported => {
                        format!("Skipped {} (unsupported).", self.to)
                    }
                    RecipientStatus::Dropped => format!("Dropped for {}.", self.to),
                    RecipientStatus::Queued | RecipientStatus::Delivered { .. } => {
                        format!("Sent to {}.", self.to)
                    }
                }
            }
            RoomScope::Board | RoomScope::Team { .. } => {
                let room = self.scope.display_label();
                let seq_tag = self.seq.map(|seq| format!(" #{seq}")).unwrap_or_default();
                if self.deliveries.is_empty() {
                    return format!("Logged FYI{seq_tag} to {room}.");
                }
                let mut parts = Vec::with_capacity(self.deliveries.len());
                for (idx, delivery) in self.deliveries.iter().enumerate() {
                    let phrase = match delivery.status {
                        RecipientStatus::Queued => format!("queued {}", delivery.label),
                        RecipientStatus::QueuedAfterTurn => {
                            format!("queued {} (after turn)", delivery.label)
                        }
                        RecipientStatus::Delivered { .. } => {
                            format!("delivered to {}", delivery.label)
                        }
                        RecipientStatus::SkippedIdle => {
                            format!("skipped {} (idle)", delivery.label)
                        }
                        RecipientStatus::SkippedStopped => {
                            format!("skipped {} (stopped)", delivery.label)
                        }
                        RecipientStatus::SkippedUnsupported => {
                            format!("skipped {} (unsupported)", delivery.label)
                        }
                        RecipientStatus::Dropped => format!("dropped {}", delivery.label),
                    };
                    if idx == 0 {
                        let mut chars = phrase.chars();
                        let first = chars
                            .next()
                            .map(|c| c.to_ascii_uppercase())
                            .unwrap_or_default();
                        let mut capitalized = String::with_capacity(phrase.len());
                        capitalized.push(first);
                        capitalized.push_str(chars.as_str());
                        parts.push(capitalized);
                    } else {
                        parts.push(phrase);
                    }
                }
                format!("Posted{seq_tag} to {room}. {}.", parts.join("; "))
            }
        }
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum WaitReason {
    Results,
    Mail,
    Interrupted,
    Idle,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type)]
pub struct WaitReceipt {
    pub reason: WaitReason,
    /// Result message references, e.g. `agent_1/2`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub jobs: Vec<String>,
}

#[derive(
    Debug, Clone, PartialEq, Eq, Serialize, Deserialize, specta::Type, schemars::JsonSchema,
)]
#[serde(untagged)]
pub enum SpawnReceipt {
    Child {
        job: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    Team {
        team: String,
        #[schemars(with = "std::collections::BTreeMap<String, String>")]
        jobs: IndexMap<String, String>,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn receipts_preserve_tool_keys_and_round_trip() {
        let spawn = SpawnReceipt::Team {
            team: "team_1".into(),
            jobs: IndexMap::from([("worker".into(), "agent_1".into())]),
        };
        let value = serde_json::to_value(&spawn).unwrap();
        assert_eq!(value, json!({"team":"team_1", "jobs":{"worker":"agent_1"}}));
        assert_eq!(
            serde_json::from_value::<SpawnReceipt>(value).unwrap(),
            spawn
        );
        for reason in [
            WaitReason::Results,
            WaitReason::Mail,
            WaitReason::Interrupted,
            WaitReason::Idle,
        ] {
            let receipt = WaitReceipt {
                reason,
                jobs: vec![],
            };
            let value = serde_json::to_value(&receipt).unwrap();
            assert!(value.get("reason").is_some());
            assert_eq!(
                serde_json::from_value::<WaitReceipt>(value).unwrap(),
                receipt
            );
        }
        let sent = SendReceipt {
            to: "agent_1".into(),
            scope: RoomScope::Board,
            message_id: "msg-1".into(),
            seq: None,
            held: false,
            deliveries: vec![RecipientDelivery {
                session_id: "child-session".into(),
                label: "agent_1".into(),
                submission_id: Some("submission-id".into()),
                message_ref: None,
                status: RecipientStatus::Queued,
            }],
        };
        let value = serde_json::to_value(&sent).unwrap();
        assert_eq!(value["to"], "agent_1");
        assert_eq!(value["messageId"], "msg-1");
        assert_eq!(value["scope"]["kind"], "board");
        assert_eq!(
            value["deliveries"][0]["submissionId"],
            json!("submission-id")
        );
        assert_eq!(value["deliveries"][0]["status"], json!({"kind": "queued"}));
        assert_eq!(serde_json::from_value::<SendReceipt>(value).unwrap(), sent);
    }
}
