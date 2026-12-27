//! One routing operation for host and model sends, team channels, and the session Board.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use axo_macros::expose;
use uuid::Uuid;

use super::children::{OwnedTeam, SessionTable, TeamRosterRecord};
use super::coordination_log::{CoordinationLog, NewCoordinationMessage, RecipientCatchup};
use super::{AgentRoutes, Session};
use crate::coordination::{
    CoordinationMessage, MessageKind, RecipientDelivery, RecipientStatus, RoomScope, SendKind,
    SendReceipt, Sender, SubmissionProvenance,
};
use crate::error::Error;
use crate::jobs::child::ChildMessage;
use crate::jobs::{JobId, JobKind, JobRegistry, Namespace};
use crate::store::{RosterEntry, SubmissionKind};

enum TargetSession<'a> {
    Borrowed(&'a Session),
    Owned(Arc<Session>),
}

impl Deref for TargetSession<'_> {
    type Target = Session;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(s) => s,
            Self::Owned(s) => s,
        }
    }
}

struct PlannedDelivery<'a> {
    target: Option<TargetSession<'a>>,
    delivery: RecipientDelivery,
    sub_kind: SubmissionKind,
    degrade_steer: bool,
}

pub(crate) fn parse_team_id(raw: &str) -> Option<&str> {
    raw.strip_prefix("team_")
        .filter(|digits| {
            digits
                .parse::<u64>()
                .is_ok_and(|n| n.to_string() == *digits)
        })
        .map(|_| raw)
}

fn is_target_active(session: &Session) -> bool {
    session.hooks.activity.borrow().running || session.hooks.is_run_active()
}

fn is_target_stopped(session: &Session) -> bool {
    session.hooks.auto_paused.load(Ordering::Acquire)
        || session.hooks.stop_requested.load(Ordering::Acquire)
}

fn sender_name(from: &Sender) -> &str {
    match from {
        Sender::User => "user",
        Sender::Agent { label, .. } => label.as_str(),
    }
}

/// First meaningful non-empty line of `text`, truncated cleanly for 1-line hidden breadcrumbs.
/// Skips leading catch-up blocks (`[# ... catch-up]`, `[Board]`, `- [#seq] ...`) and team mail
/// wrapper headers (`[#seq · # team · ...]`) so the preview reflects the actual message body.
pub(super) fn topic_preview(text: &str) -> String {
    let mut in_catchup = false;
    let mut chosen = "";
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() {
            in_catchup = false;
            continue;
        }
        if line == "[Board]" || (line.starts_with("[# ") && line.ends_with(" catch-up]")) {
            in_catchup = true;
            continue;
        }
        if in_catchup {
            continue;
        }
        if line.starts_with("[#") && line.ends_with(']') && line.contains(" -> @") {
            continue;
        }
        chosen = line;
        break;
    }
    if chosen.is_empty() {
        chosen = text
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .unwrap_or("");
    }
    const MAX_CHARS: usize = 140;
    if chosen.chars().count() <= MAX_CHARS {
        chosen.to_owned()
    } else {
        let mut out: String = chosen.chars().take(MAX_CHARS - 1).collect();
        out.push('…');
        out
    }
}

pub(crate) fn format_catchup(
    scope: &RoomScope,
    msgs: &[CoordinationMessage],
    omitted: usize,
) -> String {
    let mut out = match scope {
        RoomScope::Board => String::from("[Board]"),
        RoomScope::Team { .. } => format!("[{} catch-up]", scope.display_label()),
    };
    for msg in msgs {
        let _ = write!(
            out,
            "\n- [#{}] {}: {}",
            msg.seq,
            sender_name(&msg.from),
            msg.text
        );
    }
    if omitted > 0 {
        let url = match scope {
            RoomScope::Board => "board://",
            RoomScope::Team { .. } => "board://team",
        };
        let _ = write!(out, "\n... {omitted} older messages omitted; read {url}.");
    }
    out
}

fn team_label(name: Option<&str>, team_id: &str) -> String {
    name.filter(|n| !n.is_empty()).unwrap_or(team_id).to_owned()
}

fn resolve_self_sender(routes: &AgentRoutes, root_log: Option<&CoordinationLog>) -> Sender {
    let participant = root_log.and_then(|log| log.participant(&routes.session_id));
    let label = routes
        .team
        .as_ref()
        .map(|t| t.member.clone())
        .or_else(|| participant.as_ref().map(|p| p.label.clone()))
        .unwrap_or_else(|| {
            if routes.parent.is_none() {
                "main".to_owned()
            } else {
                routes.session_id.clone()
            }
        });
    Sender::Agent {
        session_id: routes.session_id.clone(),
        job_id: participant.and_then(|p| p.job_id),
        label,
    }
}

fn resolve_team_roster(
    sessions: &SessionTable,
    root_log: Option<&CoordinationLog>,
    owner_session_id: &str,
    team_id: &str,
) -> Option<TeamRosterRecord> {
    if let Some(record) = sessions.team_roster(owner_session_id, team_id) {
        return Some(record);
    }
    let members = root_log?.team_members(owner_session_id, team_id);
    let first = members.first()?.team.as_ref()?;
    let name = first.name.clone();
    let roster = members
        .into_iter()
        .filter_map(|p| {
            let team = p.team?;
            Some(RosterEntry {
                name: team.member,
                description: String::new(),
                session_id: p.session_id,
            })
        })
        .collect();
    Some(TeamRosterRecord {
        owner_session_id: owner_session_id.to_owned(),
        team_id: team_id.to_owned(),
        name,
        roster,
    })
}

fn descendant_parent_id(
    sessions: &SessionTable,
    root_log: Option<&CoordinationLog>,
    session_id: &str,
) -> Option<String> {
    if let Some(seed) = sessions.seed_of(session_id) {
        return Some(seed.link.parent_session_id.clone());
    }
    root_log
        .and_then(|log| log.participant(session_id))
        .and_then(|p| p.parent_session_id)
}

fn active_subtree_ids(
    sessions: &SessionTable,
    root_log: Option<&CoordinationLog>,
    root_session_id: &str,
    ancestor_id: &str,
) -> Vec<String> {
    let all = sessions.descendants(root_session_id);
    if ancestor_id == root_session_id {
        return all;
    }
    all.into_iter()
        .filter(|id| {
            let mut cursor = id.clone();
            let mut seen = HashSet::new();
            while seen.insert(cursor.clone()) {
                let Some(parent) = descendant_parent_id(sessions, root_log, &cursor) else {
                    return false;
                };
                if parent == ancestor_id {
                    return true;
                }
                if parent == root_session_id {
                    return false;
                }
                cursor = parent;
            }
            false
        })
        .collect()
}

fn board_summary_text(deliveries: &[RecipientDelivery]) -> String {
    if deliveries.is_empty() {
        return "No active subagents".to_owned();
    }
    let mut delivered = Vec::new();
    let mut idle = Vec::new();
    let mut stopped = Vec::new();
    let mut unsupported = Vec::new();
    let mut dropped = Vec::new();
    for delivery in deliveries {
        match delivery.status {
            RecipientStatus::Queued
            | RecipientStatus::QueuedAfterTurn
            | RecipientStatus::Delivered { .. } => delivered.push(delivery.label.as_str()),
            RecipientStatus::SkippedIdle => idle.push(delivery.label.as_str()),
            RecipientStatus::SkippedStopped => stopped.push(delivery.label.as_str()),
            RecipientStatus::SkippedUnsupported => unsupported.push(delivery.label.as_str()),
            RecipientStatus::Dropped => dropped.push(delivery.label.as_str()),
        }
    }
    let mut sections = Vec::new();
    if !delivered.is_empty() {
        sections.push(format!("Delivered: {}", delivered.join(", ")));
    }
    if !idle.is_empty() {
        sections.push(format!("idle: {}", idle.join(", ")));
    }
    if !stopped.is_empty() {
        sections.push(format!("stopped: {}", stopped.join(", ")));
    }
    if !unsupported.is_empty() {
        sections.push(format!("unsupported: {}", unsupported.join(", ")));
    }
    if !dropped.is_empty() {
        sections.push(format!("dropped: {}", dropped.join(", ")));
    }
    if sections.is_empty() {
        "No active subagents".to_owned()
    } else {
        sections.join("; ")
    }
}

fn skipped_delivery<'a>(
    session_id: String,
    label: String,
    status: RecipientStatus,
    sub_kind: SubmissionKind,
) -> PlannedDelivery<'a> {
    PlannedDelivery {
        target: None,
        delivery: RecipientDelivery {
            session_id,
            label,
            submission_id: None,
            message_ref: None,
            status,
        },
        sub_kind,
        degrade_steer: false,
    }
}

fn plan_active_only(
    sessions: &SessionTable,
    root_log: Option<&CoordinationLog>,
    target_id: String,
    sub_kind: SubmissionKind,
    degrade_steer: bool,
) -> PlannedDelivery<'static> {
    let label = root_log
        .map(|log| log.label_of(&target_id, &target_id))
        .unwrap_or_else(|| target_id.clone());
    let Some(target) = sessions.live(&target_id) else {
        return skipped_delivery(target_id, label, RecipientStatus::SkippedIdle, sub_kind);
    };
    let caps = target.capabilities();
    if !caps.can_prompt {
        return skipped_delivery(
            target_id,
            label,
            RecipientStatus::SkippedUnsupported,
            sub_kind,
        );
    }
    if !is_target_active(&target) {
        return skipped_delivery(target_id, label, RecipientStatus::SkippedIdle, sub_kind);
    }
    if is_target_stopped(&target) {
        return skipped_delivery(target_id, label, RecipientStatus::SkippedStopped, sub_kind);
    }
    let status = if degrade_steer && !caps.can_steer_mid_turn {
        RecipientStatus::QueuedAfterTurn
    } else {
        RecipientStatus::Queued
    };
    PlannedDelivery {
        target: Some(TargetSession::Owned(target)),
        delivery: RecipientDelivery {
            session_id: target_id,
            label,
            submission_id: Some(Uuid::now_v7().to_string()),
            message_ref: None,
            status,
        },
        sub_kind,
        degrade_steer,
    }
}

fn plan_target<'a>(
    target: TargetSession<'a>,
    session_id: String,
    label: String,
    sub_kind: SubmissionKind,
    degrade_steer: bool,
    lift_stop: bool,
) -> PlannedDelivery<'a> {
    let caps = target.capabilities();
    if !caps.can_prompt {
        return skipped_delivery(
            session_id,
            label,
            RecipientStatus::SkippedUnsupported,
            sub_kind,
        );
    }
    if is_target_stopped(&target) {
        if lift_stop {
            target.hooks.set_auto_paused(false);
        } else {
            return skipped_delivery(session_id, label, RecipientStatus::SkippedStopped, sub_kind);
        }
    } else if lift_stop {
        target.hooks.set_auto_paused(false);
    }
    let status = if sub_kind == SubmissionKind::Steer
        && !caps.can_steer_mid_turn
        && is_target_active(&target)
    {
        RecipientStatus::QueuedAfterTurn
    } else {
        RecipientStatus::Queued
    };
    PlannedDelivery {
        target: Some(target),
        delivery: RecipientDelivery {
            session_id,
            label,
            submission_id: Some(Uuid::now_v7().to_string()),
            message_ref: None,
            status,
        },
        sub_kind,
        degrade_steer,
    }
}

async fn deliver_one(
    mut item: PlannedDelivery<'_>,
    root_log: Option<&CoordinationLog>,
    message_id: &str,
    body: String,
    provenance: SubmissionProvenance,
    propagate_error: bool,
) -> Result<RecipientDelivery, Error> {
    if let (Some(target), Some(sub_id)) = (item.target, item.delivery.submission_id.clone()) {
        match target
            .queue_with_id(
                sub_id.clone(),
                item.sub_kind,
                body.into(),
                Some(provenance),
                item.degrade_steer,
            )
            .await
        {
            Ok(degraded) => {
                let status = if degraded {
                    RecipientStatus::QueuedAfterTurn
                } else {
                    RecipientStatus::Queued
                };
                if status != item.delivery.status {
                    item.delivery.status = status.clone();
                    if let Some(log) = root_log {
                        log.update_receipt(message_id, &item.delivery.session_id, status);
                    }
                }
            }
            Err(error) => {
                item.delivery.status = RecipientStatus::Dropped;
                if let Some(log) = root_log {
                    log.drop_reserved_cursors(&sub_id);
                    log.update_receipt(
                        message_id,
                        &item.delivery.session_id,
                        RecipientStatus::Dropped,
                    );
                }
                if propagate_error {
                    return Err(error);
                }
            }
        }
    }
    Ok(item.delivery)
}

async fn resolve_broadcast_targets(
    session: &Session,
    sessions: &SessionTable,
    root_log: Option<&CoordinationLog>,
    root_id: &str,
    wake_list: &[String],
) -> Result<(Vec<(String, String)>, Option<TeamRosterRecord>, bool), Error> {
    let known: HashSet<String> = sessions.descendants(root_id).into_iter().collect();
    let mut resolved_ids: Vec<(String, String)> = Vec::new();
    let mut seen_ids = HashSet::new();
    let mut explicitly_targets_root = false;

    let resolve_team_selector = |raw: &str| -> Option<TeamRosterRecord> {
        if let Some(rest) = raw.strip_prefix("team:")
            && let Some((owner, tid)) = rest.split_once(':')
        {
            return resolve_team_roster(sessions, root_log, owner, tid);
        }
        if let Some(tid) = parse_team_id(raw)
            && let Some(log) = root_log
            && let Some(RoomScope::Team {
                owner_session_id,
                team_id,
                ..
            }) = log.find_team_scope(tid, session.id())
        {
            return resolve_team_roster(sessions, root_log, &owner_session_id, &team_id);
        }
        None
    };

    let mut sole_team: Option<TeamRosterRecord> = None;
    for (idx, raw) in wake_list.iter().enumerate() {
        if let Some(record) = resolve_team_selector(raw) {
            if wake_list.len() == 1 && idx == 0 {
                sole_team = Some(record.clone());
            }
            for entry in record.roster {
                if seen_ids.insert(entry.session_id.clone()) {
                    resolved_ids.push((entry.session_id, entry.name));
                }
            }
            continue;
        }
        if raw == root_id || raw == "main" {
            explicitly_targets_root = true;
            if seen_ids.insert(root_id.to_owned()) {
                resolved_ids.push((root_id.to_owned(), "main".to_owned()));
            }
            continue;
        }
        if known.contains(raw) || root_log.is_some_and(|log| log.participant(raw).is_some()) {
            let label = root_log
                .map(|log| log.label_of(raw, raw))
                .unwrap_or_else(|| raw.clone());
            if seen_ids.insert(raw.clone()) {
                resolved_ids.push((raw.clone(), label));
            }
            continue;
        }
        // Support explicit `team_N/member` disambiguation.
        if let Some((team_part, member_part)) = raw.split_once('/')
            && let Some(record) = resolve_team_selector(team_part)
            && let Some(entry) = record.roster.into_iter().find(|e| e.name == member_part)
        {
            if seen_ids.insert(entry.session_id.clone()) {
                resolved_ids.push((entry.session_id, entry.name));
            }
            continue;
        }
        let by_label = root_log.and_then(|log| {
            let matches = log.participants_by_label(raw);
            if matches.len() == 1 {
                return matches.into_iter().next();
            }
            if matches.len() > 1 {
                // Prefer non-stopped participants when a label collided across a killed + respawned team.
                let jobs = session.hooks.tools.runner.jobs.list();
                let stopped_sessions: HashSet<&str> = jobs
                    .iter()
                    .filter_map(|job| match &job.kind {
                        JobKind::Child {
                            session_id,
                            stopped: true,
                            ..
                        } => Some(session_id.as_str()),
                        _ => None,
                    })
                    .collect();
                let live_matches: Vec<(String, String)> = matches
                    .into_iter()
                    .filter(|(sid, _)| {
                        !stopped_sessions.contains(sid.as_str())
                            && sessions.live(sid).is_none_or(|s| !is_target_stopped(&s))
                    })
                    .collect();
                if live_matches.len() == 1 {
                    return live_matches.into_iter().next();
                }
            }
            None
        });
        if let Some((sid, label)) = by_label {
            if sid == root_id {
                explicitly_targets_root = true;
            }
            if seen_ids.insert(sid.clone()) {
                resolved_ids.push((sid, label));
            }
            continue;
        }
        // Fall back to resolving a parked child session on disk.
        if sessions.session(raw).await.is_ok() {
            let label = root_log
                .map(|log| log.label_of(raw, raw))
                .unwrap_or_else(|| raw.clone());
            if seen_ids.insert(raw.clone()) {
                resolved_ids.push((raw.clone(), label));
            }
            continue;
        }
        return Err(Error::InvalidInput(format!(
            "Unknown target \"{raw}\" in session tree."
        )));
    }

    Ok((resolved_ids, sole_team, explicitly_targets_root))
}

#[expose(block = SESSION_COORDINATION, object = "session")]
impl Session {
    /// Routes like the model's `send`: owned child id, teammate name, `parent`,
    /// team channel (`team_N` / `team`), or session Board (`all`).
    /// The receipt identifies the saved submission(s) or parent result message.
    #[ext]
    pub async fn send(
        &self,
        to: &str,
        message: &str,
        steer: bool,
        wake: Option<Vec<String>>,
    ) -> Result<SendReceipt, Error> {
        let link = self.spawn_link();
        let routes = AgentRoutes {
            root_session_id: self.hooks.root_session_id.clone(),
            session_id: self.id().to_owned(),
            parent: link.map(|link| link.parent_session_id.clone()),
            team: link.and_then(|link| link.team.clone()),
        };
        send(
            &self.hooks.tools.runner.jobs,
            &self.hooks.inherited.sessions,
            &routes,
            to,
            message,
            steer,
            wake,
            None,
        )
        .await
    }

    /// Posts a user message to the session Board (or a targeted team/agents).
    ///
    /// - When `wake` is `None`, empty, or contains `"all"`: steers all currently active
    ///   descendants and posts a delivery summary to root `main`.
    /// - Otherwise, each entry in `wake` may be a team selector (`"team:{owner}:{team_id}"` or
    ///   `"team_N"`), a session ID, or a unique participant label. Targeted agents are steered if
    ///   active or revived if idle; root `main` receives a quiet FYI note unless explicitly listed.
    #[ext]
    pub async fn broadcast(
        &self,
        text: &str,
        wake: Option<Vec<String>>,
    ) -> Result<SendReceipt, Error> {
        if text.trim().is_empty() {
            return Err(Error::InvalidInput("message must not be blank".into()));
        }
        let sessions = &self.hooks.inherited.sessions;
        let root_id = &self.hooks.root_session_id;
        let root_log = self.hooks.coordination_log();
        let wake_list = wake.unwrap_or_default();
        let wake_all_active = wake_list.is_empty() || wake_list.iter().any(|w| w == "all");

        let mut scope = RoomScope::Board;
        let mut msg_kind = MessageKind::Broadcast;
        let mut receipt_to = "all".to_owned();
        let mut single_team_label: Option<String> = None;
        let mut planned: Vec<PlannedDelivery<'_>> = Vec::new();
        let mut explicitly_targets_root = false;

        if wake_all_active {
            let targets = sessions.descendants(root_id);
            planned.reserve(targets.len());
            for target_id in targets {
                planned.push(plan_active_only(
                    sessions,
                    root_log.as_deref(),
                    target_id,
                    SubmissionKind::Steer,
                    true,
                ));
            }
        } else {
            let (resolved_ids, sole_team, targets_root) =
                resolve_broadcast_targets(self, sessions, root_log.as_deref(), root_id, &wake_list)
                    .await?;
            explicitly_targets_root = targets_root;

            if let Some(record) = sole_team {
                single_team_label = Some(team_label(record.name.as_deref(), &record.team_id));
                receipt_to = record.team_id.clone();
                msg_kind = MessageKind::Message;
                scope = RoomScope::Team {
                    owner_session_id: record.owner_session_id,
                    team_id: record.team_id,
                    name: record.name,
                };
            } else {
                if resolved_ids.len() == 1 {
                    receipt_to = resolved_ids[0].0.clone();
                }
                msg_kind = MessageKind::FollowUp;
            }

            let mut any_active = false;
            for (target_id, label) in resolved_ids {
                let target = if target_id == self.id() {
                    TargetSession::Borrowed(self)
                } else {
                    TargetSession::Owned(sessions.session(&target_id).await?)
                };
                let active = is_target_active(&target);
                if active {
                    any_active = true;
                }
                let sub_kind = if active {
                    SubmissionKind::Steer
                } else {
                    SubmissionKind::FollowUp
                };
                planned.push(plan_target(
                    target, target_id, label, sub_kind, active, true,
                ));
            }
            if single_team_label.is_none() && any_active {
                msg_kind = MessageKind::Steer;
            }
        }

        let child_targets: HashSet<String> = planned
            .iter()
            .filter_map(|p| {
                p.target
                    .as_ref()
                    .filter(|t| t.spawn_link().is_some())
                    .map(|_| p.delivery.session_id.clone())
            })
            .collect();
        let initial_recipients: Vec<RecipientDelivery> =
            planned.iter().map(|p| p.delivery.clone()).collect();
        let (message_id, msg_seq, catchups) = if let Some(log) = &root_log {
            let (msg, catchups) = log.append_with_catchups(
                NewCoordinationMessage {
                    scope: scope.clone(),
                    from: Sender::User,
                    kind: msg_kind,
                    wake: if wake_all_active {
                        Vec::new()
                    } else {
                        wake_list
                    },
                    text: text.to_owned(),
                    ref_id: None,
                    recipients: initial_recipients,
                },
                single_team_label.is_some(),
                |sid| child_targets.contains(sid),
            );
            (msg.id, Some(msg.seq), catchups)
        } else {
            (Uuid::now_v7().to_string(), None, HashMap::new())
        };

        let provenance = SubmissionProvenance::User {
            coordination_id: Some(message_id.clone()),
            room: Some(scope.clone()),
        };
        let mut deliveries = Vec::with_capacity(planned.len());
        for item in planned {
            if let Some(target) = item.target.as_ref()
                && let Some(RecipientCatchup {
                    team: (team_msgs, team_omitted),
                    board: (board_msgs, board_omitted),
                }) = catchups.get(&item.delivery.session_id)
            {
                let mut catchup_blocks = Vec::new();
                if !team_msgs.is_empty() {
                    catchup_blocks.push(format_catchup(&scope, team_msgs, *team_omitted));
                }
                if !board_msgs.is_empty() {
                    catchup_blocks.push(format_catchup(
                        &RoomScope::Board,
                        board_msgs,
                        *board_omitted,
                    ));
                }
                if !catchup_blocks.is_empty() {
                    let _ = target
                        .hooks
                        .enqueue_quiet_note(catchup_blocks.join("\n\n"), Some(provenance.clone()))
                        .await;
                }
            }
            deliveries.push(
                deliver_one(
                    item,
                    root_log.as_deref(),
                    &message_id,
                    text.to_owned(),
                    provenance.clone(),
                    false,
                )
                .await?,
            );
        }

        // Board never wakes or steers `main` unless `main` was explicitly targeted.
        // Instead, leave a hidden passive note so `main` stays aware on its next turn.
        if !explicitly_targets_root && let Some(root_hooks) = sessions.open_hooks(root_id) {
            let note = if wake_all_active {
                let summary = board_summary_text(&deliveries);
                Some(format!(
                    "[Board broadcast from user] {text} ({summary}) — full board at board://"
                ))
            } else if !deliveries.is_empty() {
                let topic = topic_preview(text);
                if let Some(tlabel) = &single_team_label {
                    let room_ref = match &scope {
                        RoomScope::Team { team_id, .. } => format!("board://{team_id}"),
                        RoomScope::Board => "board://".to_owned(),
                    };
                    Some(format!(
                        "[Side activity] User posted to #{tlabel}: \"{topic}\" — read {room_ref} if relevant."
                    ))
                } else {
                    let mut target_descs = Vec::with_capacity(deliveries.len());
                    let mut proc_refs = Vec::new();
                    for delivery in &deliveries {
                        let job_id = root_log
                            .as_ref()
                            .and_then(|log| log.participant(&delivery.session_id))
                            .and_then(|p| p.job_id);
                        match job_id {
                            Some(job) => {
                                target_descs.push(format!("{} ({job})", delivery.label));
                                proc_refs.push(format!("proc://{job}/transcript"));
                            }
                            None => target_descs.push(delivery.label.clone()),
                        }
                    }
                    let pointer = if proc_refs.is_empty() {
                        "board://".to_owned()
                    } else {
                        format!("{} or board://", proc_refs.join(", "))
                    };
                    Some(format!(
                        "[Side activity] User messaged {}: \"{topic}\" — read {pointer} if relevant.",
                        target_descs.join(", ")
                    ))
                }
            } else {
                None
            };
            if let Some(note) = note {
                let _ = root_hooks.enqueue_quiet_note(note, Some(provenance)).await;
            }
        }

        Ok(SendReceipt {
            to: receipt_to,
            scope,
            message_id,
            seq: msg_seq,
            held: false,
            deliveries,
        })
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn send(
    jobs: &JobRegistry,
    sessions: &SessionTable,
    routes: &AgentRoutes,
    to: &str,
    content: &str,
    steer: bool,
    wake: Option<Vec<String>>,
    call_id: Option<String>,
) -> Result<SendReceipt, Error> {
    if content.trim().is_empty() {
        return Err(Error::InvalidInput("message must not be blank".into()));
    }
    let root_log = sessions.coordination(&routes.root_session_id);
    let child_id = JobId::parse(to).filter(|id| id.ns == Namespace::Agent);
    let team_id = parse_team_id(to);
    let named_child =
        if child_id.is_none() && team_id.is_none() && to != "all" && to != "parent" && to != "team"
        {
            root_log
                .as_ref()
                .and_then(|log| log.find_solo_child_by_label(&routes.session_id, to))
        } else {
            None
        };
    if steer
        && child_id.is_none()
        && named_child.is_none()
        && team_id.is_none()
        && to != "all"
        && !(to == "team" && routes.team.is_none())
    {
        return Err(Error::InvalidInput(format!(
            "Only your subagents can be steered; send to {to} without steer."
        )));
    }
    let self_sender = resolve_self_sender(routes, root_log.as_deref());
    let from_label = sender_name(&self_sender).to_owned();
    let provenance = |route, room, coordination_id| SubmissionProvenance::Agent {
        session_id: routes.session_id.clone(),
        route,
        name: Some(from_label.clone()),
        call_id: call_id.clone(),
        coordination_id,
        room,
    };

    if to == "parent" {
        let parent = routes
            .parent
            .as_ref()
            .ok_or_else(|| Error::InvalidInput("This session has no parent.".into()))?;
        let registry = sessions.registry(parent).ok_or_else(|| {
            Error::InvalidInput("Your parent session is not open; nothing was sent.".into())
        })?;
        let message = registry
            .child_message(
                &routes.session_id,
                ChildMessage {
                    run_id: None,
                    text: content.to_owned(),
                    is_error: false,
                    stopped: false,
                    partial: false,
                    note: true,
                    usage: None,
                    value: None,
                },
                true,
            )
            .await?
            .ok_or_else(|| {
                Error::InvalidInput(
                    "Your parent no longer tracks this session; nothing was sent.".into(),
                )
            })?;
        let scope = RoomScope::Board;
        let parent_label = root_log
            .as_ref()
            .map(|log| log.label_of(parent, "parent"))
            .unwrap_or_else(|| "parent".into());
        let delivery = RecipientDelivery {
            session_id: parent.clone(),
            label: parent_label,
            submission_id: None,
            message_ref: Some(message.to_string()),
            status: RecipientStatus::Queued,
        };
        let (message_id, msg_seq) = if let Some(log) = &root_log {
            let msg = log.append_message(NewCoordinationMessage {
                scope: scope.clone(),
                from: self_sender,
                kind: MessageKind::Note,
                wake: Vec::new(),
                text: content.to_owned(),
                ref_id: Some(message.to_string()),
                recipients: vec![delivery.clone()],
            });
            (msg.id, Some(msg.seq))
        } else {
            (Uuid::now_v7().to_string(), None)
        };
        return Ok(SendReceipt {
            to: to.to_owned(),
            scope,
            message_id,
            seq: msg_seq,
            held: false,
            deliveries: vec![delivery],
        });
    }

    if to == "all" {
        let targets = active_subtree_ids(
            sessions,
            root_log.as_deref(),
            &routes.root_session_id,
            &routes.session_id,
        );
        let scope = RoomScope::Board;
        let (send_kind, sub_kind) = if steer {
            (SendKind::Steer, SubmissionKind::Steer)
        } else {
            (SendKind::Mail, SubmissionKind::Mail)
        };
        let planned: Vec<PlannedDelivery<'static>> = targets
            .into_iter()
            .map(|target_id| {
                plan_active_only(sessions, root_log.as_deref(), target_id, sub_kind, steer)
            })
            .collect();
        let initial_recipients: Vec<RecipientDelivery> =
            planned.iter().map(|p| p.delivery.clone()).collect();
        let (message_id, msg_seq) = if let Some(log) = &root_log {
            let (msg, _) = log.append_with_catchups(
                NewCoordinationMessage {
                    scope: scope.clone(),
                    from: self_sender,
                    kind: MessageKind::Broadcast,
                    wake: Vec::new(),
                    text: content.to_owned(),
                    ref_id: None,
                    recipients: initial_recipients,
                },
                false,
                |_| false,
            );
            (msg.id, Some(msg.seq))
        } else {
            (Uuid::now_v7().to_string(), None)
        };
        let payload = format!("[Board · {from_label}]\n{content}");
        let mut deliveries = Vec::with_capacity(planned.len());
        for item in planned {
            deliveries.push(
                deliver_one(
                    item,
                    root_log.as_deref(),
                    &message_id,
                    payload.clone(),
                    provenance(send_kind, Some(scope.clone()), Some(message_id.clone())),
                    false,
                )
                .await?,
            );
        }
        return Ok(SendReceipt {
            to: "all".into(),
            scope,
            message_id,
            seq: msg_seq,
            held: false,
            deliveries,
        });
    }

    if to == "team" {
        if let Some(team) = routes.team.as_ref() {
            let owner = routes
                .parent
                .clone()
                .ok_or_else(|| Error::InvalidInput("This team has no owner session.".into()))?;
            let record = TeamRosterRecord {
                owner_session_id: owner,
                team_id: team.id.clone(),
                name: team.name.clone(),
                roster: team.roster.clone(),
            };
            return send_team(
                jobs,
                sessions,
                root_log.as_deref(),
                routes,
                &record,
                to,
                content,
                false,
                wake,
                false,
                call_id,
            )
            .await;
        }
        match sessions.resolve_owned_team(&routes.session_id) {
            OwnedTeam::None => return Err(Error::InvalidInput("You are not in a team.".into())),
            OwnedTeam::One(record) => {
                return send_team(
                    jobs,
                    sessions,
                    root_log.as_deref(),
                    routes,
                    &record,
                    &record.team_id,
                    content,
                    steer,
                    wake,
                    true,
                    call_id,
                )
                .await;
            }
            OwnedTeam::Many(ids) => {
                return Err(Error::InvalidInput(format!(
                    "You own multiple teams ({}); specify the team id instead of \"team\".",
                    ids.join(", ")
                )));
            }
        }
    }

    if let Some(id) = team_id {
        let record = resolve_team_roster(sessions, root_log.as_deref(), &routes.session_id, id)
            .ok_or_else(|| Error::InvalidInput(format!("No team {id}")))?;
        return send_team(
            jobs,
            sessions,
            root_log.as_deref(),
            routes,
            &record,
            to,
            content,
            steer,
            wake,
            true,
            call_id,
        )
        .await;
    }

    let resolved_child_session = if let Some(id) = child_id {
        let (job, _) = jobs
            .child(id)
            .ok_or_else(|| Error::InvalidInput(format!("No agent {id}")))?;
        let JobKind::Child { session_id, .. } = &job.kind else {
            return Err(Error::InvalidInput(format!("No agent {id}")));
        };
        Some(session_id.clone())
    } else {
        named_child
    };

    if let Some(session_id) = resolved_child_session {
        let child = sessions.session(&session_id).await?;
        let (send_kind, sub_kind, msg_kind) = if steer {
            (SendKind::Steer, SubmissionKind::Steer, MessageKind::Steer)
        } else {
            (SendKind::Mail, SubmissionKind::Mail, MessageKind::Message)
        };
        let scope = RoomScope::Board;
        let child_label = root_log
            .as_ref()
            .map(|log| log.label_of(&session_id, to))
            .unwrap_or_else(|| to.to_owned());
        // Owner sends explicitly wake auto-paused children even when delivered as Mail.
        let planned = plan_target(
            TargetSession::Owned(child),
            session_id.clone(),
            child_label,
            sub_kind,
            steer,
            true,
        );
        let (message_id, msg_seq, catchups) = if let Some(log) = &root_log {
            let (msg, catchups) = log.append_with_catchups(
                NewCoordinationMessage {
                    scope: scope.clone(),
                    from: self_sender,
                    kind: msg_kind,
                    wake: Vec::new(),
                    text: content.to_owned(),
                    ref_id: None,
                    recipients: vec![planned.delivery.clone()],
                },
                false,
                |_| true,
            );
            (msg.id, Some(msg.seq), catchups)
        } else {
            (Uuid::now_v7().to_string(), None, HashMap::new())
        };
        let body = match catchups.get(&session_id) {
            Some(RecipientCatchup {
                board: (board_msgs, board_omitted),
                ..
            }) if !board_msgs.is_empty() => format!(
                "{}\n\n{content}",
                format_catchup(&RoomScope::Board, board_msgs, *board_omitted)
            ),
            _ => content.to_owned(),
        };
        let delivery = deliver_one(
            planned,
            root_log.as_deref(),
            &message_id,
            body,
            provenance(send_kind, Some(scope.clone()), Some(message_id.clone())),
            true,
        )
        .await?;
        return Ok(SendReceipt {
            to: to.to_owned(),
            scope,
            message_id,
            seq: msg_seq,
            held: false,
            deliveries: vec![delivery],
        });
    }

    if let Some(team) = &routes.team {
        if to == team.member {
            return Err(Error::InvalidInput(format!(
                "You are {to}; send to team or to parent."
            )));
        }
        if team.roster.iter().any(|entry| entry.name == to) {
            return Err(Error::InvalidInput(format!(
                "Direct teammate DMs are disabled. Use send(to: \"team\", wake: [\"{to}\"], message: ...) to reach {to} on the team channel."
            )));
        }
    }

    let mut message = format!(
        "No agent named {to}. Your subagents are agent_N; teams are team_N; broadcast is all"
    );
    if routes.parent.is_some() {
        message.push_str("; your parent is parent");
    }
    if let Some(team) = &routes.team {
        message.push_str("; your team channel is team (use wake: [\"name\"] for teammates: ");
        message.push_str(
            &team
                .roster
                .iter()
                .filter(|entry| entry.name != team.member)
                .map(|entry| entry.name.as_str())
                .collect::<Vec<_>>()
                .join(", "),
        );
        message.push(')');
    }
    message.push('.');
    Err(Error::InvalidInput(message))
}

#[allow(clippy::too_many_arguments)]
async fn send_team(
    sender_jobs: &JobRegistry,
    sessions: &SessionTable,
    root_log: Option<&CoordinationLog>,
    routes: &AgentRoutes,
    record: &TeamRosterRecord,
    to: &str,
    content: &str,
    steer: bool,
    wake: Option<Vec<String>>,
    is_owner: bool,
    call_id: Option<String>,
) -> Result<SendReceipt, Error> {
    let scope = RoomScope::Team {
        owner_session_id: record.owner_session_id.clone(),
        team_id: record.team_id.clone(),
        name: record.name.clone(),
    };
    let label = team_label(record.name.as_deref(), &record.team_id);

    // Optimistic conflict check: if a teammate has unread queued mail that arrived while it was
    // composing (and its session can receive mail mid-turn), hold back the potentially stale post
    // so the queued mail is delivered right below this tool result before resending.
    if !is_owner
        && sender_jobs.has_mail()
        && sender_jobs
            .host()
            .is_none_or(|host| host.can_steer_mid_turn())
    {
        return Ok(SendReceipt {
            to: to.to_owned(),
            scope,
            message_id: String::new(),
            seq: None,
            held: true,
            deliveries: Vec::new(),
        });
    }

    let from = resolve_self_sender(routes, root_log);
    let from_label = sender_name(&from).to_owned();
    let wake_list = wake.unwrap_or_default();

    // Agent with omitted/empty wake logs an FYI only (0 deliveries).
    if wake_list.is_empty() {
        let (message_id, msg_seq) = if let Some(log) = root_log {
            let msg = log.append_message(NewCoordinationMessage {
                scope: scope.clone(),
                from,
                kind: MessageKind::Message,
                wake: Vec::new(),
                text: content.to_owned(),
                ref_id: None,
                recipients: Vec::new(),
            });
            (msg.id, Some(msg.seq))
        } else {
            (Uuid::now_v7().to_string(), None)
        };
        if let Some(team_state) = sessions.team_state(&record.owner_session_id, &record.team_id) {
            team_state.bump();
        }
        return Ok(SendReceipt {
            to: to.to_owned(),
            scope,
            message_id,
            seq: msg_seq,
            held: false,
            deliveries: Vec::new(),
        });
    }

    let wake_all_team = wake_list.len() == 1 && wake_list[0] == "team";
    let targets: Vec<RosterEntry> = if wake_all_team {
        record
            .roster
            .iter()
            .filter(|entry| entry.session_id != routes.session_id)
            .cloned()
            .collect()
    } else {
        let mut seen = HashSet::new();
        let mut selected = Vec::with_capacity(wake_list.len());
        for name in &wake_list {
            let Some(entry) = record.roster.iter().find(|entry| &entry.name == name) else {
                let valid = record
                    .roster
                    .iter()
                    .map(|entry| entry.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(Error::InvalidInput(format!(
                    "Unknown team member \"{name}\" in {label}. Members: {valid}."
                )));
            };
            if entry.session_id == routes.session_id {
                continue;
            }
            if seen.insert(entry.session_id.clone()) {
                selected.push(entry.clone());
            }
        }
        selected
    };

    let (sub_kind, degrade_steer) = if is_owner && steer {
        (SubmissionKind::Steer, true)
    } else {
        (SubmissionKind::Mail, false)
    };
    let lift_stop = !wake_all_team && is_owner;
    let mut planned = Vec::with_capacity(targets.len());
    for entry in targets {
        // `wake: ["team"]` wakes all teammates (including Idle), matching explicit name wakes.
        let target = sessions.session(&entry.session_id).await?;
        planned.push(plan_target(
            TargetSession::Owned(target),
            entry.session_id,
            entry.name,
            sub_kind,
            degrade_steer,
            lift_stop,
        ));
    }

    let msg_kind = if is_owner && steer {
        MessageKind::Steer
    } else {
        MessageKind::Message
    };
    let initial_recipients: Vec<RecipientDelivery> =
        planned.iter().map(|p| p.delivery.clone()).collect();
    let (message_id, msg_seq, catchups) = if let Some(log) = root_log {
        let (msg, catchups) = log.append_with_catchups(
            NewCoordinationMessage {
                scope: scope.clone(),
                from,
                kind: msg_kind,
                wake: wake_list,
                text: content.to_owned(),
                ref_id: None,
                recipients: initial_recipients,
            },
            true,
            |_| true,
        );
        (msg.id, Some(msg.seq), catchups)
    } else {
        (Uuid::now_v7().to_string(), None, HashMap::new())
    };

    let mut deliveries = Vec::with_capacity(planned.len());
    for item in planned {
        let mut body = match msg_seq {
            Some(seq) => format!(
                "[#{seq} · # {label} · {from_label} -> @{}]\n{content}",
                item.delivery.label
            ),
            None => format!(
                "[# {label} · {from_label} -> @{}]\n{content}",
                item.delivery.label
            ),
        };
        if let Some(RecipientCatchup {
            team: (team_msgs, team_omitted),
            board: (board_msgs, board_omitted),
        }) = catchups.get(&item.delivery.session_id)
        {
            if !team_msgs.is_empty() {
                let catchup = format_catchup(&scope, team_msgs, *team_omitted);
                body = format!("{catchup}\n\n{body}");
            }
            if !board_msgs.is_empty() {
                let catchup = format_catchup(&RoomScope::Board, board_msgs, *board_omitted);
                body = format!("{catchup}\n\n{body}");
            }
        }
        let send_kind = if item.sub_kind == SubmissionKind::Steer {
            SendKind::Steer
        } else {
            SendKind::Mail
        };
        let provenance = SubmissionProvenance::Agent {
            session_id: routes.session_id.clone(),
            route: send_kind,
            name: Some(from_label.clone()),
            call_id: call_id.clone(),
            coordination_id: Some(message_id.clone()),
            room: Some(scope.clone()),
        };
        deliveries.push(deliver_one(item, root_log, &message_id, body, provenance, false).await?);
    }

    Ok(SendReceipt {
        to: to.to_owned(),
        scope,
        message_id,
        seq: msg_seq,
        held: false,
        deliveries,
    })
}
