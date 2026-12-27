//! Team coordination and the fixed instructions shared by its member sessions.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::watch;

use super::children::SessionTable;
use super::coordination_log::CoordinationLog;
use crate::coordination::RoomScope;
use crate::jobs::Namespace;
use crate::store::TeamLink;

/// Live coordination state of one team, shared by its member sessions in this process.
pub(crate) struct TeamState {
    id: String,
    /// Member session ids, roster order.
    members: Vec<String>,
    waits: Mutex<Waits>,
    changed: watch::Sender<u64>,
}

#[derive(Default)]
struct Waits {
    waiting: HashSet<String>,
    failed: HashSet<String>,
    reviving: HashSet<String>,
}

/// A member's handle for `wait`.
pub(crate) struct TeamSeat {
    pub(crate) team: Arc<TeamState>,
    pub(crate) member: String,
    pub(crate) sessions: Arc<SessionTable>,
    pub(crate) room: Option<(Arc<CoordinationLog>, RoomScope, String)>,
}

pub(crate) enum TeamWaitOutcome {
    Active,
    Catchup { label: String, block: String },
    AllIdle { catchup: Option<String> },
    MutualWait(String),
}

impl TeamSeat {
    fn take_catchup(&self) -> Option<(String, String)> {
        let (log, scope, label) = self.room.as_ref()?;
        let (msgs, omitted) = log.take_unread_team_messages(&self.member, scope);
        if msgs.is_empty() {
            return None;
        }
        Some((
            label.clone(),
            super::coordination::format_catchup(scope, &msgs, omitted),
        ))
    }

    pub(crate) fn poll_wait(&self, guard: &mut Option<WaitGuard>) -> TeamWaitOutcome {
        guard.get_or_insert_with(|| self.team.enter_wait(&self.member));
        loop {
            let has_unread_team = self
                .room
                .as_ref()
                .is_some_and(|(log, scope, _)| log.has_unread_team_messages(&self.member, scope));
            match self
                .team
                .wait_state(&self.member, &self.sessions, has_unread_team)
            {
                TeamWaitState::Active => return TeamWaitOutcome::Active,
                TeamWaitState::UnreadCatchup => {
                    // If another path drained the catch-up concurrently, re-evaluate immediately
                    // so we do not miss a MutualWait or AllIdle transition.
                    if let Some((label, block)) = self.take_catchup() {
                        return TeamWaitOutcome::Catchup { label, block };
                    }
                }
                TeamWaitState::MutualWait => {
                    if let Some((label, block)) = self.take_catchup() {
                        return TeamWaitOutcome::Catchup { label, block };
                    }
                    return TeamWaitOutcome::MutualWait(mutual_wait(self.team.id()));
                }
                TeamWaitState::AllIdle => {
                    return TeamWaitOutcome::AllIdle {
                        catchup: self.take_catchup().map(|(_, block)| block),
                    };
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TeamWaitState {
    Active,
    /// No teammate is actively working or running a child subagent, and this waiter has unread
    /// `# team` messages (such as an FYI posted before a teammate went idle).
    UnreadCatchup,
    /// Two or more running teammates are simultaneously waiting on each other.
    MutualWait,
    /// Only this member is waiting; every other teammate is idle or paused with nothing pending.
    AllIdle,
}

pub(crate) struct WaitGuard {
    team: Arc<TeamState>,
    member: String,
}

pub(crate) struct ReviveGuard {
    team: Arc<TeamState>,
    member: String,
}

impl TeamState {
    pub(crate) fn new(link: &TeamLink) -> Self {
        Self {
            id: link.id.clone(),
            members: link
                .roster
                .iter()
                .map(|entry| entry.session_id.clone())
                .collect(),
            waits: Mutex::new(Waits::default()),
            changed: watch::Sender::new(0),
        }
    }

    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    pub(crate) fn bump(&self) {
        self.changed
            .send_modify(|value| *value = value.wrapping_add(1));
    }

    pub(crate) fn enter_wait(self: &Arc<Self>, member: &str) -> WaitGuard {
        self.waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .waiting
            .insert(member.to_owned());
        self.bump();
        WaitGuard {
            team: self.clone(),
            member: member.to_owned(),
        }
    }

    pub(crate) fn begin_revive(self: &Arc<Self>, member: &str) -> ReviveGuard {
        self.waits
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .reviving
            .insert(member.to_owned());
        self.bump();
        ReviveGuard {
            team: self.clone(),
            member: member.to_owned(),
        }
    }

    pub(crate) fn wait_state(
        &self,
        member: &str,
        sessions: &SessionTable,
        has_unread_team: bool,
    ) -> TeamWaitState {
        let waiting = {
            let mut waits = self.waits.lock().unwrap_or_else(PoisonError::into_inner);
            if waits.failed.remove(member) {
                return TeamWaitState::MutualWait;
            }
            if !waits.reviving.is_empty() {
                return TeamWaitState::Active;
            }
            waits.waiting.clone()
        };
        if !waiting.contains(member) {
            return TeamWaitState::Active;
        }
        let mut all_peer_quiet = true;
        let mut all_fully_quiet = true;
        for id in &self.members {
            let Some(session) = sessions.live(id) else {
                continue;
            };
            let activity = *session.hooks.activity.borrow();
            let jobs = &session.hooks.tools.runner.jobs;
            let running = jobs.running_admitted(None);
            let has_running_children = running.iter().any(|job| job.ns == Namespace::Agent);
            let has_running_bg = running.iter().any(|job| job.ns != Namespace::Agent);
            let peer_quiet = activity.maintenance.is_none()
                && (!activity.running || waiting.contains(id))
                && !(session.hooks.may_deliver() && jobs.has_pending())
                && !has_running_children;
            if !peer_quiet {
                all_peer_quiet = false;
                all_fully_quiet = false;
                break;
            }
            if has_running_bg {
                all_fully_quiet = false;
            }
        }
        if !all_peer_quiet {
            return TeamWaitState::Active;
        }
        let mut waits = self.waits.lock().unwrap_or_else(PoisonError::into_inner);
        let other_waiters: Vec<String> = waits
            .waiting
            .iter()
            .filter(|id| id.as_str() != member)
            .cloned()
            .collect();
        if all_fully_quiet && other_waiters.is_empty() {
            return TeamWaitState::AllIdle;
        }
        if has_unread_team {
            return TeamWaitState::UnreadCatchup;
        }
        if !all_fully_quiet {
            return TeamWaitState::Active;
        }
        waits.failed.extend(other_waiters);
        drop(waits);
        self.bump();
        TeamWaitState::MutualWait
    }
}

impl Drop for WaitGuard {
    fn drop(&mut self) {
        {
            let mut waits = self
                .team
                .waits
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            waits.waiting.remove(&self.member);
            waits.failed.remove(&self.member);
        }
        self.team.bump();
    }
}

impl Drop for ReviveGuard {
    fn drop(&mut self) {
        {
            let mut waits = self
                .team
                .waits
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            waits.reviving.remove(&self.member);
        }
        self.team.bump();
    }
}

pub(crate) fn mutual_wait(team: &str) -> String {
    format!(
        "Mutual wait: every running member of {team} is waiting and nothing is pending, so no one can reply. Send what you need with send, or finish with your result."
    )
}

pub(crate) fn section(link: &TeamLink) -> String {
    let name = link
        .name
        .as_ref()
        .map_or_else(String::new, |name| format!(" ({name})"));
    let channel = link.name.as_deref().unwrap_or(&link.id);
    let mut parts = vec![format!("You are {} in {}{name}.", link.member, link.id)];
    if !link.charter.trim().is_empty() {
        parts.push(link.charter.clone());
    }
    if let Some(brief) = &link.brief
        && !brief.trim().is_empty()
    {
        parts.push(format!("Your brief: {brief}"));
    }
    let mut roster = String::from("Roster:");
    for entry in &link.roster {
        roster.push_str("\n- ");
        roster.push_str(&entry.name);
        if entry.name == link.member {
            roster.push_str(" (you)");
        }
        if !entry.description.is_empty() {
            roster.push_str(": ");
            roster.push_str(&entry.description);
        }
    }
    parts.push(roster);
    parts.push(format!(
        "- `# {channel}` (`send(to: \"team\", ...)`): omit `wake` for FYIs (delivered on catch-up); pass `wake: [\"name\"]` to wake specific teammates or `wake: [\"team\"]` to wake all teammates.\n- Runs started by a teammate's wake stay inside the team; call `send(to: \"parent\", ...)` when you have a result or escalation for your parent.\n- End your turn (go Idle) when waiting for future handoffs; use `wait` only when blocked mid-task on an immediate reply."
    ));
    parts.join("\n\n")
}
