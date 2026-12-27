//! Root-anchored append-only coordination sidecar log (`<root_dir>/coordination.jsonl`).

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

use crate::coordination::{
    CoordinationEvent, CoordinationMessage, CoordinationPage, CoordinationReceiptUpdate,
    CoordinationSnapshot, MessageKind, ParticipantRecord, RecipientDelivery, RecipientStatus,
    RoomScope, Sender,
};
use crate::error::Error;
use crate::store::Header;

pub(crate) const COORDINATION_FILE: &str = "coordination.jsonl";
pub(crate) const RESULT_PREVIEW_MAX_BYTES: usize = 4096;
pub(crate) const CATCHUP_MAX_MESSAGES: usize = 20;
pub(crate) const CATCHUP_MAX_BYTES: usize = 16 * 1024;

const EVENT_CHANNEL_CAPACITY: usize = 256;

/// One line in `coordination.jsonl`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub(crate) enum CoordinationLine {
    Participant(ParticipantRecord),
    Message(CoordinationMessage),
    Receipt(CoordinationReceiptUpdate),
    BoardCutoff {
        seq: u64,
    },
    Cursor {
        session_id: String,
        room_key: String,
        seq: u64,
    },
}

/// Inputs for appending a new coordination message.
pub(crate) struct NewCoordinationMessage {
    pub(crate) scope: RoomScope,
    pub(crate) from: Sender,
    pub(crate) kind: MessageKind,
    pub(crate) wake: Vec<String>,
    pub(crate) text: String,
    pub(crate) ref_id: Option<String>,
    pub(crate) recipients: Vec<RecipientDelivery>,
}

/// Unread team and board catch-up batches computed atomically for one queued recipient.
pub(crate) struct RecipientCatchup {
    pub(crate) team: (Vec<CoordinationMessage>, usize),
    pub(crate) board: (Vec<CoordinationMessage>, usize),
}

/// Path to the coordination sidecar log for a root session file.
fn coordination_path(session_path: &Path) -> PathBuf {
    session_path.with_extension("").join(COORDINATION_FILE)
}

fn now_ms() -> i64 {
    jiff::Timestamp::now().as_millisecond()
}

fn io_error(path: &Path, source: std::io::Error) -> Error {
    Error::Io {
        path: path.to_owned(),
        source,
    }
}

fn is_pending(status: &RecipientStatus) -> bool {
    matches!(
        status,
        RecipientStatus::Queued | RecipientStatus::QueuedAfterTurn
    )
}

fn truncate_utf8(text: &str, max_bytes: usize) -> (String, bool) {
    if text.len() <= max_bytes {
        return (text.to_owned(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    (text[..end].to_owned(), true)
}

struct State {
    next_seq: u64,
    board_since_seq: u64,
    participants: IndexMap<String, ParticipantRecord>,
    messages: Vec<CoordinationMessage>,
    message_index: HashMap<String, usize>,
    pending_by_submission: HashMap<String, (String, String)>,
    pending_by_job_ref: HashMap<String, (String, String)>,
    cursors: HashMap<(String, String), u64>,
    reserved_cursors: HashMap<String, Vec<(String, String, u64)>>,
    writer: Option<BufWriter<File>>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            next_seq: 1,
            board_since_seq: 0,
            participants: IndexMap::new(),
            messages: Vec::new(),
            message_index: HashMap::new(),
            pending_by_submission: HashMap::new(),
            pending_by_job_ref: HashMap::new(),
            cursors: HashMap::new(),
            reserved_cursors: HashMap::new(),
            writer: None,
        }
    }
}

impl State {
    fn apply_line(&mut self, line: CoordinationLine) {
        match line {
            CoordinationLine::Participant(participant) => {
                self.participants
                    .insert(participant.session_id.clone(), participant);
            }
            CoordinationLine::Message(message) => {
                self.next_seq = self.next_seq.max(message.seq.saturating_add(1));
                for recipient in &message.recipients {
                    if is_pending(&recipient.status) {
                        if let Some(sub_id) = &recipient.submission_id {
                            self.pending_by_submission.insert(
                                sub_id.clone(),
                                (message.id.clone(), recipient.session_id.clone()),
                            );
                        }
                        if let Some(msg_ref) = &recipient.message_ref {
                            self.pending_by_job_ref.insert(
                                msg_ref.clone(),
                                (message.id.clone(), recipient.session_id.clone()),
                            );
                        }
                    }
                }
                let idx = self.messages.len();
                self.message_index.insert(message.id.clone(), idx);
                self.messages.push(message);
            }
            CoordinationLine::Receipt(update) => {
                self.apply_receipt(&update);
            }
            CoordinationLine::BoardCutoff { seq } => {
                self.board_since_seq = self.board_since_seq.max(seq);
            }
            CoordinationLine::Cursor {
                session_id,
                room_key,
                seq,
            } => {
                self.cursors
                    .entry((session_id, room_key))
                    .and_modify(|current| *current = (*current).max(seq))
                    .or_insert(seq);
            }
        }
    }

    fn apply_receipt(&mut self, update: &CoordinationReceiptUpdate) {
        let Some(&idx) = self.message_index.get(&update.message_id) else {
            return;
        };
        let Some(message) = self.messages.get_mut(idx) else {
            return;
        };
        if let Some(recipient) = message
            .recipients
            .iter_mut()
            .find(|r| r.session_id == update.session_id)
        {
            recipient.status = update.status.clone();
            if !is_pending(&update.status) {
                if let Some(sub_id) = &recipient.submission_id {
                    self.pending_by_submission.remove(sub_id);
                }
                if let Some(msg_ref) = &recipient.message_ref {
                    self.pending_by_job_ref.remove(msg_ref);
                }
            }
        }
    }

    fn write_line(&mut self, path: &Path, line: &CoordinationLine) {
        if self.writer.is_none() {
            if let Some(parent) = path.parent()
                && let Err(error) = fs::create_dir_all(parent)
            {
                tracing::warn!(path = %parent.display(), %error, "failed to create coordination log directory");
                return;
            }
            match OpenOptions::new().create(true).append(true).open(path) {
                Ok(file) => self.writer = Some(BufWriter::new(file)),
                Err(error) => {
                    tracing::warn!(path = %path.display(), %error, "failed to open coordination log");
                    return;
                }
            }
        }
        let Some(writer) = self.writer.as_mut() else {
            return;
        };
        if let Err(error) = serde_json::to_writer(&mut *writer, line)
            .map_err(std::io::Error::from)
            .and_then(|()| writer.write_all(b"\n"))
            .and_then(|()| writer.flush())
        {
            tracing::warn!(path = %path.display(), %error, "failed to append coordination log line");
        }
    }

    fn append_message_in(
        &mut self,
        path: &Path,
        input: NewCoordinationMessage,
    ) -> CoordinationMessage {
        let (text, text_truncated) = if input.kind == MessageKind::Result {
            truncate_utf8(&input.text, RESULT_PREVIEW_MAX_BYTES)
        } else {
            (input.text, false)
        };
        let message = CoordinationMessage {
            seq: self.next_seq,
            id: uuid::Uuid::now_v7().to_string(),
            at_ms: now_ms(),
            scope: input.scope,
            from: input.from,
            kind: input.kind,
            wake: input.wake,
            text,
            text_truncated,
            ref_id: input.ref_id,
            recipients: input.recipients,
        };
        let line = CoordinationLine::Message(message.clone());
        self.write_line(path, &line);
        self.apply_line(line);
        message
    }

    fn record_receipt(
        &mut self,
        path: &Path,
        message_id: String,
        session_id: String,
        status: RecipientStatus,
    ) -> CoordinationReceiptUpdate {
        let update = CoordinationReceiptUpdate {
            message_id,
            session_id,
            status,
        };
        let line = CoordinationLine::Receipt(update.clone());
        self.write_line(path, &line);
        self.apply_line(line);
        update
    }

    fn effective_cursor(&self, session_id: &str, room_key: &str) -> u64 {
        let mut max_seq = self
            .cursors
            .get(&(session_id.to_owned(), room_key.to_owned()))
            .copied()
            .unwrap_or(0);
        for entries in self.reserved_cursors.values() {
            for (sid, rk, seq) in entries {
                if sid == session_id && rk == room_key {
                    max_seq = max_seq.max(*seq);
                }
            }
        }
        max_seq
    }

    fn unread_team_in(
        &self,
        session_id: &str,
        scope: &RoomScope,
        room_key: &str,
    ) -> (Vec<CoordinationMessage>, usize) {
        let cursor = self.effective_cursor(session_id, room_key);
        let matching: Vec<&CoordinationMessage> = self
            .messages
            .iter()
            .filter(|msg| {
                msg.seq > cursor
                    && msg.scope.matches_room(scope)
                    && !matches!(&msg.from, Sender::Agent { session_id: from, .. } if from == session_id)
            })
            .collect();
        cap_catchup(matching)
    }

    fn unread_wave_board_in(&self, session_id: &str) -> (Vec<CoordinationMessage>, usize) {
        let cursor = self
            .effective_cursor(session_id, "board")
            .max(self.board_since_seq);
        let matching: Vec<&CoordinationMessage> = self
            .messages
            .iter()
            .filter(|msg| {
                msg.seq > cursor
                    && msg.scope == RoomScope::Board
                    && msg.kind == MessageKind::Broadcast
                    && !matches!(&msg.from, Sender::Agent { session_id: from, .. } if from == session_id)
            })
            .collect();
        cap_catchup(matching)
    }

    fn commit_cursor(&mut self, path: &Path, session_id: String, room_key: String, seq: u64) {
        let key = (session_id.clone(), room_key.clone());
        let current = self.cursors.get(&key).copied().unwrap_or(0);
        if seq <= current {
            return;
        }
        self.cursors.insert(key, seq);
        self.write_line(
            path,
            &CoordinationLine::Cursor {
                session_id,
                room_key,
                seq,
            },
        );
    }

    fn snapshot(&self, root_session_id: &str, limit: Option<usize>) -> CoordinationSnapshot {
        let (messages, has_more) = match limit {
            Some(limit) if self.messages.len() > limit => {
                (self.messages[self.messages.len() - limit..].to_vec(), true)
            }
            _ => (self.messages.clone(), false),
        };
        CoordinationSnapshot {
            root_session_id: root_session_id.to_owned(),
            participants: self.participants.values().cloned().collect(),
            messages,
            has_more,
        }
    }

    fn history(&self, before_seq: Option<u64>, limit: usize) -> CoordinationPage {
        let matching: Vec<&CoordinationMessage> = self
            .messages
            .iter()
            .filter(|msg| before_seq.is_none_or(|b| msg.seq < b))
            .collect();
        let has_more = matching.len() > limit;
        let slice = if has_more {
            &matching[matching.len() - limit..]
        } else {
            &matching[..]
        };
        CoordinationPage {
            messages: slice.iter().copied().cloned().collect(),
            has_more,
        }
    }

    fn export_up_to(&self, cutoff_ms: Option<i64>) -> (Vec<CoordinationLine>, u64) {
        let mut lines = Vec::new();
        let mut referenced_sessions = HashSet::new();
        let mut message_lines = Vec::new();
        let mut max_exported_seq = 0u64;
        for message in &self.messages {
            if cutoff_ms.is_none_or(|cutoff| message.at_ms <= cutoff) {
                max_exported_seq = max_exported_seq.max(message.seq);
                if let Sender::Agent { session_id, .. } = &message.from {
                    referenced_sessions.insert(session_id.as_str());
                }
                for recipient in &message.recipients {
                    referenced_sessions.insert(recipient.session_id.as_str());
                }
                message_lines.push(CoordinationLine::Message(message.clone()));
            }
        }
        for participant in self.participants.values() {
            // Root participants belong to the source session; a fork records its own root on open.
            if participant.parent_session_id.is_none() {
                continue;
            }
            if cutoff_ms.is_none() || referenced_sessions.contains(participant.session_id.as_str())
            {
                lines.push(CoordinationLine::Participant(participant.clone()));
            }
        }
        lines.extend(message_lines);
        (lines, max_exported_seq)
    }
}

/// Root-anchored coordination sidecar log with in-memory projection and event fan-out.
pub(crate) struct CoordinationLog {
    root_session_id: String,
    path: PathBuf,
    state: Mutex<State>,
    events: broadcast::Sender<Arc<CoordinationEvent>>,
}

impl CoordinationLog {
    /// Opens an existing `coordination.jsonl` (if present) or initializes an empty log.
    pub(crate) fn open(root_session_id: String, root_session_path: &Path) -> Self {
        let path = coordination_path(root_session_path);
        let state = match load_state(&path) {
            Ok(state) => state,
            Err(error) => {
                tracing::warn!(path = %path.display(), %error, "starting empty coordination log");
                State::default()
            }
        };
        let (events, _) = broadcast::channel(EVENT_CHANNEL_CAPACITY);
        Self {
            root_session_id,
            path,
            state: Mutex::new(state),
            events,
        }
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<Arc<CoordinationEvent>> {
        self.events.subscribe()
    }

    fn emit(&self, event: CoordinationEvent) {
        let _ = self.events.send(Arc::new(event));
    }

    pub(crate) fn ensure_participant(&self, participant: ParticipantRecord) {
        let emit = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.participants.contains_key(&participant.session_id) {
                false
            } else {
                let line = CoordinationLine::Participant(participant.clone());
                state.write_line(&self.path, &line);
                state.apply_line(line);
                true
            }
        };
        if emit {
            self.emit(CoordinationEvent::Participant(participant));
        }
    }

    pub(crate) fn participant(&self, session_id: &str) -> Option<ParticipantRecord> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.participants.get(session_id).cloned()
    }

    pub(crate) fn label_of(&self, session_id: &str, fallback: &str) -> String {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .participants
            .get(session_id)
            .map(|p| p.label.clone())
            .unwrap_or_else(|| fallback.to_owned())
    }

    pub(crate) fn participants_by_label(&self, label: &str) -> Vec<(String, String)> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .participants
            .values()
            .filter(|p| p.label == label)
            .map(|p| (p.session_id.clone(), p.label.clone()))
            .collect()
    }

    pub(crate) fn participant_labels(&self) -> HashSet<String> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .participants
            .values()
            .map(|p| p.label.clone())
            .collect()
    }

    pub(crate) fn find_solo_child_by_label(
        &self,
        parent_session_id: &str,
        label: &str,
    ) -> Option<String> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut found: Option<String> = None;
        for participant in state.participants.values() {
            if participant.parent_session_id.as_deref() == Some(parent_session_id)
                && participant.team.is_none()
                && participant.label == label
            {
                if found.is_some() {
                    return None;
                }
                found = Some(participant.session_id.clone());
            }
        }
        found
    }

    pub(crate) fn find_team_scope(
        &self,
        team_id: &str,
        preferred_owner: &str,
    ) -> Option<RoomScope> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let mut fallback: Option<RoomScope> = None;
        for participant in state.participants.values() {
            if let Some(team) = &participant.team
                && team.team_id == team_id
            {
                let scope = RoomScope::Team {
                    owner_session_id: team.owner_session_id.clone(),
                    team_id: team.team_id.clone(),
                    name: team.name.clone(),
                };
                if team.owner_session_id == preferred_owner {
                    return Some(scope);
                }
                if fallback.is_none() {
                    fallback = Some(scope);
                }
            }
        }
        for message in &state.messages {
            if let RoomScope::Team {
                owner_session_id,
                team_id: msg_team_id,
                ..
            } = &message.scope
                && msg_team_id == team_id
            {
                if owner_session_id == preferred_owner {
                    return Some(message.scope.clone());
                }
                if fallback.is_none() {
                    fallback = Some(message.scope.clone());
                }
            }
        }
        fallback
    }

    pub(crate) fn team_members(
        &self,
        owner_session_id: &str,
        team_id: &str,
    ) -> Vec<ParticipantRecord> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .participants
            .values()
            .filter(|p| {
                p.team
                    .as_ref()
                    .is_some_and(|t| t.owner_session_id == owner_session_id && t.team_id == team_id)
            })
            .cloned()
            .collect()
    }

    pub(crate) fn has_message_with_ref(&self, kind: MessageKind, ref_id: &str) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .messages
            .iter()
            .any(|msg| msg.kind == kind && msg.ref_id.as_deref() == Some(ref_id))
    }

    pub(crate) fn record_participant(&self, participant: ParticipantRecord) {
        {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let line = CoordinationLine::Participant(participant.clone());
            state.write_line(&self.path, &line);
            state.apply_line(line);
        }
        self.emit(CoordinationEvent::Participant(participant));
    }

    pub(crate) fn append_message(&self, input: NewCoordinationMessage) -> CoordinationMessage {
        let message = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.append_message_in(&self.path, input)
        };
        self.emit(CoordinationEvent::Message(message.clone()));
        message
    }

    pub(crate) fn update_receipt_by_submission(
        &self,
        submission_id: &str,
        status: RecipientStatus,
    ) {
        let update = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if matches!(status, RecipientStatus::Delivered { .. })
                && let Some(entries) = state.reserved_cursors.remove(submission_id)
            {
                for (session_id, room_key, seq) in entries {
                    state.commit_cursor(&self.path, session_id, room_key, seq);
                }
            } else if matches!(status, RecipientStatus::Dropped) {
                state.reserved_cursors.remove(submission_id);
            }
            let Some((message_id, session_id)) =
                state.pending_by_submission.get(submission_id).cloned()
            else {
                return;
            };
            state.record_receipt(&self.path, message_id, session_id, status)
        };
        self.emit(CoordinationEvent::Receipt(update));
    }

    /// Settles pending receipts for `session_id` during recovery: consumed submissions become
    /// `Delivered`, submissions still in `keep_queued` remain pending, and all other pending
    /// submissions become `Dropped` (discarding their reserved cursors).
    pub(crate) fn settle_session_pending(
        &self,
        session_id: &str,
        consumed: &HashSet<String>,
        keep_queued: &HashSet<String>,
    ) {
        let updates = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let pending: Vec<(String, String)> = state
                .messages
                .iter()
                .flat_map(|msg| {
                    msg.recipients.iter().filter_map(|r| {
                        (r.session_id == session_id && is_pending(&r.status))
                            .then_some(r.submission_id.clone())
                            .flatten()
                            .map(|sub_id| (msg.id.clone(), sub_id))
                    })
                })
                .collect();
            let mut updates = Vec::new();
            let at_ms = now_ms();
            for (message_id, sub_id) in pending {
                let status = if consumed.contains(&sub_id) {
                    if let Some(entries) = state.reserved_cursors.remove(&sub_id) {
                        for (sid, room_key, seq) in entries {
                            state.commit_cursor(&self.path, sid, room_key, seq);
                        }
                    }
                    RecipientStatus::Delivered { at_ms }
                } else if keep_queued.contains(&sub_id) {
                    continue;
                } else {
                    state.reserved_cursors.remove(&sub_id);
                    RecipientStatus::Dropped
                };
                let update =
                    state.record_receipt(&self.path, message_id, session_id.to_owned(), status);
                updates.push(update);
            }
            updates
        };
        for update in updates {
            self.emit(CoordinationEvent::Receipt(update));
        }
    }

    pub(crate) fn update_receipt_by_job_ref(&self, message_ref: &str, status: RecipientStatus) {
        let update = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let Some((message_id, session_id)) = state.pending_by_job_ref.get(message_ref).cloned()
            else {
                return;
            };
            state.record_receipt(&self.path, message_id, session_id, status)
        };
        self.emit(CoordinationEvent::Receipt(update));
    }

    pub(crate) fn update_receipt(
        &self,
        message_id: &str,
        session_id: &str,
        status: RecipientStatus,
    ) {
        let update = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            state.record_receipt(
                &self.path,
                message_id.to_owned(),
                session_id.to_owned(),
                status,
            )
        };
        self.emit(CoordinationEvent::Receipt(update));
    }

    pub(crate) fn reserve_cursors(&self, submission_id: &str, entries: Vec<(String, String, u64)>) {
        if entries.is_empty() {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state
            .reserved_cursors
            .entry(submission_id.to_owned())
            .or_default()
            .extend(entries);
    }

    pub(crate) fn drop_reserved_cursors(&self, submission_id: &str) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.reserved_cursors.remove(submission_id);
    }

    pub(crate) fn rekey_submission(&self, old_id: &str, new_id: &str) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(cursors) = state.reserved_cursors.remove(old_id) {
            state.reserved_cursors.insert(new_id.to_owned(), cursors);
        }
        if let Some((message_id, session_id)) = state.pending_by_submission.remove(old_id) {
            if let Some(&idx) = state.message_index.get(&message_id)
                && let Some(message) = state.messages.get_mut(idx)
                && let Some(recipient) = message
                    .recipients
                    .iter_mut()
                    .find(|r| r.session_id == session_id)
            {
                recipient.submission_id = Some(new_id.to_owned());
            }
            state
                .pending_by_submission
                .insert(new_id.to_owned(), (message_id, session_id));
        }
    }

    /// Advances the internal wave cutoff so newly spawned children do not auto-inject older
    /// Board broadcasts. Session-wide Board history stays intact; emits no public event.
    pub(crate) fn advance_board_cutoff(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let cutoff = state.next_seq.saturating_sub(1);
        if cutoff > state.board_since_seq {
            let line = CoordinationLine::BoardCutoff { seq: cutoff };
            state.write_line(&self.path, &line);
            state.apply_line(line);
        }
    }

    /// Atomically computes unread team and board catch-ups for each queued recipient, appends
    /// `input`, and reserves cursors under a single lock so concurrent sends never duplicate
    /// catch-up blocks into a recipient's mailbox.
    pub(crate) fn append_with_catchups(
        &self,
        input: NewCoordinationMessage,
        include_team: bool,
        wants_board: impl Fn(&str) -> bool,
    ) -> (CoordinationMessage, HashMap<String, RecipientCatchup>) {
        let (message, catchups) = {
            let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            let room_key = input.scope.key();
            let is_board_scope = input.scope == RoomScope::Board;
            let mut catchups = HashMap::new();
            type CursorAdvance = (String, String, u64);
            let mut to_reserve: Vec<(String, Vec<CursorAdvance>)> = Vec::new();
            let next_seq = state.next_seq;
            for recipient in &input.recipients {
                let Some(sub_id) = recipient.submission_id.as_ref() else {
                    continue;
                };
                let team = if include_team {
                    state.unread_team_in(&recipient.session_id, &input.scope, &room_key)
                } else {
                    (Vec::new(), 0)
                };
                let board = if wants_board(&recipient.session_id) {
                    state.unread_wave_board_in(&recipient.session_id)
                } else {
                    (Vec::new(), 0)
                };
                let mut cursors = vec![(recipient.session_id.clone(), room_key.clone(), next_seq)];
                if !is_board_scope && let Some(last_board) = board.0.last() {
                    cursors.push((recipient.session_id.clone(), "board".into(), last_board.seq));
                }
                to_reserve.push((sub_id.clone(), cursors));
                catchups.insert(
                    recipient.session_id.clone(),
                    RecipientCatchup { team, board },
                );
            }
            let message = state.append_message_in(&self.path, input);
            for (sub_id, cursors) in to_reserve {
                state
                    .reserved_cursors
                    .entry(sub_id)
                    .or_default()
                    .extend(cursors);
            }
            (message, catchups)
        };
        self.emit(CoordinationEvent::Message(message.clone()));
        (message, catchups)
    }

    pub(crate) fn has_unread_team_messages(
        &self,
        session_id: &str,
        team_scope: &RoomScope,
    ) -> bool {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let room_key = team_scope.key();
        let cursor = state.effective_cursor(session_id, &room_key);
        state.messages.iter().any(|msg| {
            msg.seq > cursor
                && msg.scope.matches_room(team_scope)
                && !matches!(&msg.from, Sender::Agent { session_id: from, .. } if from == session_id)
        })
    }

    /// Reads unread `# team` messages for `session_id` and commits its cursor through the last
    /// returned message so a subsequent wake will not duplicate them.
    pub(crate) fn take_unread_team_messages(
        &self,
        session_id: &str,
        team_scope: &RoomScope,
    ) -> (Vec<CoordinationMessage>, usize) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let room_key = team_scope.key();
        let (msgs, omitted) = state.unread_team_in(session_id, team_scope, &room_key);
        if let Some(last) = msgs.last() {
            state.commit_cursor(&self.path, session_id.to_owned(), room_key, last.seq);
        }
        (msgs, omitted)
    }

    pub(crate) fn unread_wave_board_messages(
        &self,
        session_id: &str,
    ) -> (Vec<CoordinationMessage>, usize) {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.unread_wave_board_in(session_id)
    }

    pub(crate) fn snapshot(&self, limit: Option<usize>) -> CoordinationSnapshot {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.snapshot(&self.root_session_id, limit)
    }

    pub(crate) fn history(&self, before_seq: Option<u64>, limit: usize) -> CoordinationPage {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.history(before_seq, limit)
    }

    pub(crate) fn read_room_text(&self, scope: &RoomScope) -> String {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let header = scope.display_label();
        let matching: Vec<&CoordinationMessage> = state
            .messages
            .iter()
            .filter(|msg| match scope {
                RoomScope::Board => {
                    msg.scope == RoomScope::Board && msg.kind == MessageKind::Broadcast
                }
                RoomScope::Team { .. } => msg.scope.matches_room(scope),
            })
            .collect();
        if matching.is_empty() {
            return format!("{header}\n\n(no messages)");
        }
        let mut out = header;
        out.push_str("\n\n");
        for (idx, message) in matching.iter().enumerate() {
            if idx > 0 {
                out.push_str("\n\n");
            }
            let sender = match &message.from {
                Sender::User => "user",
                Sender::Agent { label, .. } => label.as_str(),
            };
            let _ = write!(
                out,
                "[#{}] {} ({:?}):\n{}",
                message.seq, sender, message.kind, message.text
            );
            if message.text_truncated {
                if let Some(ref_id) = &message.ref_id {
                    let _ = write!(out, "\n(truncated; ref: {ref_id})");
                } else {
                    out.push_str("\n(truncated)");
                }
            }
        }
        out
    }
}

fn cap_catchup(matching: Vec<&CoordinationMessage>) -> (Vec<CoordinationMessage>, usize) {
    let mut selected = Vec::new();
    let mut bytes = 0usize;
    for msg in matching.iter().rev() {
        let next_len = msg.text.len();
        if selected.len() >= CATCHUP_MAX_MESSAGES
            || (!selected.is_empty() && bytes.saturating_add(next_len) > CATCHUP_MAX_BYTES)
        {
            break;
        }
        bytes = bytes.saturating_add(next_len);
        selected.push((*msg).clone());
    }
    selected.reverse();
    let omitted = matching.len().saturating_sub(selected.len());
    (selected, omitted)
}

fn load_state(path: &Path) -> Result<State, Error> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(State::default());
        }
        Err(error) => return Err(io_error(path, error)),
    };
    let mut state = State::default();
    for (idx, raw) in BufReader::new(file).lines().enumerate() {
        let line = raw.map_err(|error| io_error(path, error))?;
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<CoordinationLine>(&line) {
            Ok(parsed) => state.apply_line(parsed),
            Err(error) => {
                tracing::warn!(
                    path = %path.display(),
                    line = idx + 1,
                    %error,
                    "skipping malformed line in coordination log"
                );
            }
        }
    }
    Ok(state)
}

fn read_root_id(root_session_path: &Path) -> Result<String, Error> {
    let file = File::open(root_session_path).map_err(|error| io_error(root_session_path, error))?;
    let mut line = String::new();
    BufReader::new(file)
        .read_line(&mut line)
        .map_err(|error| io_error(root_session_path, error))?;
    let header: Header =
        serde_json::from_str(&line).map_err(|error| Error::InvalidSessionHeader {
            path: root_session_path.to_owned(),
            message: format!("invalid session header: {error}"),
        })?;
    Ok(header.id)
}

/// Loads a root session's coordination snapshot directly from disk.
pub fn load_coordination(
    root_session_path: &Path,
    limit: Option<usize>,
) -> Result<CoordinationSnapshot, Error> {
    let root_session_id = read_root_id(root_session_path)?;
    let path = coordination_path(root_session_path);
    let state = load_state(&path)?;
    Ok(state.snapshot(&root_session_id, limit))
}

/// Pages a root session's coordination history directly from disk.
pub fn load_coordination_history(
    root_session_path: &Path,
    before_seq: Option<u64>,
    limit: usize,
) -> Result<CoordinationPage, Error> {
    let _ = read_root_id(root_session_path)?;
    let path = coordination_path(root_session_path);
    let state = load_state(&path)?;
    Ok(state.history(before_seq, limit))
}

/// Copies coordination history up to `cutoff_ms` from `source_session_path` to
/// `target_session_path` and appends a `BoardCutoff` so the fork starts a fresh wave.
pub(crate) fn copy_for_fork(
    source_session_path: &Path,
    target_session_path: &Path,
    cutoff_ms: Option<i64>,
) -> Result<(), Error> {
    let source = coordination_path(source_session_path);
    if !source.exists() {
        return Ok(());
    }
    let state = load_state(&source)?;
    let (mut lines, max_exported_seq) = state.export_up_to(cutoff_ms);
    if max_exported_seq > 0 {
        lines.push(CoordinationLine::BoardCutoff {
            seq: max_exported_seq,
        });
    }
    let target = coordination_path(target_session_path);
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent).map_err(|error| io_error(parent, error))?;
    }
    let mut out = BufWriter::new(File::create(&target).map_err(|error| io_error(&target, error))?);
    for line in &lines {
        serde_json::to_writer(&mut out, line)
            .map_err(|error| io_error(&target, std::io::Error::other(error)))?;
        out.write_all(b"\n")
            .map_err(|error| io_error(&target, error))?;
    }
    out.flush().map_err(|error| io_error(&target, error))?;
    Ok(())
}

fn remap_scope(scope: &mut RoomScope, remap_id: &impl Fn(&str) -> String) {
    match scope {
        RoomScope::Board => {}
        RoomScope::Team {
            owner_session_id, ..
        } => {
            *owner_session_id = remap_id(owner_session_id);
        }
    }
}

fn remap_room_key(room_key: &str, remap_id: &impl Fn(&str) -> String) -> String {
    if let Some(rest) = room_key.strip_prefix("team:")
        && let Some((owner, team_id)) = rest.split_once(':')
    {
        return format!("team:{}:{team_id}", remap_id(owner));
    }
    room_key.to_owned()
}

/// Remaps session IDs inside a packed `coordination.jsonl`, leaving unmapped pre-fork IDs intact.
pub(crate) fn remap_coordination_jsonl(
    bytes: &[u8],
    remap_id: impl Fn(&str) -> String,
) -> Result<Vec<u8>, Error> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| Error::InvalidInput(format!("invalid coordination log UTF-8: {error}")))?;
    let mut out = Vec::with_capacity(bytes.len());
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let Ok(mut parsed) = serde_json::from_str::<CoordinationLine>(line) else {
            continue;
        };
        match &mut parsed {
            CoordinationLine::Participant(participant) => {
                participant.session_id = remap_id(&participant.session_id);
                if let Some(parent) = &mut participant.parent_session_id {
                    *parent = remap_id(parent);
                }
                if let Some(team) = &mut participant.team {
                    team.owner_session_id = remap_id(&team.owner_session_id);
                }
            }
            CoordinationLine::Message(message) => {
                remap_scope(&mut message.scope, &remap_id);
                if let Sender::Agent { session_id, .. } = &mut message.from {
                    *session_id = remap_id(session_id);
                }
                for recipient in &mut message.recipients {
                    recipient.session_id = remap_id(&recipient.session_id);
                }
            }
            CoordinationLine::Receipt(update) => {
                update.session_id = remap_id(&update.session_id);
            }
            CoordinationLine::BoardCutoff { .. } => {}
            CoordinationLine::Cursor {
                session_id,
                room_key,
                ..
            } => {
                *session_id = remap_id(session_id);
                *room_key = remap_room_key(room_key, &remap_id);
            }
        }
        serde_json::to_writer(&mut out, &parsed).map_err(|error| {
            Error::InvalidInput(format!("failed to encode coordination line: {error}"))
        })?;
        out.push(b'\n');
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncates_result_preview_on_utf8_boundary_and_commits_reserved_cursors() {
        let dir = tempfile::tempdir().unwrap();
        let root_path = dir.path().join("root.jsonl");
        let log = CoordinationLog::open("root".into(), &root_path);
        let big = "é".repeat(RESULT_PREVIEW_MAX_BYTES);
        let msg = log.append_message(NewCoordinationMessage {
            scope: RoomScope::Board,
            from: Sender::Agent {
                session_id: "c1".into(),
                job_id: Some("agent_1".into()),
                label: "worker".into(),
            },
            kind: MessageKind::Result,
            wake: Vec::new(),
            text: big,
            ref_id: Some("agent_1".into()),
            recipients: vec![RecipientDelivery {
                session_id: "root".into(),
                label: "main".into(),
                submission_id: Some("sub-1".into()),
                message_ref: None,
                status: RecipientStatus::Queued,
            }],
        });
        assert!(msg.text_truncated);
        assert!(msg.text.len() <= RESULT_PREVIEW_MAX_BYTES);
        assert_eq!(msg.ref_id.as_deref(), Some("agent_1"));

        // Non-broadcast result is not included in board broadcast catch-up.
        assert!(log.unread_wave_board_messages("c2").0.is_empty());

        let bcast = log.append_message(NewCoordinationMessage {
            scope: RoomScope::Board,
            from: Sender::Agent {
                session_id: "c1".into(),
                job_id: Some("agent_1".into()),
                label: "worker".into(),
            },
            kind: MessageKind::Broadcast,
            wake: Vec::new(),
            text: "heads up".into(),
            ref_id: None,
            recipients: vec![RecipientDelivery {
                session_id: "c2".into(),
                label: "peer".into(),
                submission_id: Some("sub-2".into()),
                message_ref: None,
                status: RecipientStatus::Queued,
            }],
        });

        // Self-post excluded; peer sees board broadcast.
        let (peer_unread, omitted) = log.unread_wave_board_messages("c2");
        assert_eq!(peer_unread.len(), 1);
        assert_eq!(omitted, 0);
        let (self_unread, _) = log.unread_wave_board_messages("c1");
        assert!(self_unread.is_empty());

        // Reserving a cursor suppresses duplicate catch-up while the delivery is queued;
        // dropping the reservation restores visibility if the queued delivery is aborted.
        log.reserve_cursors("sub-2", vec![("c2".into(), "board".into(), bcast.seq)]);
        assert!(log.unread_wave_board_messages("c2").0.is_empty());
        log.drop_reserved_cursors("sub-2");
        assert_eq!(log.unread_wave_board_messages("c2").0.len(), 1);

        log.reserve_cursors("sub-2", vec![("c2".into(), "board".into(), bcast.seq)]);
        assert!(log.unread_wave_board_messages("c2").0.is_empty());
        log.update_receipt_by_submission("sub-2", RecipientStatus::Delivered { at_ms: 42 });
        assert!(log.unread_wave_board_messages("c2").0.is_empty());

        // Reloading preserves receipt and cursor.
        let reloaded = CoordinationLog::open("root".into(), &root_path);
        let snap = reloaded.snapshot(None);
        assert_eq!(
            snap.messages[1].recipients[0].status,
            RecipientStatus::Delivered { at_ms: 42 }
        );
        assert!(reloaded.unread_wave_board_messages("c2").0.is_empty());
    }

    #[test]
    fn rekey_submission_clears_pending_on_settlement() {
        let dir = tempfile::tempdir().unwrap();
        let root_path = dir.path().join("root.jsonl");
        let log = CoordinationLog::open("root".into(), &root_path);
        log.append_message(NewCoordinationMessage {
            scope: RoomScope::Board,
            from: Sender::User,
            kind: MessageKind::FollowUp,
            wake: vec!["c1".into()],
            text: "ping".into(),
            ref_id: None,
            recipients: vec![RecipientDelivery {
                session_id: "c1".into(),
                label: "worker".into(),
                submission_id: Some("old-sub".into()),
                message_ref: None,
                status: RecipientStatus::Queued,
            }],
        });
        log.rekey_submission("old-sub", "new-sub");
        log.update_receipt_by_submission("new-sub", RecipientStatus::Delivered { at_ms: 99 });
        let state = log.state.lock().unwrap();
        assert!(state.pending_by_submission.is_empty());
        assert_eq!(
            state.messages[0].recipients[0].status,
            RecipientStatus::Delivered { at_ms: 99 }
        );
        assert_eq!(
            state.messages[0].recipients[0].submission_id.as_deref(),
            Some("new-sub")
        );
    }

    #[test]
    fn remap_rewrites_known_ids_and_team_keys() {
        let lines = vec![
            CoordinationLine::Message(CoordinationMessage {
                seq: 1,
                id: "m1".into(),
                at_ms: 10,
                scope: RoomScope::Team {
                    owner_session_id: "a".into(),
                    team_id: "team_1".into(),
                    name: Some("audit".into()),
                },
                from: Sender::Agent {
                    session_id: "a".into(),
                    job_id: None,
                    label: "a".into(),
                },
                kind: MessageKind::Message,
                wake: Vec::new(),
                text: "hi".into(),
                text_truncated: false,
                ref_id: None,
                recipients: vec![RecipientDelivery {
                    session_id: "pre-fork".into(),
                    label: "old".into(),
                    submission_id: None,
                    message_ref: None,
                    status: RecipientStatus::SkippedStopped,
                }],
            }),
            CoordinationLine::Cursor {
                session_id: "a".into(),
                room_key: "team:a:team_1".into(),
                seq: 1,
            },
        ];
        let mut raw = Vec::new();
        for line in lines {
            serde_json::to_writer(&mut raw, &line).unwrap();
            raw.push(b'\n');
        }
        let remapped = remap_coordination_jsonl(&raw, |id| match id {
            "a" => "z-new".into(),
            "b" => "m-new".into(),
            other => other.to_owned(),
        })
        .unwrap();
        let parsed: Vec<CoordinationLine> = std::str::from_utf8(&remapped)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        match &parsed[0] {
            CoordinationLine::Message(msg) => {
                assert_eq!(
                    msg.scope,
                    RoomScope::Team {
                        owner_session_id: "z-new".into(),
                        team_id: "team_1".into(),
                        name: Some("audit".into()),
                    }
                );
                assert_eq!(msg.recipients[0].session_id, "pre-fork");
            }
            other => panic!("expected message, got {other:?}"),
        }
        match &parsed[1] {
            CoordinationLine::Cursor {
                session_id,
                room_key,
                ..
            } => {
                assert_eq!(session_id, "z-new");
                assert_eq!(room_key, "team:z-new:team_1");
            }
            other => panic!("expected cursor, got {other:?}"),
        }
    }
}
