//! Shared steering and follow-up input queues with signal notification and two-phase ACK.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::message::{AgentMessage, QueuedMessage};
use crate::tool::SteerSignal;

/// How many queued messages one drain point takes.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize, specta::Type,
)]
#[serde(rename_all = "kebab-case")]
pub enum QueueMode {
    All,
    #[default]
    OneAtATime,
}

/// A withdrawn input and its position in the original queue.
pub struct RemovedQueued {
    message: QueuedMessage,
    steering: bool,
    behind: usize,
}

impl RemovedQueued {
    pub fn message(&self) -> &QueuedMessage {
        &self.message
    }
}

struct QueueState {
    steering: VecDeque<QueuedMessage>,
    follow_up: VecDeque<QueuedMessage>,
}

/// Thread-safe steering and follow-up queues shared between an [`crate::Agent`] and
/// external drivers or tool hosts.
///
/// `steer_pending` is true if and only if the steering queue is non-empty (it reflects
/// user/host steers queued here, never `LoopHooks::steering` job deliveries).
pub struct InputQueue {
    state: Mutex<QueueState>,
    steering_mode: QueueMode,
    follow_up_mode: QueueMode,
    /// True iff `state.steering` is non-empty; always updated under `state` lock.
    steer_pending: watch::Sender<bool>,
}

impl InputQueue {
    pub fn new(steering_mode: QueueMode, follow_up_mode: QueueMode) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(QueueState {
                steering: VecDeque::new(),
                follow_up: VecDeque::new(),
            }),
            steering_mode,
            follow_up_mode,
            steer_pending: watch::channel(false).0,
        })
    }

    /// Locks the queue state, recovering from a poisoned lock (no invariant spans a panic).
    fn lock(&self) -> MutexGuard<'_, QueueState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn sync_steer(&self, state: &QueueState) {
        let pending = !state.steering.is_empty();
        self.steer_pending.send_if_modified(|value| {
            let changed = *value != pending;
            *value = pending;
            changed
        });
    }

    fn drain_mode(queue: &mut VecDeque<QueuedMessage>, mode: QueueMode) -> Vec<QueuedMessage> {
        match mode {
            QueueMode::All => queue.drain(..).collect(),
            QueueMode::OneAtATime => queue.pop_front().into_iter().collect(),
        }
    }

    /// Queues a steering message and raises the steer signal until the steering queue empties.
    pub fn steer(&self, message: QueuedMessage) {
        let mut state = self.lock();
        state.steering.push_back(message);
        self.sync_steer(&state);
    }

    /// Queues a follow-up message processed only when a run would otherwise end.
    pub fn follow_up(&self, message: QueuedMessage) {
        self.lock().follow_up.push_back(message);
    }

    /// Ids of the queued steering, then follow-up messages that carry one.
    pub fn queued_ids(&self) -> Vec<String> {
        let state = self.lock();
        state
            .steering
            .iter()
            .chain(&state.follow_up)
            .filter_map(|m| m.id.clone())
            .collect()
    }

    /// The queued steering and follow-up messages, in delivery order.
    pub fn queued(&self) -> (Vec<AgentMessage>, Vec<AgentMessage>) {
        let state = self.lock();
        (
            state.steering.iter().map(|m| m.message.clone()).collect(),
            state.follow_up.iter().map(|m| m.message.clone()).collect(),
        )
    }

    /// Whether both the steering and follow-up queues are empty.
    pub fn is_empty(&self) -> bool {
        let state = self.lock();
        state.steering.is_empty() && state.follow_up.is_empty()
    }

    /// Removes an input, returning a token that can restore it to this queue. For
    /// rollback, serialize producers and other removals on that queue; consumers
    /// may still drain the front.
    pub fn remove_queued(&self, id: &str) -> Option<RemovedQueued> {
        let mut state = self.lock();
        let is = |m: &QueuedMessage| m.id.as_deref() == Some(id);
        if let Some(at) = state.steering.iter().position(is) {
            let behind = state.steering.len() - at - 1;
            let message = state.steering.remove(at)?;
            self.sync_steer(&state);
            return Some(RemovedQueued {
                message,
                steering: true,
                behind,
            });
        }
        let at = state.follow_up.iter().position(is)?;
        let behind = state.follow_up.len() - at - 1;
        let message = state.follow_up.remove(at)?;
        Some(RemovedQueued {
            message,
            steering: false,
            behind,
        })
    }

    /// Restores a removed message relative to the surviving suffix of its original
    /// queue. See `remove_queued` for the serialization required during rollback.
    pub fn restore_queued(&self, removed: RemovedQueued) {
        let RemovedQueued {
            message,
            steering,
            behind,
        } = removed;
        let mut state = self.lock();
        let queue = if steering {
            &mut state.steering
        } else {
            &mut state.follow_up
        };
        queue.insert(queue.len().saturating_sub(behind), message);
        if steering {
            self.sync_steer(&state);
        }
    }

    /// Takes the next messages of the steering (`true`) or follow-up queue per its mode.
    /// Draining the last steering message clears the steer signal under the same lock.
    pub(crate) fn take_queued(&self, steering: bool) -> Vec<QueuedMessage> {
        let mut state = self.lock();
        if steering {
            let taken = Self::drain_mode(&mut state.steering, self.steering_mode);
            self.sync_steer(&state);
            taken
        } else {
            Self::drain_mode(&mut state.follow_up, self.follow_up_mode)
        }
    }

    /// What a run started from idle begins with: the next steering messages per the
    /// steering mode, else the next follow-ups per the follow-up mode. The rest stay
    /// queued for later drain points.
    pub fn take_next_input(&self) -> Vec<QueuedMessage> {
        let mut state = self.lock();
        if !state.steering.is_empty() {
            let taken = Self::drain_mode(&mut state.steering, self.steering_mode);
            self.sync_steer(&state);
            taken
        } else {
            Self::drain_mode(&mut state.follow_up, self.follow_up_mode)
        }
    }

    /// Clones the next steering messages per `steering_mode` without removing them.
    /// Pair with [`ack_steering_ids`](Self::ack_steering_ids) for two-phase delivery.
    pub fn peek_steering(&self) -> Vec<QueuedMessage> {
        let state = self.lock();
        match self.steering_mode {
            QueueMode::All => state.steering.iter().cloned().collect(),
            QueueMode::OneAtATime => state.steering.front().cloned().into_iter().collect(),
        }
    }

    /// Removes and returns queued steering messages whose `id` matches any entry in `ids`,
    /// preserving queue order and updating `steer_pending`.
    pub fn ack_steering_ids(&self, ids: &[String]) -> Vec<QueuedMessage> {
        if ids.is_empty() {
            return Vec::new();
        }
        let mut state = self.lock();
        let mut acked = Vec::new();
        let mut idx = 0;
        while idx < state.steering.len() {
            let matches = state.steering[idx]
                .id
                .as_deref()
                .is_some_and(|id| ids.iter().any(|target| target == id));
            if matches {
                if let Some(message) = state.steering.remove(idx) {
                    acked.push(message);
                }
            } else {
                idx += 1;
            }
        }
        if !acked.is_empty() {
            self.sync_steer(&state);
        }
        acked
    }

    /// A reactive signal that is true iff steering messages are queued.
    pub fn steer_signal(&self) -> SteerSignal {
        SteerSignal(self.steer_pending.subscribe())
    }
}
