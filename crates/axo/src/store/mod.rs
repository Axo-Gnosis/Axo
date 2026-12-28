//! Durable sessions: the entry format, the storage seam with its JSONL
//! default, and context projection.

mod entry;
mod jsonl;
mod project;

use std::path::Path;

use async_trait::async_trait;
use axo_agent::AgentMessage;
use axo_ai::{Message, Usage};

pub(crate) use entry::present;
pub use entry::{
    ChangeCause, CompactionReason, ContextReplacement, Entry, EntryBase, EntryId, FORMAT_VERSION,
    Header, ModeRestore, NameSource, ReplySetup, RosterEntry, RunOutcome, SeqEntry, SessionInfo,
    SpawnLink, StepItem, StepStatus, SubmissionKind, SubmittedCustom, TIMESTAMP_FORMAT, TeamLink,
    TeamRef,
};
pub use jsonl::JsonlStore;
pub(crate) use jsonl::parse as parse_journal;
pub(crate) use project::{BRANCH_SUMMARY_TYPE, COMPACTION_SUMMARY_TYPE, path_to};
pub use project::{ProjectedDriverState, ProjectedSource, Projection, project};

use crate::error::Error;

const DEFAULT_PAGE_LIMIT: u32 = 256;
const MAX_PAGE_LIMIT: u32 = 1024;

pub(crate) fn page_limit(limit: Option<u32>) -> usize {
    limit.unwrap_or(DEFAULT_PAGE_LIMIT).clamp(1, MAX_PAGE_LIMIT) as usize
}

pub(crate) fn page_range(
    entries: &[SeqEntry],
    after: Option<u64>,
    limit: usize,
) -> (std::ops::Range<usize>, bool) {
    let start = after.map_or(0, |seq| entries.partition_point(|entry| entry.seq <= seq));
    let end = start.saturating_add(limit).min(entries.len());
    (start..end, end < entries.len())
}

/// Assistant-message usage after a run's start, excluding maintenance and derived totals.
pub(crate) fn run_usage(entries: &[SeqEntry], run_id: &str) -> Usage {
    let Some(start) = entries
        .iter()
        .position(|seq| matches!(&*seq.entry, Entry::RunStart { run_id: id, .. } if id == run_id))
    else {
        return Usage::default();
    };
    let mut usage = Usage::default();
    for seq in &entries[start + 1..] {
        match &*seq.entry {
            Entry::RunStart { .. } => break,
            Entry::RunEnd { run_id: id, .. } if id == run_id => break,
            Entry::Message {
                message: AgentMessage::Llm(Message::Assistant(message)),
                ..
            } => usage += &message.usage,
            _ => {}
        }
    }
    usage
}

/// Where session files live. [`JsonlStore`] is the default; a host may supply its own.
#[async_trait]
pub trait SessionStore: Send + Sync {
    /// A writer for a new session. A fork (header with `parent_session`) must exist
    /// immediately. Otherwise storage may be lazy, but the journal must be readable
    /// by the end of the first `submission`, non-system `message`, `child_start` or
    /// `file_restore` append.
    async fn create(&self, header: Header) -> Result<Box<dyn SessionWriter>, Error>;

    /// Opens an existing session for writing. Holds the single-writer lock
    /// for the writer's lifetime; a second writer gets [`Error::SessionBusy`].
    async fn open_write(
        &self,
        path: &Path,
    ) -> Result<(Header, Vec<SeqEntry>, Box<dyn SessionWriter>), Error>;

    /// Reads a session without locking it.
    async fn open_read(&self, path: &Path) -> Result<(Header, Vec<SeqEntry>), Error>;

    /// Reads the header and up to `limit` entries with `seq > after`, and whether more
    /// follow. The default reads the whole session; a store overrides it to bound the work.
    async fn read_page(
        &self,
        path: &Path,
        after: Option<u64>,
        limit: usize,
    ) -> Result<(Header, Vec<SeqEntry>, bool), Error> {
        let (header, mut entries) = self.open_read(path).await?;
        let (range, more) = page_range(&entries, after, limit);
        entries.truncate(range.end);
        entries.drain(..range.start);
        Ok((header, entries, more))
    }

    /// Reads only a session's header, without locking it or reading its entries.
    async fn read_header(&self, path: &Path) -> Result<Header, Error>;

    /// Sessions started in `cwd`, including children, most recently modified first.
    /// Child ancestry resolution uses the returned ids and spawn links. `name` and `icon`
    /// come from the latest `session_info` entry in file order.
    async fn list(&self, cwd: &Path) -> Result<Vec<SessionInfo>, Error>;

    /// Every session in the store, newest file first. `cwd` comes from each header.
    async fn list_all(&self) -> Result<Vec<SessionInfo>, Error>;
}

/// The append side of one session.
#[async_trait]
pub trait SessionWriter: Send {
    /// Appends one entry and returns it with its sequence number.
    /// Return only after durable storage for [`Entry::requires_sync`] entries.
    async fn append(&mut self, entry: Entry) -> Result<SeqEntry, Error>;

    /// Where the session file is or will be created; the file may not exist yet.
    /// Known from `create` on so a session can place its side files before creation.
    fn path(&self) -> &Path;
}
