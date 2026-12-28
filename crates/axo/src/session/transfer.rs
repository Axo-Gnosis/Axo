//! Move a session tree between stores, preserving its journals and side files.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use axo_agent::AgentMessage;
use axo_ai::{Message, UserBlock};
use flate2::{Compression, read::GzDecoder, write::GzEncoder};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tar::{Archive, Builder};
use tokio::runtime::Handle;

use crate::store::{self, Entry, EntryBase, EntryId, Header, SeqEntry, SessionStore, SpawnLink};
use crate::{Error, FileChange, FileRecord, PromptPart, SubmissionProvenance, WriteRoot, tools};

/// Number of journals and compressed archive size.
#[derive(Debug)]
pub struct Packed {
    pub sessions: usize,
    pub bytes: u64,
}

/// The new root session, not opened.
#[derive(Debug)]
pub struct Unpacked {
    pub id: String,
    pub path: PathBuf,
}

#[derive(Serialize, Deserialize)]
struct Manifest {
    version: u32,
    root: String,
    sessions: Vec<ManifestSession>,
}

#[derive(Serialize, Deserialize)]
struct ManifestSession {
    id: String,
    cwd: PathBuf,
}

fn io_error(path: &Path, source: io::Error) -> Error {
    Error::Io {
        path: path.to_owned(),
        source,
    }
}

fn invalid(path: &Path, message: impl ToString) -> Error {
    Error::InvalidArchive {
        path: path.to_owned(),
        message: message.to_string(),
    }
}

// Import clears fork ancestry, so even an existing fork must create its file
// by replaying entries through a lazy writer.
fn validate_journal(id: &str, entries: &[SeqEntry]) -> Result<(), String> {
    if entries.iter().any(|seq| seq.entry.persists_session()) {
        Ok(())
    } else {
        Err(format!(
            "journal {id} has no entry that would create a session file"
        ))
    }
}

pub(crate) async fn pack(
    store: &dyn SessionStore,
    path: &Path,
    archive: &Path,
) -> Result<Packed, Error> {
    let (root, entries) = store.open_read(path).await?;
    if root.spawn.is_some() {
        return Err(Error::InvalidInput(
            "only a root session can be packed".into(),
        ));
    }
    // ponytail: the whole tree's journals are held in memory while packing; stream per journal if trees get large
    let mut journals = Vec::new();
    let mut seen = HashSet::from([root.id.clone()]);
    let mut queue = VecDeque::from([(path.to_owned(), root, entries)]);
    while let Some((path, header, entries)) = queue.pop_front() {
        validate_journal(&header.id, &entries).map_err(Error::InvalidInput)?;
        for seq in &entries {
            if let Entry::ChildStart {
                session_id,
                child_session_id,
                child_path,
                ..
            } = &*seq.entry
                && session_id == &header.id
                && seen.insert(child_session_id.clone())
            {
                match store.open_read(child_path).await {
                    Ok((child, entries)) => queue.push_back((child_path.clone(), child, entries)),
                    Err(Error::Io { source, .. }) if source.kind() == io::ErrorKind::NotFound => {
                        continue;
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        journals.push((path, header, entries));
    }
    let target = archive.to_owned();
    tokio::task::spawn_blocking(move || -> io::Result<Packed> {
        let file = File::create_new(target)?;
        let mut tar = Builder::new(GzEncoder::new(file, Compression::default()));
        let manifest = Manifest {
            version: 1,
            root: journals[0].1.id.clone(),
            sessions: journals
                .iter()
                .map(|(_, header, _)| ManifestSession {
                    id: header.id.clone(),
                    cwd: header.cwd.clone(),
                })
                .collect(),
        };
        append_bytes(&mut tar, "manifest.json", &serde_json::to_vec(&manifest)?)?;
        for (_, header, entries) in &journals {
            let mut data = serde_json::to_vec(header)?;
            data.push(b'\n');
            for seq in entries {
                serde_json::to_writer(&mut data, &*seq.entry)?;
                data.push(b'\n');
            }
            append_bytes(&mut tar, &format!("journals/{}.jsonl", header.id), &data)?;
        }
        for (path, header, _) in &journals {
            let side = path.with_extension("");
            match fs::symlink_metadata(&side) {
                Ok(meta) if meta.is_dir() => {
                    append_files(&mut tar, &side, &Path::new("files").join(&header.id))?
                }
                Ok(_) => (),
                Err(err) if err.kind() == io::ErrorKind::NotFound => (),
                Err(err) => return Err(err),
            }
        }
        let file = tar.into_inner()?.finish()?;
        Ok(Packed {
            sessions: journals.len(),
            bytes: file.metadata()?.len(),
        })
    })
    .await
    .map_err(|err| io_error(archive, io::Error::other(err)))?
    .map_err(|err| io_error(archive, err))
}

fn append_bytes(tar: &mut Builder<GzEncoder<File>>, name: &str, data: &[u8]) -> io::Result<()> {
    let mut header = tar::Header::new_gnu();
    header.set_size(data.len() as u64);
    header.set_mode(0o600);
    tar.append_data(&mut header, name, data)
}

fn append_files(tar: &mut Builder<GzEncoder<File>>, dir: &Path, prefix: &Path) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        let name = prefix.join(entry.file_name());
        if kind.is_dir() {
            append_files(tar, &entry.path(), &name)?;
        } else if kind.is_file() {
            // Bound reads to the size in the tar header even if a job is still appending.
            let file = File::open(entry.path())?;
            let size = file.metadata()?.len();
            let mut header = tar::Header::new_gnu();
            header.set_mode(0o600);
            header.set_size(size);
            tar.append_data(&mut header, name, file.take(size))?;
        }
    }
    Ok(())
}

pub(crate) async fn unpack(
    store: Arc<dyn SessionStore>,
    archive: &Path,
    cwd: &Path,
) -> Result<Unpacked, Error> {
    if !cwd.is_absolute() {
        return Err(Error::InvalidInput("cwd must be absolute".into()));
    }
    let source = archive.to_owned();
    let cwd = cwd.to_owned();
    let handle = Handle::current();
    tokio::task::spawn_blocking(move || {
        let mut sessions = HashMap::new();
        let result = install(&handle, store.as_ref(), &source, &cwd, &mut sessions);
        if result.is_err() {
            for session in sessions.values() {
                if !session.path.as_os_str().is_empty() {
                    let _ = fs::remove_file(&session.path);
                    let _ = fs::remove_dir_all(session.path.with_extension(""));
                }
            }
        }
        result
    })
    .await
    .map_err(|err| io_error(archive, io::Error::other(err)))?
}

type ArchiveFile<'a> = tar::Entry<'a, GzDecoder<File>>;

fn archive_files<'a>(
    tar: &'a mut Archive<GzDecoder<File>>,
    archive: &'a Path,
) -> Result<impl Iterator<Item = Result<(PathBuf, ArchiveFile<'a>), Error>>, Error> {
    let bad = move |err: io::Error| invalid(archive, err);
    Ok(tar.entries().map_err(bad)?.filter_map(move |item| {
        let file = match item {
            Ok(file) => file,
            Err(err) => return Some(Err(bad(err))),
        };
        let path = match file.path() {
            Ok(path) => path.into_owned(),
            Err(err) => return Some(Err(bad(err))),
        };
        let kind = file.header().entry_type();
        if path.as_os_str().is_empty()
            || !path
                .components()
                .all(|part| matches!(part, Component::Normal(_)))
        {
            Some(Err(invalid(
                archive,
                format!("invalid path: {}", path.display()),
            )))
        } else if kind.is_dir() {
            None
        } else if kind.is_file() {
            Some(Ok((path, file)))
        } else {
            Some(Err(invalid(
                archive,
                "expected a regular file or directory",
            )))
        }
    }))
}

struct Journal {
    header: Header,
    entries: Vec<SeqEntry>,
}

fn read_journals<'a>(
    files: &mut impl Iterator<Item = Result<(PathBuf, ArchiveFile<'a>), Error>>,
    archive: &Path,
) -> Result<Vec<Journal>, Error> {
    let (name, manifest) = files
        .next()
        .ok_or_else(|| invalid(archive, "missing manifest"))??;
    if name != Path::new("manifest.json") || manifest.size() > 1024 * 1024 {
        return Err(invalid(archive, "expected manifest.json of at most 1 MiB"));
    }
    let manifest: Manifest =
        serde_json::from_reader(manifest).map_err(|err| invalid(archive, err))?;
    let ids: HashSet<_> = manifest.sessions.iter().map(|s| &s.id).collect();
    if manifest.version != 1
        || !(1..=4096).contains(&manifest.sessions.len())
        || ids.len() != manifest.sessions.len()
        || !ids.contains(&manifest.root)
    {
        return Err(invalid(
            archive,
            "invalid manifest version, session list or root",
        ));
    }
    let mut journals = Vec::new();
    for session in &manifest.sessions {
        let (name, mut file) = files
            .next()
            .ok_or_else(|| invalid(archive, "missing journal"))??;
        if name != Path::new(&format!("journals/{}.jsonl", session.id)) {
            return Err(invalid(
                archive,
                format!("unexpected journal: {}", name.display()),
            ));
        }
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|err| invalid(archive, err))?;
        let (header, entries, _) =
            store::parse_journal(&name, &bytes).map_err(|err| invalid(archive, err))?;
        if header.id != session.id
            || header.cwd != session.cwd
            || !header.cwd.is_absolute()
            || (journals.is_empty() && (header.id != manifest.root || header.spawn.is_some()))
        {
            return Err(invalid(archive, "journal header does not match manifest"));
        }
        validate_journal(&header.id, &entries).map_err(|err| invalid(archive, err))?;
        journals.push(Journal { header, entries });
    }
    Ok(journals)
}

fn side_path(
    archive: &Path,
    name: &Path,
    sessions: &HashMap<String, Unpacked>,
) -> Result<PathBuf, Error> {
    let mut parts = name.components();
    let (Some(Component::Normal(prefix)), Some(Component::Normal(id))) =
        (parts.next(), parts.next())
    else {
        return Err(invalid(archive, "missing side file session id"));
    };
    let Some(session) = id.to_str().and_then(|id| sessions.get(id)) else {
        return Err(invalid(archive, "unknown side file session id"));
    };
    let rest = parts.as_path();
    if prefix != "files" || rest.as_os_str().is_empty() {
        return Err(invalid(archive, "invalid side file path"));
    }
    Ok(session.path.with_extension("").join(rest))
}

fn install(
    handle: &Handle,
    store: &dyn SessionStore,
    archive: &Path,
    cwd: &Path,
    sessions: &mut HashMap<String, Unpacked>,
) -> Result<Unpacked, Error> {
    let file = File::open(archive).map_err(|err| io_error(archive, err))?;
    let mut tar = Archive::new(GzDecoder::new(file));
    let bad = |err: io::Error| invalid(archive, err);
    let mut files = archive_files(&mut tar, archive)?;
    let journals = read_journals(&mut files, archive)?;
    let root = journals[0].header.id.clone();
    // Allocate all ids before creating writers: a team roster can name a later sibling.
    let headers: Vec<_> = journals
        .iter()
        .map(|journal| {
            let mut new = Header::new(cwd.to_owned(), None, None);
            new.backend = journal.header.backend.clone();
            sessions.insert(
                journal.header.id.clone(),
                Unpacked {
                    id: new.id.clone(),
                    path: PathBuf::new(),
                },
            );
            new
        })
        .collect();

    let mut writers = Vec::new();
    for (
        Journal {
            header: mut old,
            entries,
        },
        mut new,
    ) in journals.into_iter().zip(headers)
    {
        if let Some(mut spawn) = old.spawn.take() {
            let map = Map {
                sessions,
                old_cwd: &old.cwd,
                cwd,
            };
            map.spawn(&mut spawn, archive)?;
            new.spawn = Some(spawn);
        }
        let writer = handle.block_on(store.create(new))?;
        sessions.get_mut(&old.id).unwrap().path = writer.path().to_owned();
        writers.push((old, entries, writer));
    }
    for (old, entries, mut writer) in writers {
        let map = Map {
            sessions,
            old_cwd: &old.cwd,
            cwd,
        };
        // Drop stale driver_state entries on unpack and relink subsequent parent_ids past them.
        let mut dropped_parents: HashMap<EntryId, Option<EntryId>> = HashMap::new();
        let mut kept: Vec<SeqEntry> = Vec::with_capacity(entries.len());
        for seq in entries {
            if let Entry::DriverState { base, .. } = &*seq.entry {
                let resolved = base
                    .parent_id
                    .as_ref()
                    .and_then(|parent| dropped_parents.get(parent).cloned())
                    .unwrap_or_else(|| base.parent_id.clone());
                dropped_parents.insert(base.id.clone(), resolved);
                continue;
            }
            let mut entry = remap(Arc::unwrap_or_clone(seq.entry), &map);
            if let Some(base) = entry.base_mut()
                && let Some(parent) = base.parent_id.as_ref()
                && let Some(relinked) = dropped_parents.get(parent)
            {
                base.parent_id = relinked.clone();
            }
            kept.push(handle.block_on(writer.append(entry))?);
        }
        if old.id == root && old.cwd != cwd {
            let note = moved(&old, cwd, &kept);
            handle.block_on(writer.append(note))?;
        }
    }
    for item in files {
        let (name, mut file) = item?;
        let path = side_path(archive, &name, sessions)?;
        fs::create_dir_all(path.parent().unwrap()).map_err(|err| io_error(&path, err))?;
        let mut out = File::create_new(&path).map_err(|err| io_error(&path, err))?;
        if name
            == Path::new("files")
                .join(&root)
                .join(crate::session::coordination_log::COORDINATION_FILE)
        {
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)
                .map_err(|err| io_error(&path, err))?;
            let remapped =
                crate::session::coordination_log::remap_coordination_jsonl(&bytes, |id| {
                    sessions
                        .get(id)
                        .map(|session| session.id.clone())
                        .unwrap_or_else(|| id.to_owned())
                })?;
            out.write_all(&remapped)
                .map_err(|err| io_error(&path, err))?;
        } else {
            io::copy(&mut file, &mut out).map_err(|err| io_error(&path, err))?;
        }
    }
    // Read through the gzip trailer so a truncated stream or bad checksum fails the install.
    io::copy(&mut tar.into_inner(), &mut io::sink()).map_err(bad)?;
    Ok(sessions.remove(&root).unwrap())
}

struct Map<'a> {
    sessions: &'a HashMap<String, Unpacked>,
    old_cwd: &'a Path,
    cwd: &'a Path,
}

impl Map<'_> {
    fn id(&self, id: &mut String) {
        if let Some(new) = self.sessions.get(id) {
            id.clone_from(&new.id);
        }
    }

    fn rebase(&self, path: &Path) -> Option<PathBuf> {
        path.strip_prefix(self.old_cwd)
            .ok()
            .map(|rest| self.cwd.join(rest))
    }

    fn path(&self, path: &mut PathBuf) {
        if let Some(new) = self.rebase(path) {
            *path = new;
        }
    }

    fn text_path(&self, path: &mut String) {
        if let Some(new) = self.rebase(Path::new(path)) {
            *path = new.to_string_lossy().into_owned();
        }
    }

    fn spawn(&self, spawn: &mut SpawnLink, archive: &Path) -> Result<(), Error> {
        let parent = self
            .sessions
            .get(&spawn.parent_session_id)
            .ok_or_else(|| invalid(archive, "missing spawn parent"))?;
        spawn.parent_session_id.clone_from(&parent.id);
        if !spawn.root_session_id.is_empty() {
            self.id(&mut spawn.root_session_id);
        }
        if let Some(team) = &mut spawn.team {
            for member in &mut team.roster {
                self.id(&mut member.session_id);
            }
        }
        if let Some(writes) = &mut spawn.writes {
            for root in writes.layers.iter_mut().flatten() {
                if let WriteRoot::Path(path) = root {
                    self.path(path);
                }
            }
        }
        if let Some(writes) = &mut spawn.spec.writes {
            for path in writes {
                self.text_path(path);
            }
        }
        Ok(())
    }

    fn change(&self, change: &mut FileChange) {
        if let Some(new) = self.rebase(Path::new(&change.path)) {
            change.key = tools::file_change_key(&tools::file_key(&new));
            change.path = new.to_string_lossy().into_owned();
        }
    }

    fn records(&self, records: &mut [FileRecord]) {
        for record in records {
            if let Some(ledger) = &mut record.ledger {
                self.text_path(&mut ledger.path);
            }
            if let Some(change) = &mut record.change {
                self.change(change);
            }
        }
    }

    fn details(&self, details: &mut Option<Value>) {
        let mut records = tools::file_records_in(details.as_ref());
        if let Some(details) = details
            && !records.is_empty()
        {
            self.records(&mut records);
            details["files"] = tools::file_details(&records)["files"].take();
        }
    }
}

fn remap(mut entry: Entry, map: &Map) -> Entry {
    match &mut entry {
        Entry::ChildStart {
            session_id,
            child_session_id,
            child_path,
            ..
        } => {
            map.id(session_id);
            if let Some(child) = map.sessions.get(child_session_id) {
                child_session_id.clone_from(&child.id);
                child_path.clone_from(&child.path);
            }
        }
        Entry::JobStart {
            session_id, cwd, ..
        } => {
            map.id(session_id);
            if let Some(path) = cwd {
                map.path(path);
            }
        }
        Entry::Submission {
            parts, provenance, ..
        } => {
            match provenance {
                Some(SubmissionProvenance::Agent {
                    session_id, room, ..
                }) => {
                    map.id(session_id);
                    if let Some(crate::coordination::RoomScope::Team {
                        owner_session_id, ..
                    }) = room
                    {
                        map.id(owner_session_id);
                    }
                }
                Some(SubmissionProvenance::User { room, .. }) => {
                    if let Some(crate::coordination::RoomScope::Team {
                        owner_session_id, ..
                    }) = room
                    {
                        map.id(owner_session_id);
                    }
                }
                Some(SubmissionProvenance::Extension { .. }) | None => (),
            }
            for part in parts {
                if let PromptPart::File { path } = part {
                    map.text_path(path);
                }
            }
        }
        Entry::Message {
            message,
            driver_checkpoint,
            ..
        } => {
            *driver_checkpoint = None;
            if let AgentMessage::Llm(Message::ToolResult(result)) = message {
                map.details(&mut result.details);
            }
        }
        Entry::CustomMessage { details, .. }
        | Entry::NestedToolCall { details, .. }
        | Entry::HostToolCall { details, .. } => map.details(details),
        Entry::JobEnd { files, .. } => map.records(files),
        Entry::FileRestore { changes, .. } => {
            for change in changes {
                map.change(change);
            }
        }
        Entry::ThinkingLevelChange { .. }
        | Entry::ServiceTierChange { .. }
        | Entry::ModelChange { .. }
        | Entry::AgentChange { .. }
        | Entry::ModeChange { .. }
        | Entry::Usage { .. }
        | Entry::Compaction { .. }
        | Entry::BranchSummary { .. }
        | Entry::Custom { .. }
        | Entry::ScriptStore { .. }
        | Entry::ContextEdit { .. }
        | Entry::Label { .. }
        | Entry::SessionInfo { .. }
        | Entry::Steps { .. }
        | Entry::Side { .. }
        | Entry::Leaf { .. }
        | Entry::RunStart { .. }
        | Entry::RunEnd { .. }
        | Entry::RunResumed { .. }
        | Entry::SubmissionWithdrawn { .. }
        | Entry::JobReceipt { .. }
        | Entry::DriverState { .. }
        | Entry::BackendChange { .. }
        | Entry::Unknown(_) => (),
    }
    entry
}

fn moved(old: &Header, cwd: &Path, entries: &[SeqEntry]) -> Entry {
    let parent = store::project(entries, None)
        .path()
        .last()
        .and_then(|&index| entries[index].entry.id())
        .map(|id| EntryId(id.to_owned()));
    let id = EntryId::generate(|id| entries.iter().any(|seq| seq.entry.id() == Some(id)));
    let text = format!(
        "This conversation was copied from {old} to {new}. The working directory is now {new}; paths under the old directory in earlier messages refer to it. Files here may differ from what earlier tool results show, so read a file again before relying on its earlier contents.",
        old = old.cwd.display(),
        new = cwd.display()
    );
    Entry::CustomMessage {
        base: EntryBase::new(id, parent),
        custom_type: "session_moved".into(),
        display: true,
        details: Some(json!({"fromCwd": old.cwd, "toCwd": cwd, "fromSessionId": old.id})),
        content: vec![UserBlock::Text { text }],
    }
}
