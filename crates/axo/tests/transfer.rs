use std::fs::{self, File};
use std::io;
use std::path::Path;

use axo::{Entry, EntryBase, EntryId, Error, Header, SpawnLink, file_records};
use axo_agent::AgentMessage;
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{Message, ScriptedTurn};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use flate2::{Compression, write::GzEncoder};
use serde_json::json;
use tar::{Builder, EntryType};

use crate::common::{self, bash_options, host, host_with, options, request, runs_ended};

#[tokio::test]
async fn pack_unpack_moves_a_tree_to_a_new_cwd() {
    let source = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let from = host_with(
        source.path(),
        json!([{"id":"m"},{"id":"child"}]),
        json!({}),
        vec![
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "edit1",
                "edit",
                json!({
                    "path": "main.txt", "edits": [{"oldText":"before", "newText":"after"}]
                }),
            )])),
            ScriptedTurn::Reply(reply_tool_calls(&[(
                "output",
                "bash",
                json!({
                    "command": "printf note > local://note.md; seq 1 5000"
                }),
            )])),
            ScriptedTurn::Reply(reply_text("edited")),
            ScriptedTurn::Reply(reply_text("noted")),
        ],
    )
    .await;
    from.api
        .lane("child", vec![ScriptedTurn::Reply(reply_text("checked"))]);
    let opts = bash_options(source.path());
    fs::write(opts.cwd.join("main.txt"), "before").unwrap();
    let root = from.axo.create_session(opts).await.unwrap();
    root.prompt("edit and save").await.unwrap();
    let child = root.spawn(request("check")).await.unwrap();
    runs_ended(&root, 2).await;
    let archive = source.path().join("tree.tar.gz");
    let packed = from.axo.pack_session(root.path(), &archive).await.unwrap();
    assert_eq!(packed.sessions, 2);
    assert_eq!(packed.bytes, archive.metadata().unwrap().len());

    let to = host(target.path(), vec![]).await.axo;
    let opts = options(target.path());
    let cwd = &opts.cwd;
    let unpacked = to.unpack_session(&archive, cwd).await.unwrap();
    let (header, entries) = to.open_session_read(&unpacked.path).await.unwrap();
    assert_ne!(header.id, root.id());
    assert_eq!(header.id, unpacked.id);
    assert_eq!(header.cwd, *cwd);
    let (child_id, path) = entries
        .iter()
        .find_map(|seq| match &*seq.entry {
            Entry::ChildStart {
                session_id,
                child_session_id,
                child_path,
                ..
            } => {
                assert_eq!(session_id, &header.id);
                Some((child_session_id, child_path))
            }
            _ => None,
        })
        .unwrap();
    let (spawned, _) = to.open_session_read(path).await.unwrap();
    assert_ne!(spawned.id, child.session.id());
    assert_eq!(&spawned.id, child_id);
    assert_eq!(spawned.cwd, *cwd);
    assert_eq!(spawned.spawn.unwrap().parent_session_id, header.id);
    let edit = entries
        .iter()
        .find_map(|seq| match &*seq.entry {
            Entry::Message {
                message: AgentMessage::Llm(Message::ToolResult(result)),
                ..
            } if result.tool_call_id == "edit1" => file_records(result).pop(),
            _ => None,
        })
        .unwrap();
    let path = cwd.join("main.txt");
    assert_eq!(Path::new(&edit.ledger.unwrap().path), path);
    let change = edit.change.unwrap();
    assert_eq!(Path::new(&change.path), path);
    // The wire key is unpadded base64url of the canonical path, even for a missing file.
    let canonical = cwd.canonicalize().unwrap().join("main.txt");
    assert_eq!(
        change.key,
        URL_SAFE_NO_PAD.encode(canonical.as_os_str().as_encoded_bytes())
    );
    let side = unpacked.path.with_extension("");
    let blob = side.join("snapshots").join(change.after.unwrap().sha256);
    assert_eq!(fs::read_to_string(blob).unwrap(), "after");
    assert_eq!(
        fs::read_to_string(side.join("local/note.md")).unwrap(),
        "note"
    );
    let artifact = fs::read_dir(side.join("artifacts"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert!(fs::read_to_string(artifact).unwrap().contains("5000"));
    assert!(matches!(&*entries.last().unwrap().entry,
        Entry::CustomMessage { custom_type, display: true, .. } if custom_type == "session_moved"));
    to.open_session(&unpacked.path, opts).await.unwrap();
}

fn write_journal(path: &Path, header: &Header, entries: &[Entry]) {
    let mut bytes = serde_json::to_vec(header).unwrap();
    bytes.push(b'\n');
    for entry in entries {
        serde_json::to_writer(&mut bytes, entry).unwrap();
        bytes.push(b'\n');
    }
    fs::write(path, bytes).unwrap();
}

// Build the archive without pack_session so its checks can't mask unpack failures.
fn archive_with_note(path: &Path, journals: &[(&Header, &Path)]) -> Builder<GzEncoder<File>> {
    let mut tar = Builder::new(GzEncoder::new(
        File::create(path).unwrap(),
        Compression::fast(),
    ));
    let root = &journals[0].0.id;
    let sessions: Vec<_> = journals
        .iter()
        .map(|(header, _)| json!({"id":header.id, "cwd":header.cwd}))
        .collect();
    let manifest = json!({"version":1, "root":root, "sessions":sessions}).to_string();
    let mut h = tar::Header::new_gnu();
    h.set_size(manifest.len() as u64);
    tar.append_data(&mut h, "manifest.json", manifest.as_bytes())
        .unwrap();
    for (header, path) in journals {
        tar.append_path_with_name(path, format!("journals/{}.jsonl", header.id))
            .unwrap();
    }
    let mut h = tar::Header::new_gnu();
    h.set_size(4);
    tar.append_data(&mut h, format!("files/{root}/note"), &b"note"[..])
        .unwrap();
    tar
}

#[tokio::test]
async fn transfer_rejects_journals_that_would_never_create_a_file() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path();
    let axo = host(cwd, vec![]).await.axo;
    let archive = cwd.join("packed.tar.gz");
    let root_path = cwd.join("root.jsonl");
    let fork_path = cwd.join("fork.jsonl");
    let child_path = cwd.join("child.jsonl");
    let fork = Header::new(
        cwd.to_owned(),
        Some(root_path.clone()),
        Some(EntryId("start".into())),
    );
    write_journal(&fork_path, &fork, &[]);

    let root = Header::new(cwd.to_owned(), None, None);
    let mut child = Header::new(cwd.to_owned(), None, None);
    child.spawn = Some(SpawnLink {
        root_session_id: root.id.clone(),
        parent_session_id: root.id.clone(),
        call_id: None,
        depth: 1,
        agent: None,
        name: None,
        model: None,
        spec: Default::default(),
        limits: Default::default(),
        bash: Default::default(),
        writes: None,
        team: None,
    });
    let start = Entry::ChildStart {
        base: EntryBase::new(EntryId("start".into()), None),
        session_id: root.id.clone(),
        job_id: "agent_1".into(),
        call_id: None,
        child_session_id: child.id.clone(),
        child_path: child_path.clone(),
        agent: None,
        model: "test/m".into(),
        team: None,
    };
    write_journal(&root_path, &root, &[start]);
    let info = Entry::SessionInfo {
        base: EntryBase::new(EntryId("info".into()), None),
        name: Some("child".into()),
        icon: None,
        source: None,
    };
    write_journal(&child_path, &child, &[info]);

    let fork_only = [(&fork, fork_path.as_path())];
    let tree = [(&root, root_path.as_path()), (&child, child_path.as_path())];
    for journals in [fork_only.as_slice(), tree.as_slice()] {
        let bad_id = &journals.last().unwrap().0.id;
        assert!(matches!(
            axo.pack_session(journals[0].1, &archive).await,
            Err(Error::InvalidInput(message)) if message.contains(bad_id)
        ));
        assert!(!archive.exists());

        let input = cwd.join("input.tar.gz");
        let tar = archive_with_note(&input, journals);
        tar.into_inner().unwrap().finish().unwrap();
        assert!(matches!(
            axo.unpack_session(&input, cwd).await,
            Err(Error::InvalidArchive { message, .. }) if message.contains(bad_id)
        ));
        assert!(axo.list_all_sessions().await.unwrap().is_empty());
        assert!(!cwd.join("sessions").exists());
    }

    // A missing child is skippable, unlike a readable one with no qualifying entry.
    fs::remove_file(child_path).unwrap();
    let packed = axo.pack_session(&root_path, &archive).await.unwrap();
    assert_eq!(packed.sessions, 1);
}

fn restore() -> Entry {
    Entry::FileRestore {
        base: EntryBase::new(EntryId("test".into()), None),
        changes: vec![],
    }
}

#[tokio::test]
async fn file_restore_alone_survives_transfer() {
    let dir = tempfile::tempdir().unwrap();
    let cwd = dir.path();
    let axo = host(cwd, vec![]).await.axo;
    let path = cwd.join("root.jsonl");
    let archive = cwd.join("restore.tar.gz");
    let entry = restore();
    write_journal(
        &path,
        &Header::new(cwd.to_owned(), None, None),
        std::slice::from_ref(&entry),
    );
    axo.pack_session(&path, &archive).await.unwrap();
    let unpacked = axo.unpack_session(&archive, cwd).await.unwrap();
    let (_, entries) = axo.open_session_read(&unpacked.path).await.unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(*entries[0].entry, entry);
}

#[tokio::test]
async fn unpack_rejects_entries_outside_the_archive() {
    let dir = tempfile::tempdir().unwrap();
    let axo = host(dir.path(), vec![]).await.axo;
    let cwd = dir.path();
    let header = Header::new(cwd.to_owned(), None, None);
    let journal = cwd.join("root.jsonl");
    write_journal(&journal, &header, &[restore()]);
    let archive = cwd.join("bad.tar.gz");
    for kind in [EntryType::Regular, EntryType::Symlink] {
        let mut tar = archive_with_note(&archive, &[(&header, &journal)]);
        let mut h = tar::Header::new_gnu();
        h.set_size(0);
        h.set_entry_type(kind);
        if kind.is_symlink() {
            h.set_path(format!("files/{}/link", header.id)).unwrap();
            h.set_link_name("../x").unwrap();
        } else {
            // tar's safe path setter rejects traversal, so set the raw name field.
            h.as_mut_bytes()[..4].copy_from_slice(b"../x");
        }
        h.set_cksum();
        tar.append(&h, io::empty()).unwrap();
        tar.into_inner().unwrap().finish().unwrap();
        assert!(matches!(
            axo.unpack_session(&archive, cwd).await,
            Err(Error::InvalidArchive { .. })
        ));
        assert!(axo.list_all_sessions().await.unwrap().is_empty());
        for bucket in fs::read_dir(cwd.join("sessions")).unwrap() {
            assert!(
                fs::read_dir(bucket.unwrap().path())
                    .unwrap()
                    .next()
                    .is_none()
            );
        }
    }
}

#[tokio::test]
async fn list_all_sessions_spans_cwds() {
    let dir = tempfile::tempdir().unwrap();
    let axo = host(
        dir.path(),
        vec![
            ScriptedTurn::Reply(reply_text("first")),
            ScriptedTurn::Reply(reply_text("second")),
        ],
    )
    .await
    .axo;
    let mut expected = Vec::new();
    for name in ["one", "two"] {
        let opts = options(&dir.path().join(name));
        let cwd = opts.cwd.clone();
        let session = axo.create_session(opts).await.unwrap();
        session.prompt("hello").await.unwrap();
        expected.push((session.id().to_owned(), cwd));
    }
    let sessions = axo.list_all_sessions().await.unwrap();
    assert_eq!(sessions.len(), 2);
    for info in sessions {
        assert!(expected.contains(&(info.id, info.cwd)));
    }
}

#[tokio::test]
async fn transfer_remaps_team_room_owner_in_submission_provenance() {
    let dir = tempfile::tempdir().unwrap();
    let source_host = common::host_with(
        dir.path(),
        json!([{"id":"m"},{"id":"a"},{"id":"b"}]),
        json!({}),
        vec![ScriptedTurn::Reply(reply_text("parent ok")); 4],
    )
    .await;
    source_host.api.lane(
        "a",
        vec![
            ScriptedTurn::Reply(reply_text("a init")),
            ScriptedTurn::Reply(reply_text("a got team msg")),
        ],
    );
    source_host
        .api
        .lane("b", vec![ScriptedTurn::Reply(reply_text("b init"))]);

    let parent = source_host
        .axo
        .create_session(common::team_options(dir.path()))
        .await
        .unwrap();
    let old_owner = parent.id().to_owned();
    let team = common::spawn_team(&parent, &[("a", "alpha", "init"), ("b", "beta", "init")]).await;
    let a = &team.members[0].1;
    let b = &team.members[1].1;
    common::wait_job_end(&parent, &a.job).await;
    common::wait_job_end(&parent, &b.job).await;

    // Send a team-scoped message so child `a`'s journal contains SubmissionProvenance with RoomScope::Team.
    common::within(parent.send("team_1", "hello team", false, Some(vec!["a".into()])))
        .await
        .unwrap();
    common::runs_ended(&a.session, 2).await;

    let parent_path = parent.path().to_path_buf();
    let archive = dir.path().join("team-prov.tar.gz");
    common::within(source_host.axo.pack_session(&parent_path, &archive))
        .await
        .unwrap();
    parent.shutdown().await;
    drop(parent);

    let target = tempfile::tempdir().unwrap();
    let target_host = host(target.path(), vec![]).await;
    let unpacked = common::within(
        target_host
            .axo
            .unpack_session(&archive, &options(target.path()).cwd),
    )
    .await
    .unwrap();
    let new_owner = unpacked.id.clone();
    assert_ne!(new_owner, old_owner);

    let (_, root_entries) = target_host
        .axo
        .open_session_read(&unpacked.path)
        .await
        .unwrap();
    let child_path = root_entries
        .iter()
        .find_map(|seq| match &*seq.entry {
            axo::Entry::ChildStart {
                job_id, child_path, ..
            } if job_id == "agent_1" => Some(child_path.clone()),
            _ => None,
        })
        .expect("unpacked child_start");
    let (_, child_entries) = target_host
        .axo
        .open_session_read(&child_path)
        .await
        .unwrap();
    let found_team_room = child_entries.iter().any(|seq| match &*seq.entry {
        axo::Entry::Submission {
            provenance:
                Some(axo::SubmissionProvenance::Agent {
                    room:
                        Some(axo::RoomScope::Team {
                            owner_session_id, ..
                        }),
                    ..
                }),
            ..
        } => {
            assert_eq!(
                owner_session_id, &new_owner,
                "SubmissionProvenance.room owner_session_id must be remapped on unpack"
            );
            true
        }
        _ => false,
    });
    assert!(
        found_team_room,
        "expected team-scoped SubmissionProvenance in unpacked child journal"
    );
}
