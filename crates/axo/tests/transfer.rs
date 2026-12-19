use std::fs::{self, File};
use std::io;
use std::path::Path;

use axo::{Entry, EntryBase, EntryId, Error, Header, file_records};
use axo_agent::AgentMessage;
use axo_ai::testing::{reply_text, reply_tool_calls};
use axo_ai::{Message, ScriptedTurn};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use flate2::{Compression, write::GzEncoder};
use serde_json::json;
use tar::{Builder, EntryType};

use crate::common::{bash_options, host, host_with, options, request, runs_ended};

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
        .find_map(|seq| match &seq.entry {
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
        .find_map(|seq| match &seq.entry {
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
    assert!(matches!(&entries.last().unwrap().entry,
        Entry::CustomMessage { custom_type, display: true, .. } if custom_type == "session_moved"));
    to.open_session(&unpacked.path, opts).await.unwrap();
}

#[tokio::test]
async fn unpack_rejects_entries_outside_the_archive() {
    let dir = tempfile::tempdir().unwrap();
    let axo = host(dir.path(), vec![]).await.axo;
    let cwd = dir.path();
    let header = Header::new(cwd.to_owned(), None, None);
    let manifest = json!({"version":1,"root":header.id,"sessions":[{"id":header.id,"cwd":cwd}]});
    let entry = Entry::FileRestore {
        base: EntryBase::new(EntryId("test".into()), None),
        changes: vec![],
    };
    let journal = format!(
        "{}\n{}\n",
        serde_json::to_string(&header).unwrap(),
        serde_json::to_string(&entry).unwrap()
    );
    let archive = cwd.join("bad.tar.gz");
    for kind in [EntryType::Regular, EntryType::Symlink] {
        let mut tar = Builder::new(GzEncoder::new(
            File::create(&archive).unwrap(),
            Compression::fast(),
        ));
        for (name, body) in [
            ("manifest.json".to_owned(), manifest.to_string()),
            (format!("journals/{}.jsonl", header.id), journal.clone()),
            (format!("files/{}/note", header.id), "note".into()),
        ] {
            let mut h = tar::Header::new_gnu();
            h.set_size(body.len() as u64);
            tar.append_data(&mut h, name, body.as_bytes()).unwrap();
        }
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
