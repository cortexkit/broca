use super::*;

#[path = "archive/adopt.rs"]
mod adopt;

const ARCHIVE: &str = "11112222333344445555666677778888";

// The read and send refusals have the same body.
const READER_SAMPLE: &[u8] = br#"{
  "code": "session_held_elsewhere",
  "detail": {
    "archive": "11112222333344445555666677778888"
  },
  "message": "This Fonso is archived in 11112222333344445555666677778888."
}"#;

async fn exported(rig: &Rig, mover: &mut Wire, session: &BindIdentity) -> Value {
    let params = rig.params(CUT, std::slice::from_ref(session));
    mover.call("prepare", params.clone()).await.unwrap();
    mover.call("export", params.clone()).await.unwrap();
    rig.door.seal(CUT);
    params
}

fn release(params: &Value) -> Value {
    json!({"cutId":CUT,"refs":params["refs"],"archive":ARCHIVE})
}

#[tokio::test]
async fn production_describe_advertises_archive_and_release_succeeds() {
    let rig = Rig::new("archive-release", Arc::new(FakeDoor::default())).await;
    let session = rig.session("archivable");
    rig.seed(&session, true).await;
    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    let params = rig.params(CUT, std::slice::from_ref(&session));
    let sidecar = rig.fence(&session);
    let authority = broca_module::cut_state::CutStore::new(&rig.root).path(CUT);
    assert_code(mover.call("release", release(&params)).await, "cut_unknown");
    assert!(!authority.exists());
    assert!(!sidecar.with_extension("moving").exists());
    assert!(!sidecar.with_extension("moved").exists());

    // What a view's check kept of the chat's history goes with it.
    let summary = rig
        .root
        .join("restart-cache/sealed-summaries")
        .join(broca_core::session_addr(&session));
    let evidence = folder_evidence::plant(&rig, &session);
    broca_owner_only::create_dir_all(summary.parent().unwrap()).unwrap();
    std::fs::write(&summary, b"a summary").unwrap();
    archive(&rig, &mut mover, &session).await;
    assert_eq!(
        folder_evidence::read(&rig, &evidence),
        broca_store::session_folder::FolderRead::Absent
    );
    assert!(!summary.exists());
    assert!(authority.exists());
    assert!(!sidecar.with_extension("moving").exists());
    assert!(sidecar.with_extension("moved").exists());
}

async fn archive(rig: &Rig, mover: &mut Wire, session: &BindIdentity) -> Value {
    assert_eq!(
        mover.call("describe", json!({})).await.unwrap()["archive"],
        true
    );
    let params = exported(rig, mover, session).await;
    assert_eq!(
        mover.call("release", release(&params)).await.unwrap(),
        json!({"enforced":true})
    );
    params
}

#[tokio::test]
async fn archive_tombstone_persists_across_restart_and_release_replays() {
    use broca_records::{move_fence, session_storage::StorageClass};
    use broca_session_store::{
        backend::{LocalBackend, SessionAddr},
        head::{self, ArchiveResidence, Residence},
    };

    let rig = Rig::new("archive-persistence", Arc::new(FakeDoor::default())).await;
    let session = rig.session("archivable");
    rig.seed(&session, true).await;
    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    let params = archive(&rig, &mut mover, &session).await;
    drop(mover);
    let root = rig.root.clone();
    let door = rig.door.clone();
    drop(rig);

    let rig = super::rig(root, door, deployment_key()).await;
    let addr = SessionAddr(broca_core::session_addr(&session));
    let store = LocalBackend::new(StorageClass::Durable.store_root(&rig.root));
    let (bytes, _) = store.read_stored_head(&addr).unwrap().unwrap();
    assert_eq!(
        head::open(&bytes, &deployment_key()).unwrap().0.residence,
        Residence::Archived(ArchiveResidence {
            archive: ARCHIVE.into(),
            cut_id: CUT.into(),
        })
    );
    let sidecar = rig.fence(&session);
    let bytes = std::fs::read(sidecar.with_extension("moved")).unwrap();
    let tombstone: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(tombstone["archive"], ARCHIVE);
    assert_eq!(tombstone["cutId"], CUT);
    assert!(!tombstone["lineage_id"].as_str().unwrap().is_empty());
    assert!(tombstone.get("holder").is_none());
    assert!(serde_json::from_slice::<move_fence::Moved>(&bytes).is_err());
    assert!(!sidecar.with_extension("moving").exists());

    // The tombstone still hides the retained copy after restart.
    let mut reader = Wire::new(&rig, Value::Null, false).await;
    reader.bind_session(&session).await;
    let error = assert_code(
        reader.management("session.read", json!({})).await,
        "session_held_elsewhere",
    );
    assert_eq!(error["detail"]["archive"], ARCHIVE);
    drop(reader);

    let writer_rig = rig.reopen().await;
    let mut mover = Wire::new(&writer_rig, entorhinal(), true).await;
    let request = release(&params);
    assert_eq!(
        mover.call("release", request.clone()).await.unwrap(),
        json!({"enforced":true})
    );
    let mut changed = request;
    changed["archive"] = json!(BACK);
    assert_code(mover.call("release", changed).await, "id_reused");
    assert_code(
        mover
            .call(
                "release",
                json!({"cutId":CUT,"refs":params["refs"],"holder":"receiver"}),
            )
            .await,
        "id_reused",
    );
}

#[tokio::test]
async fn archive_refuses_local_reads_and_sends_with_the_archive_id() {
    let rig = Rig::new("archive-refusal", Arc::new(FakeDoor::default())).await;
    let session = rig.session("archivable");
    rig.seed(&session, true).await;
    let mut reader = Wire::new(&rig, Value::Null, false).await;
    reader.bind_session(&session).await;
    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    archive(&rig, &mut mover, &session).await;
    for (name, method, params) in [
        ("read", "session.read", json!({})),
        (
            "send",
            "session.send",
            json!({"prompt":"hi", "model":{"provider":"stub","model":"m"}}),
        ),
    ] {
        let body = assert_code(
            reader.management(method, params).await,
            "session_held_elsewhere",
        );
        assert_eq!(
            body["message"],
            format!("This Fonso is archived in {ARCHIVE}.")
        );
        assert_eq!(body["detail"], json!({"archive":ARCHIVE}));
        let bytes = serde_json::to_vec_pretty(&body).unwrap();
        assert_eq!(bytes, READER_SAMPLE, "{name} refusal differs: {body}");
        if let Some(dir) = std::env::var_os("BROCA_HELD_ELSEWHERE_SAMPLES") {
            let dir = PathBuf::from(dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join(format!("{name}-refused-archive.json")), bytes).unwrap();
        }
    }
}

#[tokio::test]
async fn archive_restores_its_transcript_to_the_same_store_under_a_new_cut() {
    let rig = Rig::new("archive-restore", Arc::new(FakeDoor::default())).await;
    let session = rig.session("archivable");
    rig.seed(&session, true).await;
    let mut reader = Wire::new(&rig, Value::Null, false).await;
    reader.bind_session(&session).await;
    let before = reader.management("session.read", json!({})).await.unwrap();
    assert!(!before["messages"].as_array().unwrap().is_empty());

    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    let params = archive(&rig, &mut mover, &session).await;
    assert_code(mover.call("import", params).await, "invalid_state");
    assert_code(
        reader.management("session.read", json!({})).await,
        "session_held_elsewhere",
    );

    // The door presents the archive's bytes under the fresh restore cut id.
    rig.door.seal(BACK);
    let restore = rig.params(BACK, std::slice::from_ref(&session));
    assert_eq!(
        mover.call("diverged", restore.clone()).await.unwrap()["refs"][0]["state"],
        "at_cut"
    );
    mover.call("import", restore.clone()).await.unwrap();
    mover.call("activate", restore).await.unwrap();
    assert!(!rig.fence(&session).with_extension("moved").exists());
    let after = reader.management("session.read", json!({})).await.unwrap();
    assert_eq!(after["messages"], before["messages"]);
}

/// The cut a restore from an archive file names as `sourceCutId`: the one the archive's release
/// above was sealed under.
const SOURCE_CUT: &str = CUT;
/// A restore the driver aborts after its import, before activation.
const ABORTED_RESTORE: &str = "abababababababababababababababab";

/// `params` as a restore from an archive file sends them to `import`, `activate` and `abort`.
fn naming_source_cut(mut params: Value, source_cut: bool) -> Value {
    if source_cut {
        params["sourceCutId"] = json!(SOURCE_CUT);
    }
    params
}

/// Archive a session, then restore it on the same computer: first a restore the driver aborts
/// after its import, then one it completes, each under its own cut id. With `source_cut`, the
/// restore names the archive's cut as `sourceCutId` on `import`, `activate` and `abort`, as a
/// restore from an archive file does; without it, as a driver older than that member does. broca
/// finds the session by its ref and checks the bytes against the door's sealed digest, so both
/// must behave the same.
async fn restore_on_the_archiving_computer(source_cut: bool) {
    let rig = Rig::new("archive-source-cut", Arc::new(FakeDoor::default())).await;
    // A send checks that the session's project folder exists, so the session lives in one.
    let session = BindIdentity::new(rig.root.clone(), "broca", "archivable");
    rig.seed(&session, true).await;
    let mut reader = Wire::new(&rig, Value::Null, false).await;
    reader.bind_session(&session).await;
    let before = reader.management("session.read", json!({})).await.unwrap();
    assert!(!before["messages"].as_array().unwrap().is_empty());
    // What a send answers on a session that never moved, on this rig.
    let control = BindIdentity::new(rig.root.clone(), "broca", "never-moved");
    rig.seed(&control, true).await;
    let mut control_reader = Wire::new(&rig, Value::Null, false).await;
    control_reader.bind_session(&control).await;
    let control_send = control_reader.management("session.send", send()).await;
    if let Err(error) = &control_send {
        assert_ne!(error["code"], "session_held_elsewhere", "{error}");
        assert_ne!(error["code"], "session_moving", "{error}");
    }

    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    let archived_cut = exported(&rig, &mut mover, &session).await;
    let release_request = release(&archived_cut);
    let released = mover
        .call("release", release_request.clone())
        .await
        .unwrap();
    assert_eq!(released, json!({"enforced":true}));
    record_sample("release-archive-request.json", &release_request, source_cut);
    record_sample("release-archive-reply.json", &released, source_cut);
    let tombstone = rig.fence(&session).with_extension("moved");
    assert!(tombstone.exists());
    // The copy the archive's release keeps here, hidden behind its tombstone.
    let archived = rig.stored(&session);
    assert!(!archived.is_empty());

    // An abort during a restore drops only that restore's staging: the archived copy and its
    // tombstone stay exactly as the release left them, so a later restore still finds them.
    rig.door.seal(ABORTED_RESTORE);
    let aborted = rig.params(ABORTED_RESTORE, std::slice::from_ref(&session));
    assert_eq!(
        mover.call("diverged", aborted.clone()).await.unwrap()["refs"][0]["state"],
        "at_cut"
    );
    let aborted = naming_source_cut(aborted, source_cut);
    mover.call("import", aborted.clone()).await.unwrap();
    assert!(rig.staged(ABORTED_RESTORE, &session).exists());
    let abort_reply = mover.call("abort", aborted.clone()).await.unwrap();
    assert_eq!(abort_reply, json!({}));
    assert!(!rig.staged(ABORTED_RESTORE, &session).exists());
    assert_eq!(rig.stored(&session), archived);
    assert!(tombstone.exists());
    assert_code(
        reader.management("session.read", json!({})).await,
        "session_held_elsewhere",
    );
    assert_code(
        reader.management("session.send", send()).await,
        "session_held_elsewhere",
    );
    if source_cut {
        // `sourceCutId` is part of the request a repeat is compared with.
        let mut without = aborted.clone();
        without.as_object_mut().unwrap().remove("sourceCutId");
        assert_code(mover.call("abort", without).await, "id_reused");
    }
    record_sample("abort-request.json", &aborted, source_cut);
    record_sample("abort-reply.json", &abort_reply, source_cut);

    // The restore that completes, under a fresh cut id of its own.
    rig.door.seal(BACK);
    let restore = rig.params(BACK, std::slice::from_ref(&session));
    // A restore's `diverged` carries no `sourceCutId`. The driver aborts the restore unless
    // every ref answers `at_cut`.
    let diverged = mover.call("diverged", restore.clone()).await.unwrap();
    let states = diverged["refs"].as_array().unwrap();
    assert_eq!(states.len(), 1, "{diverged}");
    assert_eq!(states[0]["state"], "at_cut", "{diverged}");
    record_sample("diverged-request.json", &restore, source_cut);
    record_sample("diverged-reply.json", &diverged, source_cut);
    let restore = naming_source_cut(restore, source_cut);
    let imported = mover.call("import", restore.clone()).await.unwrap();
    assert_eq!(imported["items"].as_array().unwrap().len(), 1, "{imported}");
    let activated = mover.call("activate", restore.clone()).await.unwrap();
    assert_eq!(activated, json!({}));
    assert!(!tombstone.exists());
    let after = reader.management("session.read", json!({})).await.unwrap();
    assert_eq!(after["messages"], before["messages"]);
    rig.registry.check_move(&session, true).unwrap();
    // This rig's executor runs no session, so a send that passes every move fence ends at the
    // executor. The restored session's send must end exactly where a send on a session that
    // never moved does.
    let sent = reader.management("session.send", send()).await;
    assert_eq!(sent, control_send, "send after restore");

    let describe = mover.call("describe", json!({})).await.unwrap();
    record_sample("describe-reply.json", &describe, source_cut);
    record_sample("import-request.json", &restore, source_cut);
    record_sample("import-reply.json", &imported, source_cut);
    record_sample("activate-request.json", &restore, source_cut);
    record_sample("activate-reply.json", &activated, source_cut);
}

fn send() -> Value {
    json!({"prompt":"hi", "model":{"provider":"stub","model":"m"}})
}

/// Writes `body` as a reader sample under `BROCA_AGENT_DATA_SAMPLES`, from the restore that names
/// its source cut only.
fn record_sample(name: &str, body: &Value, source_cut: bool) {
    let Some(dir) = std::env::var_os("BROCA_AGENT_DATA_SAMPLES") else {
        return;
    };
    if !source_cut {
        return;
    }
    let dir = PathBuf::from(dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut bytes = serde_json::to_vec_pretty(body).unwrap();
    bytes.push(b'\n');
    std::fs::write(dir.join(name), bytes).unwrap();
}

#[tokio::test]
async fn restore_naming_the_archives_cut_reopens_the_session_and_abort_keeps_the_archived_copy() {
    restore_on_the_archiving_computer(true).await;
}

#[tokio::test]
async fn restore_without_a_source_cut_reopens_the_session_and_abort_keeps_the_archived_copy() {
    restore_on_the_archiving_computer(false).await;
}
