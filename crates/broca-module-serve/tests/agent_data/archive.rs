use super::*;

const ARCHIVE: &str = "11112222333344445555666677778888";

// Published read-refused-archive.json and send-refused-archive.json are byte-identical.
const READER_SAMPLE: &[u8] = br#"{
  "code": "session_held_elsewhere",
  "detail": {
    "archive": "11112222333344445555666677778888"
  },
  "message": "The agent is archived in 11112222333344445555666677778888."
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

    archive(&rig, &mut mover, &session).await;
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
            format!("The agent is archived in {ARCHIVE}.")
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
