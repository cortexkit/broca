use super::*;

const ARCHIVE: &str = "11112222333344445555666677778888";
pub(super) const DISABLED: &str = "This broca does not accept archive releases yet.";

pub(super) fn enable_if_available(_rig: &mut Rig) {
    #[cfg(feature = "test-hooks")]
    _rig.enable_archive_releases();
}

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
async fn production_archive_release_gate_is_off() {
    let rig = Rig::new("archive-gate-off", Arc::new(FakeDoor::default())).await;
    let session = rig.session("archivable");
    rig.seed(&session, true).await;
    let mut mover = Wire::new(&rig, entorhinal(), true).await;
    assert!(mover
        .call("describe", json!({}))
        .await
        .unwrap()
        .get("archive")
        .is_none());

    let params = rig.params(CUT, std::slice::from_ref(&session));
    let sidecar = rig.fence(&session);
    let authority = broca_module::cut_state::CutStore::new(&rig.root).path(CUT);
    let error = assert_code(
        mover.call("release", release(&params)).await,
        "invalid_request",
    );
    assert_eq!(error["message"], DISABLED);
    assert!(!authority.exists());
    assert!(!sidecar.with_extension("moving").exists());
    assert!(!sidecar.with_extension("moved").exists());

    let params = exported(&rig, &mut mover, &session).await;
    let old_cut = std::fs::read(&authority).unwrap();
    let old_freeze = std::fs::read(sidecar.with_extension("moving")).unwrap();
    let old_store = rig.stored(&session);
    let error = assert_code(
        mover.call("release", release(&params)).await,
        "invalid_request",
    );
    assert_eq!(error["message"], DISABLED);
    assert_eq!(std::fs::read(&authority).unwrap(), old_cut);
    assert_eq!(
        std::fs::read(sidecar.with_extension("moving")).unwrap(),
        old_freeze
    );
    assert_eq!(rig.stored(&session), old_store);
    assert!(!sidecar.with_extension("moved").exists());
}

#[cfg(feature = "test-hooks")]
async fn archive(rig: &Rig, mover: &mut Wire, session: &BindIdentity) -> Value {
    assert_eq!(
        mover.call("describe", json!({})).await.unwrap()["archive"],
        true
    );
    let params = exported(rig, mover, session).await;
    let request = release(&params);
    assert_eq!(
        mover.call("release", request.clone()).await.unwrap(),
        json!({"enforced":true})
    );
    params
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn archive_tombstone_persists_across_restart_and_release_replays() {
    use broca_records::{move_fence, session_storage::StorageClass};
    use broca_session_store::{
        backend::{LocalBackend, SessionAddr},
        head::{self, ArchiveResidence, Residence},
    };

    let mut rig = Rig::new("archive-persistence", Arc::new(FakeDoor::default())).await;
    rig.enable_archive_releases();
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

    // The restarted reader refuses the old copy even with archive writing still disabled.
    let mut reader = Wire::new(&rig, Value::Null, false).await;
    reader.bind_session(&session).await;
    let error = assert_code(
        reader.management("session.read", json!({})).await,
        "session_held_elsewhere",
    );
    assert_eq!(error["detail"]["archive"], ARCHIVE);
    drop(reader);

    let mut writer_rig = rig.reopen().await;
    writer_rig.enable_archive_releases();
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

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn archive_refuses_local_reads_and_sends_with_the_archive_id() {
    let mut rig = Rig::new("archive-refusal", Arc::new(FakeDoor::default())).await;
    rig.enable_archive_releases();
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
        if let Some(dir) = std::env::var_os("BROCA_HELD_ELSEWHERE_SAMPLES") {
            let dir = PathBuf::from(dir);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(
                dir.join(format!("{name}-refused-archive.json")),
                serde_json::to_vec_pretty(&body).unwrap(),
            )
            .unwrap();
        }
    }
}

#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn archive_restores_its_transcript_to_the_same_store_under_a_new_cut() {
    let mut rig = Rig::new("archive-restore", Arc::new(FakeDoor::default())).await;
    rig.enable_archive_releases();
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
