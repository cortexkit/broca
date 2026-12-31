use super::*;
use crate::{
    record::{Input, PartKind, Placement, Record, RunEnd, RunStart},
    session::tests::billing_binding::{assert_binding, named_link},
    session::{Session, SessionError},
    setup::SetupStore,
};
use broca_protocol::{
    caller::RunFinishReason,
    content::{ContentBlock, Message, Role},
};
use broca_records::floor::{
    read_floor, BILLING_BINDING_FEATURE, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME,
};
use futures::executor::block_on;

mod catalog_trust;
mod history_identity;
mod left;
mod logical_service_tier;
mod promotions;
mod reply_cleaning;
mod routing_admission;
mod session_hold;
mod spend_resume;
mod tool_removals;

cipher_tests!(billing_binding_move_propagates_only_the_needed_feature);

struct Root(std::path::PathBuf);
impl Root {
    fn new() -> Self {
        Self(
            std::path::PathBuf::from("target/scratch")
                .join(format!("store-move-{}", hex(&crate::keys::random_id().0))),
        )
    }
}
impl Drop for Root {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}
fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/synthetic".into(),
        harness: "test".into(),
        session: "s".into(),
    }
}

fn billing_binding_move_propagates_only_the_needed_feature(cipher: Cipher) {
    block_on(async {
        let key = DeploymentKey::new(7, &[4; 32]).creating(cipher);
        for bound in [false, true] {
            let source = Root::new();
            let store = LocalBackend::new(&source.0);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let features = |root: &Root| read_floor(&root.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
            assert!(!session.head().names(BILLING_BINDING_FEATURE));
            assert!(features(&source).is_empty());
            if bound {
                session.append(&[named_link(false)], true).await.unwrap();
            }
            session
                .append(
                    &[Record::RunStart(Box::new(fixture_run_start(Vec::new())))],
                    true,
                )
                .await
                .unwrap();
            let latch = named_link(true);
            if bound {
                session
                    .append(std::slice::from_ref(&latch), true)
                    .await
                    .unwrap();
            }
            session.seal(None, 100).await.unwrap();
            assert_eq!(session.head().names(BILLING_BINDING_FEATURE), bound);
            assert_eq!(features(&source).contains(BILLING_BINDING_FEATURE), bound);
            if !bound {
                assert!(features(&source).is_empty());
                assert!(!source.0.join(FORMAT_FLOOR_FILENAME).exists());
            }
            session.close().await.unwrap();

            let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
            let export = Export::pinned(&store, &addr(), version, "durable", &key)
                .await
                .unwrap();
            let staging = Root::new();
            let destination = Root::new();
            export.stage(&staging.0, &addr(), &key).await.unwrap();
            assert!(features(&destination).is_empty());
            export
                .activate(&staging.0, &destination.0, &addr(), &key, &destination.0)
                .unwrap();
            assert_eq!(
                features(&destination).contains(BILLING_BINDING_FEATURE),
                bound
            );
            let floor = std::fs::read(destination.0.join(FORMAT_FLOOR_FILENAME)).unwrap();
            let expected: &[u8] = if bound {
                b"{\"floors\":{\"sessions\":38}}\n"
            } else {
                b"{\"floors\":{\"sessions\":8}}\n"
            };
            assert_eq!(floor, expected);

            let moved = LocalBackend::new(&destination.0);
            let reopened = Session::load(&moved, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(reopened.head().names(BILLING_BINDING_FEATURE), bound);
            if bound {
                assert_binding(&reopened.operations.owner, &latch);
            } else {
                assert!(reopened.operations.owner.billing_binding().is_none());
            }
            reopened.close().await.unwrap();
        }
    });
}

async fn history<'a>(
    store: &'a LocalBackend,
    deployment: &DeploymentKey,
) -> Session<&'a LocalBackend> {
    history_with_setup(store, deployment, None, None).await
}

async fn history_with_setup<'a>(
    store: &'a LocalBackend,
    deployment: &DeploymentKey,
    route_floor: Option<&Path>,
    keep_warm: Option<serde_json::Value>,
) -> Session<&'a LocalBackend> {
    let setup_key = deployment.setup_key_for(deployment.new_sessions()).unwrap();
    let (mut setup, _) = SetupStore::new(store, &setup_key)
        .put(PartKind::SystemText, b"synthetic system")
        .await
        .unwrap();
    if route_floor.is_some() {
        // Reuse the existing digest without a second blob write. The record changes its kind.
        setup.kind = PartKind::RoutedPlan;
    }
    let mut session = Session::create(store, addr(), triple(), deployment, false)
        .await
        .unwrap();
    let start = RunStart {
        keep_warm,
        ..fixture_run_start(vec![setup])
    };
    session
        .append(&[Record::RunStart(Box::new(start))], true)
        .await
        .unwrap();
    if let Some(floor) = route_floor {
        assert_routed_floor(floor);
        assert_eq!(
            session.head().features,
            [broca_records::floor::TOOL_ROUTES_FEATURE]
        );
    }
    let media = b"synthetic image";
    let image = serde_json::from_value(serde_json::json!({"kind":"image", "mime":"image/png", "byte_size":media.len(), "sha256":hex(&Sha256::digest(media)), "width":1, "height":1})).unwrap();
    session
        .append_input_media(
            &[Record::Input(Input {
                run_id: "run".into(),
                placement: Placement::RunInput,
                message: std::sync::Arc::new(Message::new(
                    Role::User,
                    vec![
                        ContentBlock::Text {
                            text: "synthetic question".into(),
                        },
                        ContentBlock::Media(image),
                    ],
                )),
                written_at_ms: None,
                submission_id: None,
                notice: None,
                tags_v1: None,
                receipt_seq: None,
                pruned: Vec::new(),
                media: Vec::new(),
            })],
            vec![crate::session::NewInputMedia {
                record: 0,
                message: 0,
                block: 1,
                part: None,
                bytes: media.to_vec(),
            }],
            true,
        )
        .await
        .unwrap();
    session
        .append(
            &[Record::RunEnd(RunEnd {
                run_id: "run".into(),
                reason: RunFinishReason::Completed,
                usage: None,
                ts_ms: None,
                retries_used: 0,
                interrupt_reason: None,
                error: None,
            })],
            true,
        )
        .await
        .unwrap();
    if route_floor.is_none() {
        session.seal(None, 100).await.unwrap();
    }
    session
}

fn fixture_run_start(setup: Vec<crate::record::PartRef>) -> RunStart {
    RunStart {
        run_id: "run".into(),
        model: broca_protocol::request::ModelHandle::new("p", "m"),
        setup,
        renderer_version: 1,
        named_speaker: None,
        kept_notice: None,
        imported_ids: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
        message_marks: None,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
    }
}

fn assert_routed_floor(floor: &Path) {
    assert_eq!(std::fs::read_to_string(floor).unwrap(), "tool-routes/v1\n");
}

#[test]
fn tool_routes_marked_head_rechecks_a_fresh_floor_on_append_without_rewriting_the_head() {
    block_on(async {
        let source = Root::new();
        let fresh = Root::new();
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let store = LocalBackend::new(&source.0);
        let basename = broca_records::floor::FEATURE_FLOOR_FILENAME;
        drop(history_with_setup(&store, &deployment, Some(&source.0.join(basename)), None).await);
        std::fs::create_dir_all(&fresh.0).unwrap();
        let store = LocalBackend::for_state_root(&source.0, &fresh.0);
        let mut session = Session::load(&store, addr(), &triple(), &deployment)
            .await
            .unwrap();
        let key = deployment.setup_key_for(Cipher::None).unwrap();
        let (plan, _) = SetupStore::new(&store, &key)
            .put(PartKind::RoutedPlan, b"synthetic system")
            .await
            .unwrap();
        let version = session.head_version();
        session
            .append(
                &[Record::SetupStub(crate::record::SetupStub {
                    parts: vec![plan],
                    model: broca_protocol::ModelHandle {
                        provider_module_id: "p".into(),
                        model_id: "m".into(),
                    },
                    tool_names: Vec::new(),
                    render_key: None,
                })],
                true,
            )
            .await
            .unwrap();
        assert_routed_floor(&fresh.0.join(basename));
        assert_eq!(session.head_version(), version);
    });
}

#[test]
fn tool_routes_queued_first_plan_fences_its_receipt_before_a_crash_and_drain() {
    block_on(async {
        let source = Root::new();
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let store = LocalBackend::new(&source.0);
        let mut session = history(&store, &deployment).await;
        let mut start = session
            .records_from(0)
            .await
            .unwrap()
            .into_iter()
            .find_map(|(_, r)| match r {
                Record::RunStart(start) => Some(start),
                _ => None,
            })
            .unwrap();
        start.run_id = "active".into();
        session
            .append(&[Record::RunStart(start)], true)
            .await
            .unwrap();

        let key = deployment.setup_key_for(Cipher::None).unwrap();
        let (plan, _) = SetupStore::new(&store, &key).put(PartKind::RoutedPlan,
            br#""{\"tool_items\":[{\"provider\":\"aft\",\"routes\":{\"argument\":\"machine\",\"description\":\"Paired computer\",\"values\":[{\"value\":\"here\",\"provider\":\"aft\"}]}}]}""#,
        ).await.unwrap();
        let queued = Record::QueuedSend(crate::record::QueuedSend {
            wait_for_account: None,
            replaces_send_id: None,
            refuse_spend_limit: None,
            submission_id: "queued-first-plan".into(),
            send_id: Some("first-plan".into()),
            input: vec![Message::new(
                Role::User,
                vec![ContentBlock::Text {
                    text: "wait until the active run finishes".into(),
                }],
            )],
            setup: Vec::new(),
            written_at_ms: None,
            ts_ms: None,
            request: None,
            receipt: Some(serde_json::json!({"manifest":{"parts":[plan],"rest":null}}).into()),
            delivery: None,
            media: Vec::new(),
            message_marks: None,
            named_speaker: None,
            kept_notice: None,
        });
        let floor = source.0.join(broca_records::floor::FEATURE_FLOOR_FILENAME);
        assert!(!floor.exists());
        std::fs::create_dir(&floor).unwrap();
        assert!(session
            .append(std::slice::from_ref(&queued), true)
            .await
            .is_err());
        assert!(
            session.operations.queue.is_empty(),
            "a receipt cannot commit without its floor"
        );
        std::fs::remove_dir(&floor).unwrap();
        session.append(&[queued], true).await.unwrap();
        assert_routed_floor(&floor);
        drop(session);

        let recovered = Session::load(&store, addr(), &triple(), &deployment)
            .await
            .unwrap();
        assert_eq!(
            recovered.operations.queue[0].submission_id,
            "queued-first-plan"
        );
        assert_eq!(recovered.operations.run.as_ref().unwrap().run_id, "active");
        assert!(recovered
            .head()
            .features
            .iter()
            .any(|f| f == broca_records::floor::TOOL_ROUTES_FEATURE));
    });
}

#[test]
fn tool_routes_floor_fences_deduplicated_append_checkpoint_and_move_activation() {
    block_on(async {
        let source = Root::new();
        let staged = Root::new();
        let destination = Root::new();
        let checkpoint_floor = Root::new();
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let store = LocalBackend::new(&source.0);
        let basename = broca_records::floor::FEATURE_FLOOR_FILENAME;
        let session =
            history_with_setup(&store, &deployment, Some(&source.0.join(basename)), None).await;
        drop(session);
        // Re-open the same stored log against a fresh placement floor. A checkpoint still
        // has to fence its publication even when the source head already listed the feature.
        let replacement = LocalBackend::for_state_root(&source.0, &checkpoint_floor.0);
        std::fs::create_dir_all(&checkpoint_floor.0).unwrap();
        let mut session = Session::load(&replacement, addr(), &triple(), &deployment)
            .await
            .unwrap();
        session.seal(None, 100).await.unwrap();
        assert_routed_floor(&checkpoint_floor.0.join(basename));
        drop(session);
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        export.stage(&staged.0, &addr(), &deployment).await.unwrap();
        let floor = destination.0.join(basename);
        std::fs::create_dir_all(&floor).unwrap();
        assert!(export
            .activate(
                &staged.0,
                &destination.0,
                &addr(),
                &deployment,
                &destination.0
            )
            .is_err());
        let receiver = LocalBackend::new(&destination.0);
        assert!(receiver.read_head(&addr()).await.unwrap().is_none());
        std::fs::remove_dir(&floor).unwrap();
        export
            .activate(
                &staged.0,
                &destination.0,
                &addr(),
                &deployment,
                &destination.0,
            )
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&floor).unwrap(),
            "record-fields/v1\nrecord-fields/v2\nrecord-fields/v3\nrecord-fields/v4\nrecord-fields/v7\nrecord-fields/v8\ntool-routes/v1\n"
        );
        assert!(receiver.read_head(&addr()).await.unwrap().is_some());
    });
}

#[test]
fn record_fields_floor_fences_a_move_without_declared_features() {
    use broca_records::floor::FEATURE_FLOOR_FILENAME;

    block_on(async {
        let source = Root::new();
        let staged = Root::new();
        let destination = Root::new();
        let deployment = DeploymentKey::new(7, &[4; 32]).creating(Cipher::None);
        let store = LocalBackend::new(&source.0);
        let keep_warm = serde_json::json!("tool_waits");
        let session = history_with_setup(&store, &deployment, None, Some(keep_warm.clone())).await;
        assert!(session.head().features.is_empty());
        drop(session);
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        export.stage(&staged.0, &addr(), &deployment).await.unwrap();

        let floor = destination.0.join(FEATURE_FLOOR_FILENAME);
        let class_root = destination.0.join("session-store-durable");
        let receiver = LocalBackend::new(&class_root);
        let activate =
            || export.activate(&staged.0, &class_root, &addr(), &deployment, &destination.0);
        std::fs::create_dir_all(&floor).unwrap();
        assert!(
            matches!(activate(), Err(Error::Backend(_))),
            "activation must fail if it cannot raise the receiver's floor"
        );
        assert!(
            !class_root.exists(),
            "activation published no session files"
        );
        std::fs::remove_dir(&floor).unwrap();

        activate().unwrap();
        assert_eq!(
            std::fs::read_to_string(&floor).unwrap(),
            "record-fields/v1\nrecord-fields/v2\nrecord-fields/v3\nrecord-fields/v4\nrecord-fields/v7\nrecord-fields/v8\n"
        );
        let received = Session::load(&receiver, addr(), &triple(), &deployment)
            .await
            .unwrap();
        let start = received
            .operations
            .run
            .as_ref()
            .unwrap()
            .start
            .as_ref()
            .unwrap();
        assert_eq!(start.keep_warm.as_ref(), Some(&keep_warm));
    });
}

#[test]
fn ciphertext_and_plain_exports_roundtrip_with_setup_deduplication() {
    use broca_records::floor::{self, FEATURE_FLOOR_FILENAME, FORMAT_FLOOR_FILENAME};

    block_on(async {
        for cipher in [Cipher::XChaCha20Poly1305, Cipher::None] {
            let source = Root::new();
            let staging = Root::new();
            let destination = Root::new();
            let deployment = DeploymentKey::new(7, &[4; 32]).creating(cipher);
            let store = LocalBackend::new(&source.0);
            let source_feature_floor = source.0.join(FEATURE_FLOOR_FILENAME);
            let source_format_floor = source.0.join(FORMAT_FLOOR_FILENAME);
            floor::raise_floor(&source_feature_floor, &[floor::SESSION_STORAGE_FEATURE]).unwrap();
            let source_features = std::fs::read(&source_feature_floor).unwrap();
            let source_format = std::fs::read(&source_format_floor).unwrap();
            let session = history(&store, &deployment).await;
            assert!(!session
                .head()
                .features
                .iter()
                .any(|name| name == floor::ANSWER_CHECK_FEATURE));
            let before = (
                session.conversation.encode(),
                session.operations.encode(),
                session.records_from(0).await.unwrap(),
            );
            drop(session);
            let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
            let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
                .await
                .unwrap();
            let bytes = export.encode();
            if cipher != Cipher::None {
                assert!(!bytes
                    .windows(b"synthetic question".len())
                    .any(|bytes| bytes == b"synthetic question"));
                assert!(!bytes
                    .windows(b"synthetic system".len())
                    .any(|bytes| bytes == b"synthetic system"));
            }
            freeze(&store, &addr(), version, "cut", &deployment)
                .await
                .unwrap();
            assert_eq!(
                crate::session::collect_stored(&store, &addr(), &deployment, u64::MAX)
                    .await
                    .unwrap(),
                0
            );
            assert_eq!(
                Export::pinned(&store, &addr(), version, "durable", &deployment)
                    .await
                    .unwrap()
                    .encode(),
                bytes
            );
            let incoming = Export::decode(&bytes, &addr(), &deployment).unwrap();
            incoming
                .stage(&staging.0, &addr(), &deployment)
                .await
                .unwrap();
            let setup_path = incoming
                .files
                .keys()
                .find(|path| path.starts_with("setup/") || path.starts_with("setup-plain/"))
                .unwrap();
            let setup_file = destination.0.join(setup_path);
            broca_owner_only::create_dir_all(setup_file.parent().unwrap()).unwrap();
            std::fs::write(&setup_file, &incoming.files[setup_path]).unwrap();
            let modified = setup_file.metadata().unwrap().modified().unwrap();
            incoming
                .activate(
                    &staging.0,
                    &destination.0,
                    &addr(),
                    &deployment,
                    &destination.0,
                )
                .unwrap();
            incoming
                .activate(
                    &staging.0,
                    &destination.0,
                    &addr(),
                    &deployment,
                    &destination.0,
                )
                .unwrap();
            assert_eq!(setup_file.metadata().unwrap().modified().unwrap(), modified);
            let receiver = LocalBackend::new(&destination.0);
            let view = Session::view(&receiver, addr(), &triple(), &deployment)
                .await
                .unwrap();
            assert!(!view
                .head()
                .features
                .iter()
                .any(|name| name == floor::ANSWER_CHECK_FEATURE));
            let features =
                std::fs::read_to_string(destination.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
            assert!(!features
                .lines()
                .any(|name| name == floor::ANSWER_CHECK_FEATURE));
            let format: serde_json::Value = serde_json::from_slice(
                &std::fs::read(destination.0.join(FORMAT_FLOOR_FILENAME)).unwrap(),
            )
            .unwrap();
            assert!(format["floors"]["sessions"].as_u64().unwrap() < 27);
            assert_eq!(
                std::fs::read(source_feature_floor).unwrap(),
                source_features
            );
            assert_eq!(std::fs::read(source_format_floor).unwrap(), source_format);
            assert_eq!(
                (
                    view.conversation.encode(),
                    view.operations.encode(),
                    view.records_from(0).await.unwrap()
                ),
                before
            );
            assert_eq!(
                Export::pinned(&receiver, &addr(), version, "durable", &deployment)
                    .await
                    .unwrap()
                    .encode(),
                bytes
            );
        }
    });
}

#[test]
fn missing_deployment_key_refuses_before_staging_and_checksums_refuse_damage() {
    block_on(async {
        let source = Root::new();
        let staging = Root::new();
        let deployment = DeploymentKey::new(7, &[4; 32]);
        let store = LocalBackend::new(&source.0);
        drop(history(&store, &deployment).await);
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        let mut bytes = export.encode();
        for key in [DeploymentKey::unloaded(7), DeploymentKey::new(8, &[4; 32])] {
            assert!(matches!(
                Export::decode(&bytes, &addr(), &key),
                Err(Error::DeploymentKeyMissing(7))
            ));
            assert!(matches!(
                export.stage(&staging.0, &addr(), &key).await,
                Err(Error::DeploymentKeyMissing(7))
            ));
            assert!(!staging.0.exists());
        }
        *bytes.last_mut().unwrap() ^= 1;
        assert!(
            matches!(Export::decode(&bytes, &addr(), &deployment), Err(Error::Invalid(reason)) if reason.contains("SHA-256"))
        );
    });
}

#[test]
fn export_header_names_the_loaded_deployment_wrapper_not_the_first_wrapper() {
    block_on(async {
        let source = Root::new();
        let store = LocalBackend::new(&source.0);
        let deployment = DeploymentKey::new(7, &[4; 32]);
        drop(history(&store, &deployment).await);
        let (stored, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let (mut head, key) = head::open(&stored, &deployment).unwrap();
        let mut other = head.keys[0].clone();
        other.deployment = 8;
        head.keys.insert(0, other);
        store
            .write_head(
                &addr(),
                &head::seal(&head, &key),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();
        let export = Export::pinned(&store, &addr(), version + 1, "durable", &deployment)
            .await
            .unwrap();
        assert_eq!(export.header.deployment_key, Some(7));
    });
}

#[test]
fn frozen_reads_work_writers_refuse_release_fences_both_and_abort_is_cut_owned() {
    block_on(async {
        let source = Root::new();
        let store = LocalBackend::new(&source.0);
        let deployment = DeploymentKey::new(7, &[4; 32]);
        drop(history(&store, &deployment).await);
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        freeze(&store, &addr(), version, "cut", &deployment)
            .await
            .unwrap();
        abort(&store, &addr(), "other", &deployment).await.unwrap();
        assert!(Session::view(&store, addr(), &triple(), &deployment)
            .await
            .is_ok());
        assert!(
            matches!(Session::load(&store, addr(), &triple(), &deployment).await, Err(SessionError::SessionMoving { cut_id }) if cut_id == "cut")
        );
        abort(&store, &addr(), "cut", &deployment).await.unwrap();
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        freeze(&store, &addr(), version, "cut2", &deployment)
            .await
            .unwrap();
        for kept in store.head_versions(&addr()).unwrap() {
            // Opened for writing: Windows refuses to set a read-only handle's times.
            std::fs::OpenOptions::new()
                .write(true)
                .open(source.0.join(format!("heads/{}/v/{kept}", addr().0)))
                .unwrap()
                .set_modified(std::time::SystemTime::UNIX_EPOCH)
                .unwrap();
        }
        const BOX: &str = "0123456789abcdef0123456789abcdef";
        release(&store, &addr(), "cut2", "receiver", Some(BOX), &deployment)
            .await
            .unwrap();
        assert!(store.read_head_version(&addr(), version).unwrap().is_some());
        release(&store, &addr(), "cut2", "receiver", Some(BOX), &deployment)
            .await
            .unwrap();
        // A repeat that drops or changes the box id is another release, which the move refuses.
        assert!(
            release(&store, &addr(), "cut2", "receiver", None, &deployment)
                .await
                .is_err()
        );
        abort(&store, &addr(), "cut2", &deployment).await.unwrap();
        // A refused caller is told the receiving computer's box id, never the backup author id.
        assert!(
            matches!(Session::view(&store, addr(), &triple(), &deployment).await, Err(SessionError::SessionMoved { holder }) if holder.as_deref() == Some(BOX))
        );
        assert!(
            matches!(Session::load(&store, addr(), &triple(), &deployment).await, Err(SessionError::SessionMoved { holder }) if holder.as_deref() == Some(BOX))
        );
    });
}

#[test]
fn activation_resumes_after_each_file_rename_and_rejects_unreachable_files_before_staging() {
    block_on(async {
        let source = Root::new();
        let store = LocalBackend::new(&source.0);
        let deployment = DeploymentKey::new(7, &[4; 32]);
        drop(history(&store, &deployment).await);
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let mut export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        let head_path = format!("heads/{}/head", addr().0);
        let paths: Vec<_> = export
            .files
            .keys()
            .filter(|path| **path != head_path)
            .chain(std::iter::once(&head_path))
            .cloned()
            .collect();
        for cut in 0..=paths.len() {
            let staging = Root::new();
            let destination = Root::new();
            export
                .stage(&staging.0, &addr(), &deployment)
                .await
                .unwrap();
            // A crash loses the stack after any subset of completed renames. No head is
            // published until the last one, and repeating activation completes the rest.
            for path in paths.iter().take(cut) {
                let destination = destination.0.join(path);
                broca_owner_only::create_dir_all(destination.parent().unwrap()).unwrap();
                std::fs::rename(staging.0.join(path), destination).unwrap();
            }
            if cut < paths.len() {
                assert!(!destination.0.join(&head_path).exists());
            }
            export
                .activate(
                    &staging.0,
                    &destination.0,
                    &addr(),
                    &deployment,
                    &destination.0,
                )
                .unwrap();
            let receiver = LocalBackend::new(&destination.0);
            assert!(
                crate::session::restore::check(&receiver, &addr(), &deployment)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        export.files.insert(
            format!("objects/{}/unreachable/file", addr().0),
            b"must not be written".to_vec(),
        );
        let staging = Root::new();
        assert!(export
            .stage(&staging.0, &addr(), &deployment)
            .await
            .is_err());
        assert!(!staging.0.exists());
        export.files.insert("../escaped".into(), vec![]);
        assert!(Export::decode(&export.encode(), &addr(), &deployment).is_err());
    });
}

#[test]
fn stream_frames_skip_old_exports_and_preserve_partial_admission_tails() {
    block_on(async {
        let source = Root::new();
        let store = LocalBackend::new(&source.0);
        let deployment = DeploymentKey::new(7, &[4; 32]);
        drop(history(&store, &deployment).await);
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let mut export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        let first = append_stream(&[], &export);
        export.checks.insert("head".into(), "newest".into());
        let second = append_stream(&first, &export);
        assert_eq!(last_export(&second).unwrap(), export.encode());
        assert_eq!(covered_stream(&second, first.len() as u64).unwrap(), first);
        let partial = first.len() + (second.len() - first.len()) / 2;
        assert_eq!(covered_stream(&second, partial as u64).unwrap(), second);
        let path = source.0.join("stream");
        std::fs::write(&path, &second).unwrap();
        assert_eq!(
            stream_prefix(&path, partial as u64).unwrap(),
            second.len() as u64
        );
        let (latest, end, digest) = stream_file(&path, u64::MAX).unwrap();
        assert_eq!(latest, append_stream(&[], &export));
        assert_eq!(end, second.len() as u64);
        assert_eq!(digest, hex(&Sha256::digest(&second)));
        let planned = planned_stream(&path, first.len() as u64, &latest).unwrap();
        let written = append_stream_file(&path, first.len() as u64, &latest).unwrap();
        assert_eq!(planned, written);
        assert_eq!(std::fs::read(&path).unwrap(), second);
        std::fs::write(&path, &second[..partial]).unwrap();
        assert!(stream_prefix(&path, partial as u64).is_err());
        assert!(covered_stream(&second[..partial], partial as u64).is_err());
        assert!(covered_stream(&first, partial as u64).is_err());
        assert!(last_export(&second[..second.len() - 1]).is_err());
        let mut corrupted = second.clone();
        *corrupted.last_mut().unwrap() ^= 1;
        assert!(covered_stream(&corrupted, partial as u64).is_err());
        assert!(last_export(&corrupted).is_err());
        assert_eq!(
            covered_stream(&corrupted, first.len() as u64).unwrap(),
            first
        );
        assert!(last_export(&[second.as_slice(), b"trailing"].concat()).is_err());
    });
}

/// The walk a repaired stream copy must pass names the first frame that is damaged or runs
/// past the checked end, and the prefix digest is the plain SHA-256 the door reports.
#[test]
fn frame_fault_names_the_first_bad_or_unfinished_frame() {
    block_on(async {
        let source = Root::new();
        let store = LocalBackend::new(&source.0);
        let deployment = DeploymentKey::new(7, &[4; 32]);
        drop(history(&store, &deployment).await);
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        let first = append_stream(&[], &export);
        let second = append_stream(&first, &export);
        let path = source.0.join("stream");
        std::fs::write(&path, &second).unwrap();
        let end = second.len() as u64;
        assert_eq!(frame_fault(&path, end).unwrap(), None);
        assert_eq!(frame_fault(&path, first.len() as u64).unwrap(), None);
        assert_eq!(
            prefix_digest(&path, first.len() as u64).unwrap(),
            hex(&Sha256::digest(&first))
        );
        assert!(prefix_digest(&path, end + 1).is_err());
        // A frame cut short by the checked end is named, as is a header cut short.
        assert_eq!(
            frame_fault(&path, end - 1).unwrap(),
            Some(first.len() as u64)
        );
        assert_eq!(
            frame_fault(&path, first.len() as u64 + 39).unwrap(),
            Some(first.len() as u64)
        );
        assert_eq!(frame_fault(&path, 3).unwrap(), Some(0));
        // A body byte that no longer matches its frame's hash is named by the frame's start.
        let mut corrupted = second.clone();
        corrupted[first.len() + 45] ^= 1;
        std::fs::write(&path, &corrupted).unwrap();
        assert_eq!(frame_fault(&path, end).unwrap(), Some(first.len() as u64));
        assert_eq!(frame_fault(&path, first.len() as u64).unwrap(), None);
        let mut header = second;
        header[0] ^= 1;
        std::fs::write(&path, &header).unwrap();
        assert_eq!(frame_fault(&path, end).unwrap(), Some(0));
    });
}

#[test]
fn a_new_local_setup_is_a_difference_not_a_missing_part() {
    block_on(async {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = DeploymentKey::new(1, &[7; 32]).creating(cipher);
            let mut session = history(&store, &key).await;
            let version = session.position().version;
            let cut = Export::pinned(&store, &addr(), version, "durable", &key)
                .await
                .unwrap();
            assert!(cut
                .matches_pinned(&store, &addr(), version, &key)
                .await
                .unwrap());

            let setup = key.setup_key_for(cipher).unwrap();
            let (part, _) = SetupStore::new(&store, &setup)
                .put(PartKind::SystemText, b"local setup after restore")
                .await
                .unwrap();
            let mut start = fixture_run_start(vec![part]);
            start.run_id = "new-local-run".into();
            session
                .append(&[Record::RunStart(Box::new(start))], true)
                .await
                .unwrap();
            let current = session.position().version;
            let local = Export::pinned(&store, &addr(), current, "durable", &key)
                .await
                .unwrap();
            let added = local
                .files
                .keys()
                .find(|name| {
                    (name.starts_with("setup/") || name.starts_with("setup-plain/"))
                        && !cut.files.contains_key(*name)
                })
                .unwrap();
            assert!(local
                .matches_pinned(&store, &addr(), current, &key)
                .await
                .unwrap());
            assert!(!cut
                .matches_pinned(&store, &addr(), current, &key)
                .await
                .unwrap());

            // A genuinely missing local part still prevents a comparison.
            std::fs::remove_file(root.0.join(added)).unwrap();
            assert!(cut
                .matches_pinned(&store, &addr(), current, &key)
                .await
                .is_err());
            assert!(local
                .matches_pinned(&store, &addr(), current, &key)
                .await
                .is_err());
        }
    });
}

#[test]
fn a_pinned_move_preserves_its_setup_names_after_another_key_loads() {
    block_on(async {
        let source = Root::new();
        let store = LocalBackend::new(&source.0);
        let old = DeploymentKey::new(7, &[4; 32]);
        let session = history(&store, &old).await;
        let version = session.position().version;
        let cut = Export::pinned(&store, &addr(), version, "durable", &old)
            .await
            .unwrap();
        let shared = DeploymentKey::new(9, &[8; 32]);
        shared.install(old);
        SetupStore::new(&store, &shared.setup_key())
            .put(PartKind::SystemText, b"synthetic system")
            .await
            .unwrap();
        let fresh = Export::pinned(&store, &addr(), version, "durable", &shared)
            .await
            .unwrap();
        assert_ne!(
            fresh.files.keys().collect::<Vec<_>>(),
            cut.files.keys().collect::<Vec<_>>()
        );
        let decoded = Export::decode(&cut.encode(), &addr(), &shared).unwrap();
        decoded.validate(&addr(), &shared).await.unwrap();
        assert!(decoded
            .matches_pinned(&store, &addr(), version, &shared)
            .await
            .unwrap());
    });
}

/// Every regular file under `root`, by its path below `root`.
fn files_under(root: &Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<std::path::PathBuf, Vec<u8>>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(root, &path, out);
            } else {
                let bytes = std::fs::read(&path).unwrap();
                out.insert(path.strip_prefix(root).unwrap().to_owned(), bytes);
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

#[test]
fn staged_check_finds_damage_without_writing_and_accepts_only_matching_renames_on_resume() {
    block_on(async {
        let source = Root::new();
        let staging = Root::new();
        let destination = Root::new();
        // Encrypted, so a second copy of a setup part has other bytes under the same name.
        let deployment = DeploymentKey::new(7, &[4; 32]);
        let store = LocalBackend::new(&source.0);
        drop(history(&store, &deployment).await);
        let (_, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let export = Export::pinned(&store, &addr(), version, "durable", &deployment)
            .await
            .unwrap();
        export
            .stage(&staging.0, &addr(), &deployment)
            .await
            .unwrap();
        let log = export
            .files
            .keys()
            .find(|path| path.starts_with("logs/"))
            .unwrap()
            .clone();
        let setup_key = deployment.setup_key_for(Cipher::XChaCha20Poly1305).unwrap();
        let setup = format!(
            "setup/{}",
            setup_key.name(&crate::setup::digest(b"synthetic system"))
        );
        assert!(export.files.contains_key(&setup));
        let head = format!("heads/{}/head", addr().0);
        // Each check leaves both trees exactly as it found them.
        let check = |resuming: bool| {
            let before = (files_under(&staging.0), files_under(&destination.0));
            let found = export
                .check_staged(&staging.0, &destination.0, resuming)
                .unwrap();
            assert_eq!(
                (files_under(&staging.0), files_under(&destination.0)),
                before
            );
            found
        };
        let found = |resuming: bool| check(resuming).found;
        let put = |root: &Path, path: &str, bytes: &[u8]| {
            let file = root.join(path);
            broca_owner_only::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, bytes).unwrap();
        };
        assert_eq!(found(false), StagedFiles::Ready);
        assert_eq!(found(true), StagedFiles::Ready);

        // A truncated staged log, and then a truncated staged head, is damage either way.
        for path in [&log, &head] {
            let original = &export.files[path];
            put(&staging.0, path, &original[..original.len() - 1]);
            assert_eq!(found(false), StagedFiles::Damaged, "{path}");
            assert_eq!(found(true), StagedFiles::Damaged, "{path}");
            put(&staging.0, path, original);
        }

        // Something other than a plain file where a staged file belongs, or a file where its
        // folder belongs, is damage.
        std::fs::remove_file(staging.0.join(&head)).unwrap();
        std::fs::create_dir(staging.0.join(&head)).unwrap();
        assert_eq!(found(false), StagedFiles::Damaged);
        assert_eq!(found(true), StagedFiles::Damaged);
        std::fs::remove_dir(staging.0.join(&head)).unwrap();
        put(&staging.0, &head, &export.files[&head]);
        let logs = staging.0.join(&log).parent().unwrap().to_owned();
        std::fs::rename(&logs, staging.0.join("moved-logs")).unwrap();
        std::fs::write(&logs, b"not a folder").unwrap();
        assert_eq!(found(false), StagedFiles::Damaged);
        std::fs::remove_file(&logs).unwrap();
        std::fs::rename(staging.0.join("moved-logs"), &logs).unwrap();
        assert_eq!(found(false), StagedFiles::Ready);

        // The same at a destination can't be repaired by staging, even with staging intact.
        let target = destination.0.join(&log);
        broca_owner_only::create_dir_all(&target).unwrap();
        assert_eq!(found(false), StagedFiles::DestinationInvalid);
        assert_eq!(found(true), StagedFiles::DestinationInvalid);
        std::fs::remove_dir(&target).unwrap();
        let folder = target.parent().unwrap();
        std::fs::remove_dir(folder).unwrap();
        std::fs::write(folder, b"not a folder").unwrap();
        assert_eq!(found(false), StagedFiles::DestinationInvalid);
        std::fs::remove_dir_all(&destination.0).unwrap();
        assert_eq!(found(false), StagedFiles::Ready);

        // A fresh activation needs every staged file, setup included, even where a live copy
        // already holds the same bytes; a staged setup copy that differs is damage too.
        put(&destination.0, &setup, &export.files[&setup]);
        put(&staging.0, &setup, b"other ciphertext");
        assert_eq!(found(false), StagedFiles::Damaged);
        assert_eq!(found(true), StagedFiles::Damaged);
        std::fs::remove_file(staging.0.join(&setup)).unwrap();
        assert_eq!(found(false), StagedFiles::Damaged);
        // Resuming, a setup file already renamed into place is accepted.
        assert_eq!(found(true), StagedFiles::Ready);
        put(&staging.0, &setup, &export.files[&setup]);
        std::fs::remove_file(destination.0.join(&setup)).unwrap();

        // A live setup copy with other bytes is kept by activation, so it is listed for the
        // caller to prove: another valid encryption of the part passes, a damaged one fails,
        // and one of another length can't be the part at all.
        SetupStore::new(&LocalBackend::new(&destination.0), &setup_key)
            .put(PartKind::SystemText, b"synthetic system")
            .await
            .unwrap();
        let copy = std::fs::read(destination.0.join(&setup)).unwrap();
        assert_ne!(copy, export.files[&setup]);
        let listed = check(false);
        assert_eq!(listed.found, StagedFiles::Ready);
        assert_eq!(
            listed.other_setup,
            BTreeMap::from([(setup.clone(), copy.clone())])
        );
        export
            .validate_with_setup(&addr(), &deployment, &listed.other_setup)
            .await
            .unwrap();
        let mut damaged = copy.clone();
        *damaged.last_mut().unwrap() ^= 1;
        put(&destination.0, &setup, &damaged);
        let listed = check(false);
        assert_eq!(listed.found, StagedFiles::Ready);
        assert!(matches!(
            export
                .validate_with_setup(&addr(), &deployment, &listed.other_setup)
                .await,
            Err(Error::Invalid(_))
        ));
        put(&destination.0, &setup, &copy[1..]);
        assert_eq!(found(false), StagedFiles::DestinationInvalid);
        assert!(export
            .validate_with_setup(
                &addr(),
                &deployment,
                &BTreeMap::from([(log.clone(), Vec::new())])
            )
            .await
            .is_err());
        std::fs::remove_file(destination.0.join(&setup)).unwrap();

        // A log gone from staging: never accepted fresh; on resume only when its live copy holds
        // exactly the cut's bytes.
        std::fs::remove_file(staging.0.join(&log)).unwrap();
        assert_eq!(found(false), StagedFiles::Damaged);
        assert_eq!(found(true), StagedFiles::Damaged);
        put(&destination.0, &log, b"another log");
        assert_eq!(found(true), StagedFiles::Damaged);
        put(&destination.0, &log, &export.files[&log]);
        assert_eq!(found(false), StagedFiles::Damaged);
        assert_eq!(found(true), StagedFiles::Ready);

        // The resumed activation finishes, and its result checks as fully renamed, even with
        // the staging folder gone.
        export
            .activate(
                &staging.0,
                &destination.0,
                &addr(),
                &deployment,
                &destination.0,
            )
            .unwrap();
        assert_eq!(found(false), StagedFiles::Damaged);
        assert_eq!(found(true), StagedFiles::Ready);
        std::fs::remove_dir_all(&staging.0).unwrap();
        assert_eq!(found(false), StagedFiles::Damaged);
        assert_eq!(found(true), StagedFiles::Ready);
    });
}
