use std::path::PathBuf;

use broca_core::media_validation::inspect_media;
use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, Message, Role};
use broca_protocol::json::Json;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr, SessionBackend};
use broca_session_store::record::{QueueEnd, QueuedSend, Record, Retraction, RunEnd, Steer};
use broca_session_store::session::{NewInputMedia, Session};

use super::*;
use crate::serve::ServeError;

mod controls;
mod isolation;
mod private_logs;
#[cfg(feature = "test-clock")]
mod send_stage;

pub(in super::super) const ORIGIN: [u8; 16] = [
    0x00, 0x80, 0xff, 0x0a, 0x7f, 0x22, 0x10, 0x41, 0x01, 0x02, 0x03, 0xfe, 0x55, 0xaa, 0x00, 0x1b,
];
pub(in super::super) const ID: &str =
    "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
// Calculated independently using hashlib over the domain, raw origin bytes and ASCII ID.
pub(in super::super) const TAG: &str =
    "0f09d280d32158288862efd081f013a9e8cae09ffe9af518feb25008dfed4780";

#[derive(Clone, Copy, Debug)]
pub(in super::super) enum Acceptance {
    Direct,
    Queued,
    RefusedAfterQueue,
    QueuedBeforeFirstRun,
    Steer,
}

pub(in super::super) fn entry(tag: &str, bytes: &[u8], mime: &str) -> Value {
    json!({"tag": tag, "sha256": digest(bytes), "bytes": bytes.len(), "mime": mime})
}

pub(in super::super) fn origin(store: &Side) -> PathBuf {
    store.dir.join("media-uploads/origin")
}

fn end() -> Record {
    Record::RunEnd(RunEnd {
        run_id: "seed".into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

pub(in super::super) async fn plant(
    store: &Side,
    key: &BindIdentity,
    owner: &BindPrincipal,
    acceptance: Acceptance,
    links: Vec<Value>,
    reference: broca_protocol::MediaRef,
    bytes: &[u8],
) -> Session<LocalBackend> {
    let runtime = store.registry.store_runtime().unwrap();
    let mut session = Session::create(
        runtime.backend(StorageClass::Ordinary),
        SessionAddr(broca_core::session_addr(key)),
        crate::store_open::triple(key),
        runtime.deployment(),
        false,
    )
    .await
    .unwrap();
    let Record::RunStart(mut start) = cold_read::start() else {
        unreachable!()
    };
    start.seeded = None;
    start.principal = Some(json!(owner));
    let broca_protocol::SendScope::Stamped(stamped) = head_scope(owner.clone()) else {
        unreachable!()
    };
    start.scope = Some(json!(stamped.scope));
    if matches!(acceptance, Acceptance::Direct) && !links.is_empty() {
        start.run_choices = Some(json!({"record": {"uploads": links}}));
    }
    let receipt = || (!links.is_empty()).then(|| Json::from_value(&json!({"uploads": links})));
    let text = ContentBlock::Text {
        text: "look".into(),
    };
    let photo = vec![text.clone(), ContentBlock::Media(reference)];
    let message = || vec![Message::new(Role::User, photo.clone())];
    let before_first_run = matches!(acceptance, Acceptance::QueuedBeforeFirstRun);
    let mut records = if before_first_run {
        Vec::new()
    } else {
        vec![Record::RunStart(start)]
    };
    let mut media = NewInputMedia {
        record: 1,
        message: 0,
        block: 1,
        part: None,
        bytes: bytes.to_vec(),
    };
    match acceptance {
        Acceptance::Direct => records.extend(cold_read::input(1, photo)),
        other => {
            if !before_first_run {
                records.extend(cold_read::input(1, vec![text]));
            }
            media.record = records.len();
            match other {
                Acceptance::Steer => records.push(Record::Steer(Steer {
                    named_speaker: None,
                    kept_notice: None,
                    media: Vec::new(),
                    input: message(),
                    written_at_ms: None,
                    tags_v1: None,
                    receipt: receipt(),
                    message_marks: None,
                })),
                _ => {
                    records.push(Record::QueuedSend(QueuedSend {
                        wait_for_account: None,
                        replaces_send_id: None,
                        refuse_spend_limit: None,
                        named_speaker: None,
                        kept_notice: None,
                        media: Vec::new(),
                        submission_id: "submission".into(),
                        send_id: None,
                        input: message(),
                        setup: Vec::new(),
                        written_at_ms: None,
                        ts_ms: None,
                        request: None,
                        receipt: receipt(),
                        delivery: None,
                        message_marks: None,
                    }));
                    if before_first_run || matches!(other, Acceptance::RefusedAfterQueue) {
                        records.push(Record::Retraction(Retraction {
                            submission_id: "submission".into(),
                            failure: (!before_first_run).then(|| json!({"run_id": "undelivered", "error": {"code": "catalog_withdrawn"}})),
                            ended: (!before_first_run).then(|| QueueEnd {
                                reason: json!({"kind": "catalog_withdrawn"}),
                                at_ms: 1_000,
                            }),
                        }));
                    }
                }
            }
        }
    }
    if !before_first_run {
        records.push(end());
    }
    session
        .append_input_media(&records, vec![media], true)
        .await
        .unwrap();
    session
}

async fn seal_and_reopen(store: &Side, mut writer: Session<LocalBackend>) -> LineageRegistry {
    let previous = writer.position();
    writer.seal(None, 1_000).await.unwrap();
    assert_ne!(previous, writer.position());
    writer.close().await.unwrap();
    registry_at(&store.dir, Vec::new(), store.cipher).await
}

async fn link_actor(store: &Side) -> crate::store_actor::StoreActor<LocalBackend> {
    let runtime = store.registry.store_runtime().unwrap();
    let session = Session::load(
        runtime.backend(StorageClass::Ordinary),
        SessionAddr(broca_core::session_addr(&store.key)),
        &crate::store_open::triple(&store.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    assert!(!session.has_saved_named_media());
    crate::store_actor::StoreActor::new(
        store.key.clone(),
        session,
        Arc::new(crate::store_actor::tests::executor(Vec::new(), None)),
        Box::new(broca_session_loop::parts::MemoryParts::default()),
    )
    .with_uploads(broca_core::media_uploads::Uploads::at(&store.dir))
}

#[derive(Clone, Copy, Debug)]
pub(in super::super) enum Operation {
    Status,
    Append,
    Commit,
}

pub(in super::super) const OPERATIONS: [Operation; 3] =
    [Operation::Status, Operation::Append, Operation::Commit];

impl Operation {
    pub(in super::super) async fn call(
        self,
        registry: &LineageRegistry,
        key: &BindIdentity,
        id: &str,
    ) -> Result<Value, ServeError> {
        self.call_as(registry, key, id, &core()).await
    }

    async fn call_as(
        self,
        registry: &LineageRegistry,
        key: &BindIdentity,
        id: &str,
        principal: &BindPrincipal,
    ) -> Result<Value, ServeError> {
        let (method, params) = match self {
            Self::Status => ("session.upload_status", json!({"upload_id": id})),
            Self::Append => (
                "session.upload_append",
                json!({"upload_id": id, "offset": 0, "data": "eA=="}),
            ),
            Self::Commit => ("session.upload_commit", json!({"upload_id": id})),
        };
        ServeHandler::upload(
            registry,
            key,
            Some(principal),
            &head_scope(core()),
            method,
            params,
        )
        .await
    }

    pub(in super::super) fn assert_linked(
        self,
        result: Result<Value, ServeError>,
        id: &str,
        bytes: &[u8],
        mime: &str,
    ) {
        match self {
            Self::Status => assert_eq!(
                result.unwrap(),
                json!({"state": "committed", "received": bytes.len()})
            ),
            Self::Commit => assert_eq!(
                result.unwrap(),
                json!({"state": "committed", "sha256": digest(bytes), "bytes": bytes.len(), "mime": mime})
            ),
            Self::Append => assert_upload_error(result, id, "invalid_params", Some("upload_id")),
        }
    }

    fn assert_gone(self, result: Result<Value, ServeError>, id: &str, code: &str) {
        match self {
            Self::Status => assert_eq!(result.unwrap(), json!({"state": "gone", "received": 0})),
            Self::Append | Self::Commit => assert_upload_error(result, id, code, None),
        }
    }
}

fn assert_upload_error(
    result: Result<Value, ServeError>,
    id: &str,
    code: &str,
    field: Option<&str>,
) {
    let Err(ServeError::Upload(error)) = result else {
        panic!("expected upload error {code}, got {result:?}");
    };
    assert_eq!(error.code, code);
    assert_eq!(error.subject, id);
    assert_eq!(error.field, field);
}

cipher_tests!(
    upload_links_answer_from_each_acceptance,
    upload_links_preserve_staging_refusals
);

async fn upload_links_answer_from_each_acceptance(cipher: Cipher) {
    for acceptance in [
        Acceptance::Direct,
        Acceptance::Queued,
        Acceptance::RefusedAfterQueue,
        Acceptance::Steer,
    ] {
        let store = side(Vec::new(), cipher).await;
        let png = bytes_of(PNG);
        let reference = inspect_media(&png, "image/png").unwrap();
        let writer = plant(
            &store,
            &store.key,
            &core(),
            acceptance,
            vec![entry(TAG, &png, "image/jpeg")],
            reference,
            &png,
        )
        .await;
        assert_eq!(store.stored_mode(), cipher);
        let root = store.dir.join("media-uploads");
        let listing = |dir: &std::path::Path| {
            let mut paths: Vec<_> = std::fs::read_dir(dir)
                .unwrap()
                .map(|ent| ent.unwrap().file_name())
                .collect();
            paths.sort();
            paths
        };
        let directories = [root.join("refs"), root.join("objects"), root.join("sent")];
        let before = directories.each_ref().map(|dir| listing(dir));
        for operation in OPERATIONS {
            operation.assert_gone(
                operation.call(&store.registry, &store.key, ID).await,
                ID,
                "unknown_upload",
            );
        }
        std::fs::write(origin(&store), ORIGIN).unwrap();
        for operation in OPERATIONS {
            operation.assert_linked(
                operation.call(&store.registry, &store.key, ID).await,
                ID,
                &png,
                "image/jpeg",
            );
        }
        assert!(store.registry.open_handle(&store.key).is_none());
        let reopened = seal_and_reopen(&store, writer).await;
        for operation in OPERATIONS {
            operation.assert_linked(
                operation.call(&reopened, &store.key, ID).await,
                ID,
                &png,
                "image/jpeg",
            );
        }
        assert!(reopened.open_handle(&store.key).is_none());
        assert_eq!(directories.each_ref().map(|dir| listing(dir)), before);
    }
}

cipher_tests!(upload_links_use_one_staging_observation);

async fn upload_links_use_one_staging_observation(cipher: Cipher) {
    use crate::uploads::test_pause::{Phase, PAUSE};

    let store = side(Vec::new(), cipher).await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let png = bytes_of(PNG);
    plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        vec![entry(TAG, &png, "image/jpeg")],
        inspect_media(&png, "").unwrap(),
        &png,
    )
    .await
    .close()
    .await
    .unwrap();
    let foreign = BindIdentity::new(&store.key.project_root, &store.key.harness, "foreign");
    let uploads = store.registry.upload_store().unwrap();
    let lock_path = store.dir.join("media-uploads/uploads.lock");
    for operation in OPERATIONS {
        for (owner, code) in [(&store.key, "upload_gone"), (&foreign, "unknown_upload")] {
            let metadata = staged_ref(&store, owner, &png, 1, false);
            let reached = Arc::new(tokio::sync::Notify::new());
            let resume = Arc::new(tokio::sync::Notify::new());
            let mut pending = std::pin::pin!(PAUSE.scope(
                vec![(Phase::AfterStaging, reached.clone(), resume.clone())],
                operation.call(&store.registry, &store.key, ID),
            ));
            tokio::select! {
                _ = reached.notified() => {},
                result = pending.as_mut() => panic!("the staging observation did not pause: {result:?}"),
            }
            let lock = std::fs::File::open(&lock_path).unwrap();
            lock.try_lock()
                .expect("another caller can collect after staging");
            drop(lock);
            uploads.remove_expired(2).unwrap();
            assert!(!metadata.exists());
            resume.notify_one();
            operation.assert_gone(pending.await, ID, code);
            operation.assert_linked(
                operation.call(&store.registry, &store.key, ID).await,
                ID,
                &png,
                "image/jpeg",
            );
        }
    }
}

pub(in super::super) fn staged_ref(
    store: &Side,
    owner: &BindIdentity,
    png: &[u8],
    expires: u64,
    committed: bool,
) -> PathBuf {
    let path = store.dir.join("media-uploads/refs").join(ID);
    std::fs::write(
        &path,
        serde_json::to_vec(&json!({
            "identity": owner, "mime": "image/jpeg", "bytes": png.len(), "sha256": digest(png),
            "expires": expires, "committed": committed, "gone": false,
        }))
        .unwrap(),
    )
    .unwrap();
    path
}

cipher_tests!(
    upload_links_reauthorize_after_replacement,
    upload_links_treat_foreign_staging_as_lookup_only
);

async fn upload_links_reauthorize_after_replacement(cipher: Cipher) {
    use crate::uploads::test_pause::{Phase, PAUSE};

    for phase in [Phase::AfterStaging, Phase::AfterLink] {
        for operation in OPERATIONS {
            for (replacement, policy_deleted) in [
                (None, None),
                (None, Some(false)),
                (None, Some(true)),
                (Some(core()), None),
                (Some(stranger()), None),
            ] {
                let store = side(Vec::new(), cipher).await;
                std::fs::write(origin(&store), ORIGIN).unwrap();
                let png = bytes_of(PNG);
                let writer = plant(
                    &store,
                    &store.key,
                    &core(),
                    Acceptance::Direct,
                    vec![entry(TAG, &png, "image/jpeg")],
                    inspect_media(&png, "").unwrap(),
                    &png,
                )
                .await;
                let version = writer.position().version;
                let addr = writer.address().clone();
                let incarnation = writer.head().incarnation;
                writer.close().await.unwrap();
                let reached = Arc::new(tokio::sync::Notify::new());
                let resume = Arc::new(tokio::sync::Notify::new());
                let mut pending = std::pin::pin!(PAUSE.scope(
                    vec![(phase, Arc::clone(&reached), Arc::clone(&resume))],
                    operation.call(&store.registry, &store.key, ID),
                ));
                tokio::select! {
                    _ = reached.notified() => {},
                    result = pending.as_mut() => panic!("the upload read did not pause: {result:?}"),
                }
                let lock =
                    std::fs::File::open(store.dir.join("media-uploads/uploads.lock")).unwrap();
                lock.try_lock().expect("the link read holds no upload lock");
                drop(lock);
                let runtime = store.registry.store_runtime().unwrap();
                if policy_deleted.is_some() {
                    use broca_session_store::expired::{self, Marker};
                    expired::write(
                        &StorageClass::Ephemeral.store_root(&store.dir),
                        &addr,
                        &incarnation,
                        Marker {
                            format: 1,
                            triple: crate::store_open::triple(&store.key),
                            expired_at_ms: 1_000,
                            seq: 0,
                            next_tag: 1,
                            next_notice_seq: 1,
                            runs: vec!["seed".into()],
                            history_version: None,
                            policy_deleted,
                            deleted_at_ms: None,
                        },
                        cipher,
                        runtime.deployment(),
                    )
                    .unwrap();
                }
                runtime
                    .backend(StorageClass::Ordinary)
                    .delete_session(&addr, version)
                    .await
                    .unwrap();
                runtime
                    .settled_runs()
                    .forget_media(&addr.0, crate::store_status::ForgetMediaReason::Retention);
                let png = bytes_of(WIDE);
                let _writer = if let Some(owner) = &replacement {
                    Some(
                        plant(
                            &store,
                            &store.key,
                            owner,
                            Acceptance::Direct,
                            vec![entry(TAG, &png, "image/png")],
                            inspect_media(&png, "").unwrap(),
                            &png,
                        )
                        .await,
                    )
                } else {
                    None
                };
                resume.notify_one();
                let reply = pending.await;
                match (replacement, policy_deleted) {
                    (None, Some(true)) => assert!(
                        matches!(reply, Err(ServeError::UnknownSession)),
                        "{reply:?}"
                    ),
                    (None, Some(false)) => assert!(
                        matches!(
                            reply,
                            Err(ServeError::Expired {
                                expired_at_ms: 1_000
                            })
                        ),
                        "{reply:?}"
                    ),
                    (None, None) => {
                        assert_upload_error(reply, &store.key.session, "unknown_session", None)
                    }
                    (Some(owner), _) if owner == core() => {
                        operation.assert_linked(reply, ID, &png, "image/png")
                    }
                    (Some(_), _) => assert!(
                        matches!(reply, Err(ServeError::ScopeRefused(_))),
                        "{reply:?}"
                    ),
                }
            }
        }
    }
}

/// A registry whose holder can change without rewriting either runtime's files. Opening an
/// actor would invalidate the cold-read assertions and is never needed by these fixtures.
struct SwitchingOpener {
    slot: Arc<crate::store_open::StoreSlot>,
    holder: std::sync::Mutex<Arc<crate::store_open::StoreRuntime>>,
    move_checks: std::sync::Mutex<Vec<bool>>,
    holder_error: std::sync::atomic::AtomicBool,
    move_error: std::sync::atomic::AtomicBool,
}

#[async_trait]
impl crate::registry::LineageOpener for SwitchingOpener {
    fn store_slot(&self) -> &Arc<crate::store_open::StoreSlot> {
        &self.slot
    }

    fn store_holding(
        &self,
        key: &BindIdentity,
    ) -> Result<Option<Arc<crate::store_open::StoreRuntime>>, crate::registry::OpenError> {
        if self
            .holder_error
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::registry::OpenError::Open(
                "synthetic holder error".into(),
            ));
        }
        let store = self.holder.lock().unwrap().clone();
        Ok(store.holds(key)?.then_some(store))
    }

    fn check_move(
        &self,
        key: &BindIdentity,
        write: bool,
    ) -> Result<(), crate::registry::OpenError> {
        self.move_checks.lock().unwrap().push(write);
        if self
            .move_error
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(crate::registry::OpenError::Open(
                "synthetic move check error".into(),
            ));
        }
        self.holder.lock().unwrap().check_move(key, write)
    }

    async fn open(
        &self,
        _: &BindIdentity,
        _: u64,
        _: crate::registry::RegistryHandle,
    ) -> Result<crate::registry::ActorHandle, crate::registry::OpenError> {
        panic!("a cold upload read opened an actor")
    }
}

cipher_tests!(
    upload_links_keep_ownership_on_the_pinned_runtime,
    upload_links_repeat_with_the_original_move_mode
);

async fn upload_links_keep_ownership_on_the_pinned_runtime(cipher: Cipher) {
    use crate::uploads::test_pause::{Phase, PAUSE};

    let a = side(Vec::new(), cipher).await;
    let b = side(Vec::new(), cipher).await;
    std::fs::write(origin(&a), ORIGIN).unwrap();
    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "").unwrap();
    for (store, owner) in [(&a, core()), (&b, stranger())] {
        plant(
            store,
            &a.key,
            &owner,
            Acceptance::Direct,
            vec![entry(TAG, &png, "image/jpeg")],
            reference.clone(),
            &png,
        )
        .await
        .close()
        .await
        .unwrap();
    }
    let runtime_a = a.registry.store_runtime().unwrap();
    let runtime_b = b.registry.store_runtime().unwrap();
    let opener = Arc::new(SwitchingOpener {
        slot: Arc::new(crate::store_open::StoreSlot::loaded(runtime_a.clone())),
        holder: std::sync::Mutex::new(runtime_a.clone()),
        move_checks: Default::default(),
        holder_error: Default::default(),
        move_error: Default::default(),
    });
    let registry = LineageRegistry::new(opener.clone());
    for operation in OPERATIONS {
        let before_owner = Arc::new(tokio::sync::Notify::new());
        let after_staging = Arc::new(tokio::sync::Notify::new());
        let resume_owner = Arc::new(tokio::sync::Notify::new());
        let resume_staging = Arc::new(tokio::sync::Notify::new());
        let mut pending = std::pin::pin!(PAUSE.scope(
            vec![
                (
                    Phase::BeforeOwnership,
                    before_owner.clone(),
                    resume_owner.clone()
                ),
                (
                    Phase::AfterStaging,
                    after_staging.clone(),
                    resume_staging.clone()
                ),
            ],
            operation.call(&registry, &a.key, ID)
        ));
        tokio::select! {
            _ = before_owner.notified() => {},
            result = pending.as_mut() => panic!("expected a pause before authorization: {result:?}"),
        }
        *opener.holder.lock().unwrap() = runtime_b.clone();
        resume_owner.notify_one();
        tokio::select! {
            _ = after_staging.notified() => {},
            result = pending.as_mut() => panic!("another runtime was used for authorization: {result:?}"),
        }
        *opener.holder.lock().unwrap() = runtime_a.clone();
        resume_staging.notify_one();
        operation.assert_linked(pending.await, ID, &png, "image/jpeg");
    }
    assert!(opener.move_checks.lock().unwrap().is_empty());
}

async fn upload_links_repeat_with_the_original_move_mode(cipher: Cipher) {
    use crate::uploads::test_pause::{Phase, PAUSE};

    let a = side(Vec::new(), cipher).await;
    let b = side(Vec::new(), cipher).await;
    std::fs::write(origin(&a), ORIGIN).unwrap();
    let old = bytes_of(PNG);
    let new = bytes_of(WIDE);
    for (store, bytes, mime) in [(&a, &old, "image/jpeg"), (&b, &new, "image/png")] {
        plant(
            store,
            &a.key,
            &core(),
            Acceptance::Direct,
            vec![entry(TAG, bytes, mime)],
            inspect_media(bytes, "").unwrap(),
            bytes,
        )
        .await
        .close()
        .await
        .unwrap();
    }
    let runtime_a = a.registry.store_runtime().unwrap();
    let runtime_b = b.registry.store_runtime().unwrap();
    let opener = Arc::new(SwitchingOpener {
        slot: Arc::new(crate::store_open::StoreSlot::loaded(runtime_a.clone())),
        holder: std::sync::Mutex::new(runtime_a.clone()),
        move_checks: Default::default(),
        holder_error: Default::default(),
        move_error: Default::default(),
    });
    let registry = LineageRegistry::new(opener.clone());
    for operation in OPERATIONS {
        *opener.holder.lock().unwrap() = runtime_a.clone();
        let reached = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let mut pending = std::pin::pin!(PAUSE.scope(
            vec![(Phase::AfterLink, reached.clone(), resume.clone())],
            operation.call(&registry, &a.key, ID),
        ));
        tokio::select! {
            _ = reached.notified() => {},
            result = pending.as_mut() => panic!("the first link result did not pause: {result:?}"),
        }
        *opener.holder.lock().unwrap() = runtime_b.clone();
        resume.notify_one();
        operation.assert_linked(pending.await, ID, &new, "image/png");
    }
    assert_eq!(*opener.move_checks.lock().unwrap(), [false, true, true]);
}

fn objects(store: &Side, key: &BindIdentity) -> PathBuf {
    StorageClass::Ordinary
        .store_root(&store.dir)
        .join("objects")
        .join(broca_core::session_addr(key))
}

async fn upload_links_treat_foreign_staging_as_lookup_only(cipher: Cipher) {
    let store = side(Vec::new(), cipher).await;
    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "").unwrap();
    let writer = plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        vec![entry(TAG, &png, "image/jpeg")],
        reference,
        &png,
    )
    .await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let foreign = BindIdentity::new(&store.key.project_root, &store.key.harness, "foreign");
    for expiry in [u64::MAX, 0] {
        let metadata = staged_ref(&store, &foreign, &png, expiry, true);
        for operation in OPERATIONS {
            operation.assert_gone(
                operation.call(&store.registry, &store.key, ID).await,
                ID,
                "unknown_upload",
            );
        }
        std::fs::remove_file(metadata).unwrap();
    }
    for operation in OPERATIONS {
        operation.assert_linked(
            operation.call(&store.registry, &store.key, ID).await,
            ID,
            &png,
            "image/jpeg",
        );
    }
    let mut writer = writer;
    writer.seal(None, 1_000).await.unwrap();
    let root = writer
        .head()
        .id_index
        .clone()
        .expect("the tag is sealed into the ledger ID index");
    writer.close().await.unwrap();
    let index = objects(&store, &store.key).join(root);
    let saved = std::fs::read(&index).unwrap();
    let reopened = registry_at(&store.dir, Vec::new(), cipher).await;
    for (broken_origin, broken_index) in [(true, false), (false, true)] {
        std::fs::write(
            origin(&store),
            if broken_origin {
                &ORIGIN[..15]
            } else {
                &ORIGIN
            },
        )
        .unwrap();
        if broken_index {
            std::fs::remove_file(&index).unwrap();
            std::fs::create_dir(&index).unwrap();
        }
        for expiry in [None, Some(0), Some(u64::MAX)] {
            let metadata = expiry.map(|expires| staged_ref(&store, &foreign, &png, expires, true));
            for operation in OPERATIONS {
                assert_upload_error(
                    operation.call(&reopened, &store.key, ID).await,
                    ID,
                    "upload_store_failed",
                    None,
                );
            }
            if let Some(metadata) = metadata {
                std::fs::remove_file(metadata).unwrap();
            }
        }
        if broken_index {
            std::fs::remove_dir(&index).unwrap();
            std::fs::write(&index, &saved).unwrap();
        }
    }
}

async fn upload_links_preserve_staging_refusals(cipher: Cipher) {
    let store = side(Vec::new(), cipher).await;
    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "image/png").unwrap();
    let malformed = json!({"tag": TAG, "sha256": digest(&png), "bytes": png.len()});
    let writer = plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        vec![entry(TAG, &png, "image/jpeg"), malformed],
        reference,
        &png,
    )
    .await;
    let reopened = seal_and_reopen(&store, writer).await;
    for operation in OPERATIONS {
        operation.assert_gone(
            operation.call(&reopened, &store.key, ID).await,
            ID,
            "unknown_upload",
        );
    }
    assert_send_refused(&store, &reopened, ID, "unknown_upload").await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    for operation in OPERATIONS {
        operation.assert_gone(
            operation.call(&reopened, &store.key, ID).await,
            ID,
            "unknown_upload",
        );
    }
    assert_send_refused(&store, &reopened, ID, "unknown_upload").await;
    std::fs::write(origin(&store), [0; 15]).unwrap();
    for operation in OPERATIONS {
        assert_upload_error(
            operation.call(&reopened, &store.key, ID).await,
            ID,
            "upload_store_failed",
            None,
        );
        operation.assert_gone(
            operation
                .call(&reopened, &store.key, "not-an-issued-id")
                .await,
            "not-an-issued-id",
            "unknown_upload",
        );
    }
    assert_send_refused(&store, &reopened, ID, "upload_store_failed").await;
    assert_send_refused(&store, &reopened, "not-an-issued-id", "unknown_upload").await;
}

async fn assert_send_refused(store: &Side, registry: &LineageRegistry, id: &str, code: &str) {
    let runtime = registry.store_runtime().unwrap();
    let view = || runtime.current_view(&store.key);
    let before = view().await.unwrap().unwrap().next_seq();
    let reply = route_fixture_send(store, registry, &store.key, id)
        .await
        .unwrap();
    assert!(
        matches!(reply, SendOutcome::Upload(ref error) if error.code == code && error.subject == id),
        "{reply:?}"
    );
    let view = view().await.unwrap().unwrap();
    assert_only_writer_reopened(&view, before).await;
}

pub(in super::super) async fn assert_only_writer_reopened(
    view: &Session<LocalBackend>,
    before: u64,
) {
    let appended = view.records_from(before).await.unwrap();
    assert!(
        appended
            .iter()
            .all(|(_, record)| matches!(record, Record::WriterOpened(_))),
        "no failed send changed the durable history or ledger: {appended:?}"
    );
}

async fn route_fixture_send(
    store: &Side,
    registry: &LineageRegistry,
    key: &BindIdentity,
    id: &str,
) -> Result<SendOutcome, crate::registry::OpenError> {
    let run = "refused-link";
    let send_key = SendKey::SendId("link-must-not-be-accepted".into());
    let request = store
        .caller
        .shape(run, &send_key, photo("must not send", &[id]));
    registry
        .route_submission(
            key,
            crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: send_key,
                skip_materialization: false,
                delivery: broca_protocol::Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await
}

cipher_tests!(
    upload_links_verify_fresh_copies,
    upload_links_reject_bad_media_references
);

fn files_under(path: &std::path::Path) -> Vec<PathBuf> {
    std::fs::read_dir(path)
        .unwrap()
        .flat_map(|entry| {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                files_under(&entry.path())
            } else {
                vec![entry.path()]
            }
        })
        .collect()
}

pub(in super::super) fn object_file(store: &Side, seq: u64) -> PathBuf {
    let marker = format!(".{seq}-media-");
    let matches: Vec<_> = files_under(&objects(store, &store.key))
        .into_iter()
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .contains(&marker)
        })
        .collect();
    assert_eq!(matches.len(), 1, "{matches:?}");
    matches.into_iter().next().unwrap()
}

async fn upload_links_verify_fresh_copies(cipher: Cipher) {
    use crate::upload_links::{resolve, UploadResolution};

    let store = side(Vec::new(), cipher).await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "image/jpeg").unwrap();
    let mut writer = plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        vec![entry(TAG, &png, "image/jpeg")],
        reference.clone(),
        &png,
    )
    .await;
    let before = writer.stored_media_copies(&reference.sha256).await.unwrap();
    let old = &before[0];
    writer
        .append(
            &cold_read::input(
                2,
                vec![ContentBlock::Text {
                    text: "cut here".into(),
                }],
            ),
            true,
        )
        .await
        .unwrap();
    writer
        .seal_at_entry(2, &Default::default(), 1_000)
        .await
        .unwrap()
        .expect("the first copy leaves the open log");
    let input = cold_read::input(3, vec![ContentBlock::Media(reference.clone())]);
    writer
        .append_input_media(
            &input,
            vec![NewInputMedia {
                record: 0,
                message: 0,
                block: 0,
                part: None,
                bytes: png.clone(),
            }],
            true,
        )
        .await
        .unwrap();
    let copies = writer.stored_media_copies(&reference.sha256).await.unwrap();
    assert_eq!(copies.len(), 2);
    assert_eq!(&copies[0], old);
    let new = &copies[1];
    let old_path = object_file(&store, old.object.seq);
    let new_path = object_file(&store, new.object.seq);
    let saved_new = std::fs::read(&new_path).unwrap();
    writer.close().await.unwrap();
    let runtime = store.registry.store_runtime().unwrap();
    let view = runtime.current_view(&store.key).await.unwrap().unwrap();
    let preferred = view.open_log_medium(&reference.sha256).unwrap();
    assert_eq!(preferred.stored_object().unwrap(), new.object);
    let UploadResolution::Verified(resolved) = resolve(&view, TAG).await.unwrap() else {
        panic!("the preferred object is intact");
    };
    assert_eq!(resolved.object, new.object);
    assert_eq!(resolved.reference, reference);
    assert_eq!(resolved.bytes, png);
    // Warm the ordinary media cache while the preferred bytes are still available.
    let media = store
        .media_read(json!({"sha256": reference.sha256, "offset": 0, "length": 1}))
        .await
        .unwrap();
    assert_eq!(media["data"], base64(&png[..1]));

    std::fs::write(&new_path, b"corrupt object").unwrap();
    let UploadResolution::Verified(resolved) = resolve(&view, TAG).await.unwrap() else {
        panic!("the sealed object is still intact");
    };
    assert_eq!(resolved.object, old.object);
    for operation in OPERATIONS {
        operation.assert_linked(
            operation.call(&store.registry, &store.key, ID).await,
            ID,
            &png,
            "image/jpeg",
        );
    }
    std::fs::remove_file(&new_path).unwrap();
    std::fs::create_dir(&new_path).unwrap();
    for operation in OPERATIONS {
        assert_upload_error(
            operation.call(&store.registry, &store.key, ID).await,
            ID,
            "upload_store_failed",
            None,
        );
    }
    std::fs::remove_dir(&new_path).unwrap();
    std::fs::remove_file(&old_path).unwrap();
    for operation in OPERATIONS {
        operation.assert_gone(
            operation.call(&store.registry, &store.key, ID).await,
            ID,
            "upload_gone",
        );
    }
    std::fs::write(&new_path, saved_new).unwrap();
    for operation in OPERATIONS {
        operation.assert_linked(
            operation.call(&store.registry, &store.key, ID).await,
            ID,
            &png,
            "image/jpeg",
        );
    }
}

async fn upload_links_reject_bad_media_references(cipher: Cipher) {
    let png = bytes_of(PNG);
    let unsupported = b"not an image";
    for (bytes, mut link, mime) in [
        (png.as_slice(), entry(TAG, &png, "image/jpeg"), "image/jpeg"),
        (
            unsupported.as_slice(),
            entry(TAG, unsupported, "image/png"),
            "image/png",
        ),
        (png.as_slice(), entry(TAG, &png, "image/png"), "image/png"),
        (
            png.as_slice(),
            entry(TAG, &bytes_of(WIDE), "image/png"),
            "image/png",
        ),
    ] {
        let store = side(Vec::new(), cipher).await;
        std::fs::write(origin(&store), ORIGIN).unwrap();
        let reference = broca_protocol::MediaRef {
            kind: broca_protocol::content::MediaKind::Image,
            mime: mime.into(),
            byte_size: bytes.len() as u64,
            sha256: digest(bytes),
            width: Some(1),
            height: Some(1),
        };
        if mime == "image/png" && bytes == png && link["sha256"] == reference.sha256 {
            link["bytes"] = json!(reference.byte_size + 1);
        }
        let writer = plant(
            &store,
            &store.key,
            &core(),
            Acceptance::Direct,
            vec![link],
            reference,
            bytes,
        )
        .await;
        let reopened = seal_and_reopen(&store, writer).await;
        for operation in OPERATIONS {
            operation.assert_gone(
                operation.call(&reopened, &store.key, ID).await,
                ID,
                "upload_gone",
            );
        }
        assert_send_refused(&store, &reopened, ID, "upload_gone").await;
    }
}

cipher_tests!(upload_links_use_saved_index_or_current_records);

async fn upload_links_use_saved_index_or_current_records(cipher: Cipher) {
    use broca_session_store::record::InputMedia;
    use broca_session_store::session::{
        MediaIndexSave, StoredCapture, StoredMediaId, StoredMediaIndex, StoredObject,
    };

    let store = side(Vec::new(), cipher).await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let png = bytes_of(PNG);
    let reference = inspect_media(&png, "image/png").unwrap();
    let mut writer = plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Steer,
        vec![entry(TAG, &png, "image/jpeg")],
        reference.clone(),
        &png,
    )
    .await;
    assert!(writer.media_fold().has_captured());
    let copy = writer
        .stored_media_copies(&reference.sha256)
        .await
        .unwrap()
        .pop()
        .unwrap();
    let physical = copy.object.clone();
    let saved = MediaIndexSave {
        index: StoredMediaIndex {
            captures: vec![StoredCapture {
                id: StoredMediaId {
                    record: copy.record_seq,
                    message: 0,
                    block: 1,
                    part: None,
                },
                reference: reference.clone(),
                ordinal: None,
                tool_call: None,
                first_step: None,
                person: true,
            }],
            objects: vec![StoredObject {
                sha256: reference.sha256.clone(),
                object: physical.clone(),
            }],
            ..Default::default()
        },
        through: writer.next_seq() - 1,
    };
    writer.set_media_index_source(Box::new(move || Some(saved.clone())));
    let reopened = seal_and_reopen(&store, writer).await;
    let runtime = reopened.store_runtime().unwrap();
    let view = runtime.current_view(&store.key).await.unwrap().unwrap();
    assert!(view.open_log_medium(&reference.sha256).is_none());
    let index = view.saved_named_media().await.unwrap().unwrap();
    assert_eq!(
        index.get(&reference.sha256).unwrap().stored_object(),
        Some(physical.clone())
    );
    let names: Vec<_> = files_under(&objects(&store, &store.key))
        .into_iter()
        .filter(|file| file.file_name().unwrap() == "mi")
        .collect();
    assert_eq!(names.len(), 1, "{names:?}");
    let path = &names[0];
    let saved = std::fs::read(path).unwrap();
    for replacement in [
        None,
        Some(b"damaged saved index".as_slice()),
        Some(saved.as_slice()),
    ] {
        std::fs::remove_file(path).ok();
        if let Some(replacement) = replacement {
            std::fs::write(path, replacement).unwrap();
        }
        for operation in OPERATIONS {
            operation.assert_linked(
                operation.call(&reopened, &store.key, ID).await,
                ID,
                &png,
                "image/jpeg",
            );
        }
    }
    std::fs::remove_file(path).unwrap();
    std::fs::create_dir(path).unwrap();
    for operation in OPERATIONS {
        assert_upload_error(
            operation.call(&reopened, &store.key, ID).await,
            ID,
            "upload_store_failed",
            None,
        );
    }

    // The open-log alias refers to an object written under the earlier log. It wins without
    // reading the now-unreadable saved index or substituting its own naming record's sequence.
    let mut writer = Session::load(
        runtime.backend(StorageClass::Ordinary),
        view.address().clone(),
        &crate::store_open::triple(&store.key),
        runtime.deployment(),
    )
    .await
    .unwrap();
    let unknown = inspect_media(&bytes_of(WIDE), "").unwrap();
    let mut records = cold_read::input(
        2,
        vec![
            ContentBlock::Media(reference.clone()),
            ContentBlock::Media(unknown.clone()),
        ],
    );
    let Record::Input(input) = &mut records[0] else {
        unreachable!()
    };
    input.media.push(InputMedia {
        block: 0,
        part: None,
        log: physical.log,
        generation: physical.generation,
        seq: physical.seq,
    });
    let alias = writer.append(&records, true).await.unwrap();
    assert_ne!(alias, physical.seq);
    writer.close().await.unwrap();
    let view = runtime.current_view(&store.key).await.unwrap().unwrap();
    let preferred = view.open_log_medium(&reference.sha256).unwrap();
    assert_eq!(preferred.stored_object(), Some(physical));
    assert_eq!(
        view.named_media(&unknown.sha256)
            .await
            .unwrap()
            .unwrap()
            .stored_object(),
        None
    );
    for operation in OPERATIONS {
        operation.assert_linked(
            operation.call(&reopened, &store.key, ID).await,
            ID,
            &png,
            "image/jpeg",
        );
    }
}

#[cfg(feature = "test-clock")]
cipher_tests!(upload_links_add_only_index_reads_on_a_cold_miss);

#[cfg(feature = "test-clock")]
async fn upload_links_add_only_index_reads_on_a_cold_miss(cipher: Cipher) {
    use crate::store_reads::query;
    use std::sync::atomic::Ordering::Relaxed;

    let store = side(Vec::new(), cipher).await;
    let png = bytes_of(PNG);
    let writer = plant(
        &store,
        &store.key,
        &core(),
        Acceptance::Direct,
        vec![entry(&"f".repeat(64), &png, "image/jpeg")],
        inspect_media(&png, "").unwrap(),
        &png,
    )
    .await;
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let cold = seal_and_reopen(&store, writer).await;
    let runtime = cold.store_runtime().unwrap();
    let counts = |runtime: &crate::store_open::StoreRuntime| {
        [
            runtime.log_reads.load(Relaxed),
            runtime.checkpoint_frame_reads.load(Relaxed),
            runtime.object_range_reads.load(Relaxed),
            runtime.object_reads.load(Relaxed),
        ]
    };
    let operation = Operation::Status;
    operation.assert_gone(
        operation.call(&cold, &store.key, ID).await,
        ID,
        "unknown_upload",
    );
    let first = counts(&runtime);
    let baseline = registry_at(&store.dir, Vec::new(), cipher).await;
    let baseline_store = baseline.store_runtime().unwrap();
    std::fs::remove_file(origin(&store)).unwrap();
    operation.assert_gone(
        operation.call(&baseline, &store.key, ID).await,
        ID,
        "unknown_upload",
    );
    baseline_store
        .read(&baseline, &store.key, query::DurableView("upload_link"))
        .await
        .unwrap()
        .expect("the baseline loaded the view");
    let ordinary = counts(&baseline_store);
    assert_eq!(
        first[..3],
        ordinary[..3],
        "the cold miss added record reads"
    );
    assert!(first[3] > ordinary[3], "the sealed index was not consulted");

    // Healthy index, healthy origin: staging owned by another session and never-issued
    // staging both use the same cold view and do the same work in the caller's chat.
    std::fs::write(origin(&store), ORIGIN).unwrap();
    let foreign = BindIdentity::new(&store.key.project_root, &store.key.harness, "foreign");
    for (broken_origin, broken_index) in [(false, false), (true, false), (false, true)] {
        let Some(view) = runtime.current_view(&store.key).await.unwrap() else {
            panic!("the session exists")
        };
        let name = view.head().id_index.as_ref().unwrap();
        let index = objects(&store, &store.key).join(name);
        let backup = index.with_extension("backup");
        if broken_index {
            std::fs::rename(&index, &backup).unwrap();
            std::fs::create_dir(&index).unwrap();
        }
        std::fs::write(
            origin(&store),
            if broken_origin {
                &ORIGIN[..15]
            } else {
                &ORIGIN
            },
        )
        .unwrap();
        for operation in OPERATIONS {
            let mut work = Vec::new();
            for expires in [None, Some(0), Some(u64::MAX)] {
                let metadata =
                    expires.map(|expires| staged_ref(&store, &foreign, &png, expires, true));
                let registry = registry_at(&store.dir, Vec::new(), cipher).await;
                let start = counts(&registry.store_runtime().unwrap());
                let result = operation.call(&registry, &store.key, ID).await;
                if broken_origin || broken_index {
                    assert_upload_error(result, ID, "upload_store_failed", None);
                } else {
                    operation.assert_gone(result, ID, "unknown_upload");
                }
                let end = counts(&registry.store_runtime().unwrap());
                work.push(std::array::from_fn::<_, 4, _>(|i| end[i] - start[i]));
                if let Some(metadata) = metadata {
                    std::fs::remove_file(metadata).unwrap();
                }
            }
            assert_eq!(work, vec![work[0]; 3]);
        }
        if broken_index {
            std::fs::remove_dir(&index).unwrap();
            std::fs::rename(&backup, &index).unwrap();
        }
    }
}
