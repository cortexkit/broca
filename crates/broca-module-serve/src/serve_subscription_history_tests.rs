use super::*;

use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use broca_core::FileLeaseStore;
use broca_module::{
    executor::RunExecutor,
    opener::DefaultOpener,
    store_open::{self, StoreRuntime, StoreSlot},
};
use broca_protocol::{
    caller::ControlUnit,
    content::{ContentBlock, Message, Role},
    error::REQUEST_INVALID,
    DisplayEvent, ModelHandle, PauseReason, RunFinishReason,
};
use broca_records::{floor::REPLACED_HISTORY_FEATURE, session_storage::StorageClass};
use broca_session_store::{
    backend::{LocalBackend, SessionAddr, SessionBackend, Version},
    codec::{hex, Id128},
    head::{self, Head},
    keys::DeploymentKey,
    record::{EntryFacts, Input, Pause, Placement, Record, RestoreBoundary, RunEnd, RunStart},
    session::{moves, Session},
};
use broca_wire::{decode_subscribe_event, CursorWire, SubscribeEvent};
use serde_json::Value;

#[path = "serve_read_release_tests.rs"]
mod read_release;

struct NoRuns;

#[async_trait::async_trait]
impl RunExecutor for NoRuns {}

struct ChatCopy {
    root: PathBuf,
    bind: BrocaBindIdentity,
}

impl ChatCopy {
    fn new(bind: BrocaBindIdentity) -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let root = broca_test_support::scratch_root().join(format!(
            "subscription-history-{}",
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&root).unwrap();
        Self { root, bind }
    }

    fn fork(&self) -> Self {
        fn copy_dir(from: &Path, to: &Path) {
            fs::create_dir_all(to).unwrap();
            for entry in fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                let dest = to.join(entry.file_name());
                let kind = entry.file_type().unwrap();
                if kind.is_dir() {
                    copy_dir(&entry.path(), &dest);
                } else {
                    assert!(kind.is_file(), "the closed fixture has only regular files");
                    fs::copy(entry.path(), dest).unwrap();
                }
            }
        }

        let fork = Self::new(self.bind.clone());
        copy_dir(&self.root, &fork.root);
        fork
    }

    fn class(&self) -> PathBuf {
        StorageClass::Durable.store_root(&self.root)
    }

    fn backend(&self) -> LocalBackend {
        LocalBackend::for_state_root(self.class(), &self.root)
    }

    fn addr(&self) -> SessionAddr {
        SessionAddr(broca_core::session_addr(&self.bind))
    }

    fn stored_head(&self) -> (Head, Version) {
        let (bytes, version) = self
            .backend()
            .read_stored_head(&self.addr())
            .unwrap()
            .unwrap();
        (head::open(&bytes, &deployment()).unwrap().0, version)
    }

    fn log_bytes(&self) -> Vec<u8> {
        let change = self.stored_head().0.open_log.unwrap().change;
        fs::read(
            self.class()
                .join("logs")
                .join(self.addr().0)
                .join(hex(&change.0)),
        )
        .unwrap()
    }

    async fn mark(&self, id: Id128, version_bump: u64) {
        self.rewrite_history(Some(id), version_bump).await;
    }

    async fn rewrite_history(&self, identity: Option<Id128>, version_bump: u64) {
        let (backend, addr) = (self.backend(), self.addr());
        let (bytes, version) = backend.read_stored_head(&addr).unwrap().unwrap();
        let (mut head, key) = head::open(&bytes, &deployment()).unwrap();
        if let Some(id) = identity {
            assert_ne!(id, head.incarnation);
            assert_eq!(head.history_identity, None);
            head.history_identity = Some(id);
            head.features.push(REPLACED_HISTORY_FEATURE.into());
            head.features.sort_unstable();
            backend
                .require_features(&[REPLACED_HISTORY_FEATURE])
                .unwrap();
        }
        head.history_version += version_bump;
        backend
            .write_head(&addr, &head::seal(&head, &key), Some(version), version + 1)
            .await
            .unwrap();
    }

    async fn writer(&self) -> Session<LocalBackend> {
        Session::load(
            self.backend(),
            self.addr(),
            &store_open::triple(&self.bind),
            &deployment(),
        )
        .await
        .unwrap()
    }

    async fn append(&self, records: &[Record]) {
        let mut writer = self.writer().await;
        writer.append(records, true).await.unwrap();
        writer.close().await.unwrap();
    }

    async fn runtime(&self) -> LineageRegistry {
        let executor = Arc::new(NoRuns);
        let runtime = StoreRuntime::open(
            &self.root,
            deployment(),
            executor.clone(),
            Duration::from_secs(60),
        )
        .await
        .unwrap();
        LineageRegistry::new(Arc::new(DefaultOpener::new(
            Arc::new(FileLeaseStore::new(self.root.join("leases"))),
            executor,
            Arc::new(StoreSlot::loaded(Arc::new(runtime))),
        )))
    }
}

impl Drop for ChatCopy {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.root);
    }
}

fn deployment() -> DeploymentKey {
    DeploymentKey::new(7, &[4; 32])
}

async fn common_prefix() -> ChatCopy {
    let copy = ChatCopy::new(BrocaBindIdentity::new(
        "/synthetic/project",
        "broca",
        "same-session",
    ));
    let mut writer = Session::create(
        copy.backend(),
        copy.addr(),
        store_open::triple(&copy.bind),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    writer
        .append(&start_with_input("interrupted", "same input", 10), true)
        .await
        .unwrap();
    writer.close().await.unwrap();
    copy
}

fn start_with_input(run_id: &str, text: &str, at_ms: u64) -> [Record; 2] {
    [
        Record::RunStart(Box::new(RunStart {
            model_follow: None,
            refuse_spend_limit: None,
            run_id: run_id.into(),
            model: ModelHandle::new("fixture", "fixture"),
            setup: Vec::new(),
            renderer_version: 1,
            named_speaker: None,
            kept_notice: None,
            submission_id: None,
            send_id: None,
            request_identity_digest: None,
            ts_ms: Some(at_ms),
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
            imported_ids: None,
            render_identity: None,
            message_marks: None,
        })),
        Record::Input(Input {
            run_id: run_id.into(),
            placement: Placement::RunInput,
            message: Arc::new(Message::new(
                Role::User,
                vec![ContentBlock::Text { text: text.into() }],
            )),
            written_at_ms: Some(at_ms + 10),
            submission_id: None,
            notice: None,
            tags_v1: None,
            receipt_seq: None,
            pruned: Vec::new(),
            media: Vec::new(),
        }),
    ]
}

async fn finish(copy: &ChatCopy, reason: PauseReason) {
    copy.append(&[
        Record::Pause(Pause {
            run_id: "interrupted".into(),
            reason,
            ts_ms: Some(50),
            error: None,
            account_limit: None,
            spend_limit: None,
            unsettled: None,
            routing_admission: None,
        }),
        Record::RunEnd(RunEnd {
            run_id: "interrupted".into(),
            reason: RunFinishReason::Interrupted,
            usage: None,
            ts_ms: Some(100),
            retries_used: 0,
            interrupt_reason: Some("restored_from_backup".into()),
            error: None,
        }),
        Record::RestoreBoundary(RestoreBoundary { at_ms: 100 }),
    ])
    .await;
}

struct Subscription {
    frames: EgressReceiver<Frame>,
    cancel: CancellationToken,
}

impl Subscription {
    async fn start(copy: &ChatCopy, runtime: &LineageRegistry, from: SubscribeFrom) -> Self {
        let (writer, frames) = broca_diagnostics::channel(32, Arc::default());
        let cancel = CancellationToken::new();
        start_subscribe_stream(
            writer,
            1,
            1,
            1,
            1,
            copy.bind.clone(),
            from,
            None,
            SubscribeMode::Both,
            Arc::new(runtime.clone()),
            cancel.clone(),
            CancellationToken::new(),
            None,
            broca_module::reader_admission::ReadAccess {
                op: OP_SUBSCRIBE.into(),
                ..Default::default()
            },
            false,
        )
        .await
        .unwrap();
        Self { frames, cancel }
    }

    async fn next(&mut self) -> Option<Frame> {
        broca_test_support::wait_for(
            "subscription frame or stream closure",
            self.frames.recv(),
            String::new,
        )
        .await
    }

    /// Catch-up sends its entire replay before taking the live display snapshot.
    async fn replay(mut self) -> Vec<SubscribeEvent> {
        let mut events = Vec::new();
        loop {
            let frame = self
                .next()
                .await
                .expect("subscription must reach the live stream");
            assert_eq!(
                frame.header.ty,
                FrameType::StreamData,
                "{:?}",
                serde_json::from_slice::<Value>(&frame.body)
            );
            let event = decode_subscribe_event(&frame.body).unwrap();
            if event == SubscribeEvent::Display(DisplayEvent::DisplayReset) {
                return events;
            }
            events.push(event);
        }
    }

    async fn assert_expired(mut self) {
        let frame = self
            .next()
            .await
            .expect("the service sends a terminal error");
        assert_eq!(
            frame.header.ty,
            FrameType::Error,
            "a displaced cursor must not send data first"
        );
        let body: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(body["code"], "cursor_expired");
        assert_eq!(body["seq"], cortexkit_role_llm_runner::live::FIRST_SEQ);
        assert!(
            self.next().await.is_none(),
            "a refused stream must emit no units"
        );
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn resume(cursor: &CursorWire) -> SubscribeFrom {
    subscribe_from(&serde_json::json!({"from": cursor}))
        .unwrap()
        .0
}

fn pause_of(replay: &[SubscribeEvent]) -> PauseReason {
    replay
        .iter()
        .find_map(|event| match event {
            SubscribeEvent::Control {
                unit: ControlUnit::Paused { reason, .. },
                ..
            } => Some(*reason),
            _ => None,
        })
        .expect("the earlier pause is visible on the stream")
}

fn end_of(replay: &[SubscribeEvent]) -> CursorWire {
    match replay.last() {
        Some(SubscribeEvent::Control {
            cursor,
            unit: ControlUnit::RunFinished { .. },
        }) => cursor.clone(),
        other => panic!("expected a terminal control unit, got {other:?}"),
    }
}

fn same_terminal(a: &CursorWire, b: &CursorWire) {
    assert_eq!((a.wal_seq, a.sub_index), (b.wal_seq, b.sub_index));
    assert!(a.digest.is_some());
    assert_eq!(a.digest, b.digest);
    assert!(a.incarnation.is_some() && b.incarnation.is_some());
    assert_ne!(a.incarnation, b.incarnation);
}

const FOLLOWING_RUN: &str = "following";

struct FollowingTurn {
    first_seq: u64,
    mid: String,
}

async fn append_following_turn(copy: &ChatCopy) -> FollowingTurn {
    let mut writer = copy.writer().await;
    let turn = append_finished_turn(&mut writer, FOLLOWING_RUN, "a new turn", 2, 110).await;
    writer.close().await.unwrap();
    turn
}

async fn append_finished_turn(
    writer: &mut Session<LocalBackend>,
    run: &str,
    text: &str,
    ordinal: u64,
    at_ms: u64,
) -> FollowingTurn {
    let [start, input] = start_with_input(run, text, at_ms);
    let mid = writer.message_id(2);
    let first_seq = writer
        .append(
            &[
                start,
                input,
                Record::EntryFacts(Arc::new(EntryFacts {
                    reply_cleaning: None,
                    turn_end_word: None,
                    ordinal,
                    written_at_ms: Some(at_ms + 10),
                    tag_base: 0,
                    notice: None,
                    usage: None,
                    generated_under: None,
                    native: false,
                    render_tags: false,
                    clean_reply: false,
                    mid: mid.clone(),
                    run_id: Some(run.into()),
                    created_at_ms: Some(at_ms),
                    delivery_mode: None,
                    delivery_tool_call_id: None,
                    client_message_id: None,
                    sender: None,
                    marks: None,
                    no_display_facts: None,
                    reasoning_summaries: Vec::new(),
                    rich_ui: None,
                    reply_method: None,
                    imported_display: None,
                    changed_by: Vec::new(),
                    runner_tag_base: None,
                    legacy_view_seq: None,
                    notices: Vec::new(),
                    named_speaker: None,
                    kept_notice: None,
                    send_id: None,
                })),
                Record::RunEnd(RunEnd {
                    run_id: run.into(),
                    reason: RunFinishReason::Error,
                    usage: None,
                    ts_ms: Some(at_ms + 20),
                    retries_used: 0,
                    interrupt_reason: None,
                    error: Some(
                        serde_json::json!({
                            "class": "permanent",
                            "provider_code": REQUEST_INVALID,
                            "message": "The new turn was refused before a model call."
                        })
                        .into(),
                    ),
                }),
            ],
            true,
        )
        .await
        .unwrap();
    FollowingTurn { first_seq, mid }
}

async fn assert_suffix(
    copy: &ChatCopy,
    runtime: &LineageRegistry,
    from: &CursorWire,
    turn: &FollowingTurn,
) -> Vec<SubscribeEvent> {
    let replay = Subscription::start(copy, runtime, resume(from))
        .await
        .replay()
        .await;
    let [SubscribeEvent::Control {
        cursor: start,
        unit: ControlUnit::RunStarted {
            run_id: started, ..
        },
    }, SubscribeEvent::Control {
        cursor: input_start,
        unit: ControlUnit::MessageBoundary { mid: started_mid },
    }, SubscribeEvent::Control {
        cursor: input_end,
        unit: ControlUnit::MessageBoundary { mid: finished_mid },
    }, SubscribeEvent::Control {
        cursor: refusal,
        unit: ControlUnit::Error { error, .. },
    }, SubscribeEvent::Control {
        cursor: end,
        unit:
            ControlUnit::RunFinished {
                run_id: Some(finished),
                reason: RunFinishReason::Error,
                ..
            },
    }] = replay.as_slice()
    else {
        panic!("expected exactly one refused turn and its input, got {replay:?}");
    };
    assert_eq!(started.0, FOLLOWING_RUN);
    assert_eq!(finished.0, FOLLOWING_RUN);
    assert_eq!(
        error.as_inner().provider_code.as_deref(),
        Some(REQUEST_INVALID)
    );
    assert_eq!(started_mid, &turn.mid);
    assert_eq!(finished_mid, &turn.mid);

    let first = turn.first_seq;
    for (cursor, position) in [start, input_start, input_end, refusal, end]
        .into_iter()
        .zip([
            (first, 0),
            (first + 2, 0),
            (first + 2, 1),
            (first + 3, 0),
            (first + 3, 1),
        ])
    {
        assert_eq!((cursor.wal_seq, cursor.sub_index), position);
        assert_eq!(cursor.incarnation, from.incarnation);
        assert!(cursor.digest.is_some());
    }
    assert_eq!(input_start.digest, input_end.digest);
    assert_eq!(refusal.digest, end.digest);
    assert!(Subscription::start(copy, runtime, resume(end))
        .await
        .replay()
        .await
        .is_empty());
    replay
}

#[tokio::test]
async fn displaced_subscription_cursors_expire_before_any_wire_unit() {
    let prefix = common_prefix().await;
    let a = prefix.fork();
    let b = prefix.fork();
    finish(&a, PauseReason::AuthRequired).await;
    finish(&b, PauseReason::Restart).await;
    let unmarked = a.fork();
    let c = a.fork();
    let raised = a.fork();
    b.mark(Id128([71; 16]), 0).await;
    c.mark(Id128([72; 16]), 0).await;
    raised.mark(Id128([73; 16]), 1).await;

    let original = a.stored_head().0;
    for copy in [&unmarked, &b, &c, &raised] {
        let fork = copy.stored_head().0;
        assert_eq!(
            (fork.session_id, fork.incarnation, fork.keys),
            (
                original.session_id,
                original.incarnation,
                original.keys.clone()
            )
        );
    }
    for copy in [&unmarked, &c, &raised] {
        assert_eq!(copy.log_bytes(), a.log_bytes());
    }
    for copy in [&unmarked, &b, &c] {
        assert_eq!(
            copy.stored_head().0.history_version,
            original.history_version
        );
    }
    assert!(raised.stored_head().0.history_version > original.history_version);

    let runtime_a = a.runtime().await;
    let replay_a = Subscription::start(&a, &runtime_a, SubscribeFrom::Start)
        .await
        .replay()
        .await;
    assert_eq!(pause_of(&replay_a), PauseReason::AuthRequired);
    let saved_a = end_of(&replay_a);
    assert!(runtime_a.stop_and_seal().await);

    let runtime_unmarked = unmarked.runtime().await;
    assert!(
        Subscription::start(&unmarked, &runtime_unmarked, resume(&saved_a))
            .await
            .replay()
            .await
            .is_empty()
    );
    assert!(runtime_unmarked.stop_and_seal().await);

    let runtime_b = b.runtime().await;
    let replay_b = Subscription::start(&b, &runtime_b, SubscribeFrom::Start)
        .await
        .replay()
        .await;
    assert_eq!(pause_of(&replay_b), PauseReason::Restart);
    let saved_b = end_of(&replay_b);
    same_terminal(&saved_a, &saved_b);
    Subscription::start(&b, &runtime_b, resume(&saved_a))
        .await
        .assert_expired()
        .await;
    assert!(runtime_b.stop_and_seal().await);
    drop(runtime_b);

    let following = append_following_turn(&b).await;
    let restarted = b.runtime().await;
    Subscription::start(&b, &restarted, resume(&saved_a))
        .await
        .assert_expired()
        .await;
    let restarted_suffix = assert_suffix(&b, &restarted, &saved_b, &following).await;
    assert!(restarted.stop_and_seal().await);
    drop(restarted);

    let mut recorded_c = None;
    for _ in 0..2 {
        let runtime_c = c.runtime().await;
        let replay_c = Subscription::start(&c, &runtime_c, SubscribeFrom::Start)
            .await
            .replay()
            .await;
        let current = end_of(&replay_c);
        let saved_c = recorded_c.get_or_insert_with(|| current.clone());
        assert_eq!(*saved_c, current);
        same_terminal(&saved_a, saved_c);
        same_terminal(&saved_b, saved_c);
        for displaced in [&saved_a, &saved_b] {
            Subscription::start(&c, &runtime_c, resume(displaced))
                .await
                .assert_expired()
                .await;
        }
        assert!(Subscription::start(&c, &runtime_c, resume(saved_c))
            .await
            .replay()
            .await
            .is_empty());
        assert!(runtime_c.stop_and_seal().await);
    }

    let runtime_raised = raised.runtime().await;
    let replay_raised = Subscription::start(&raised, &runtime_raised, SubscribeFrom::Start)
        .await
        .replay()
        .await;
    same_terminal(&saved_a, &end_of(&replay_raised));
    Subscription::start(&raised, &runtime_raised, resume(&saved_a))
        .await
        .assert_expired()
        .await;
    assert!(runtime_raised.stop_and_seal().await);

    let destination = ChatCopy::new(b.bind.clone());
    let (source, addr, key) = (b.backend(), b.addr(), deployment());
    let version = b.stored_head().1;
    let export = moves::Export::pinned(&source, &addr, version, "durable", &key)
        .await
        .unwrap();
    let export = moves::Export::decode(&export.encode(), &addr, &key).unwrap();
    let staged = destination.root.join("staged");
    export.stage(&staged, &addr, &key).await.unwrap();
    moves::freeze(&source, &addr, version, "cut", &key)
        .await
        .unwrap();
    moves::release(&source, &addr, "cut", "destination", None, &key)
        .await
        .unwrap();
    export
        .activate(
            &staged,
            &destination.class(),
            &addr,
            &key,
            &destination.root,
        )
        .unwrap();
    let receiver = destination.runtime().await;
    Subscription::start(&destination, &receiver, resume(&saved_a))
        .await
        .assert_expired()
        .await;
    let moved_suffix = assert_suffix(&destination, &receiver, &saved_b, &following).await;
    assert_eq!(moved_suffix, restarted_suffix);
    assert!(receiver.stop_and_seal().await);
}
