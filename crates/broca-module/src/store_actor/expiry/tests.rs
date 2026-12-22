//! The actor's retention deadline for a session kept by the older retention seconds.

use std::sync::Arc;

use broca_protocol::{Delivery, PauseReason, Role, RunFinishReason, RunId};
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::record::{
    Input, Pause, Placement, QueuedSend, Record, Retraction, RunEnd, RunStart, Steer,
};
use broca_session_store::session::Session;

use super::super::tests::{bind, deployment, executor, request, triple, ADDR};
use super::super::{LineageCmd, RunKind, StoreActor};
use super::Timer;
use crate::actor::{SendKey, SendOutcome};

const SECONDS: u64 = 60;

fn start(run: &str, ts: u64) -> Record {
    Record::RunStart(Box::new(RunStart {
        imported_ids: None,
        render_identity: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        run_id: run.into(),
        model: serde_json::from_value(
            serde_json::json!({"provider_module_id": "p", "model_id": "m"}),
        )
        .unwrap(),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: Some(ts),
        written_at_ms: Some(ts),
        session_class: None,
        retention_secs: Some(SECONDS),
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
    }))
}

fn end(run: &str, ts: u64) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: Some(ts),
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

/// The deadline of a session kept by the older retention seconds is decided again after every
/// write, from the records appended since the last decision only: over 50 runs each record is
/// read once, rather than the whole session after each run.
#[tokio::test]
async fn the_legacy_deadline_reads_each_record_once() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    let clock = broca_core::clock::Clock::default();
    let mut timer = Timer::default();
    for n in 0..50_u64 {
        let run = format!("r{n}");
        let ended = 10_000 + n * 1_000;
        session
            .append(&[start(&run, ended - 500), end(&run, ended)], true)
            .await
            .unwrap();
        assert_eq!(
            timer.deadline(&session, false, Some(&clock)).await,
            Some(ended + SECONDS * 1_000),
            "after {run}"
        );
        // Deciding again with nothing appended reads nothing.
        timer.deadline(&session, false, Some(&clock)).await;
    }
    // The session holds what its creation wrote too, which the first decision read.
    let held = session.records_from(0).await.unwrap().len();
    assert_eq!(timer.records_read, held);
}

#[tokio::test]
async fn first_retained_send_after_open_does_not_read_the_sealed_transcript() {
    const ENTRIES: u64 = 32_000;
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let address = SessionAddr(ADDR.into());
    let key = deployment();
    let mut session = Session::create(backend, address.clone(), triple(), &key, false)
        .await
        .unwrap();
    session
        .append(&[start("first", 10_000)], true)
        .await
        .unwrap();
    for batch in (1..=ENTRIES).step_by(256) {
        let mut records = Vec::new();
        for ordinal in batch..(batch + 256).min(ENTRIES + 1) {
            let mid = session.message_id(records.len() as u64 + 1);
            let role = if ordinal % 2 == 0 {
                Role::Assistant
            } else {
                Role::User
            };
            records.push(Record::Input(Input {
                media: Vec::new(),
                run_id: "first".into(),
                placement: Placement::RunInput,
                message: Arc::new(broca_protocol::Message::new(
                    role,
                    vec![broca_protocol::ContentBlock::Text {
                        text: format!("Synthetic history entry {ordinal}").into(),
                    }],
                )),
                written_at_ms: None,
                submission_id: None,
                notice: None,
                tags_v1: None,
                receipt_seq: None,
                pruned: Vec::new(),
            }));
            records.push(crate::store_media::tests::facts(ordinal, mid));
        }
        session.append(&records, false).await.unwrap();
    }
    session.append(&[end("first", 11_000)], true).await.unwrap();
    let sealed = session
        .seal_at_entry(ENTRIES, &Default::default(), 11_001)
        .await
        .unwrap()
        .unwrap();
    assert!(sealed.transcript_records as u64 >= ENTRIES - 1);
    drop(session);

    let session = Session::load(backend, address, &triple(), &key)
        .await
        .unwrap();
    let open_records = session.open_log_records().await.unwrap().len();
    let mut actor = StoreActor::new(
        bind(),
        session,
        Arc::new(executor(Vec::new(), None)),
        Box::<MemoryParts>::default(),
    );
    let (reply, result) = tokio::sync::oneshot::channel();
    // Refuse the extension before starting a provider run, so only Send's retention admission
    // can account for the reads. The clock stays disabled so expiry cannot prewarm the fold.
    let started = std::time::Instant::now();
    let bytes_before = backend.object_bytes_read();
    let reads_before = backend.object_reads();
    actor
        .handle(LineageCmd::Send {
            session_class: None,
            retention: Some(SECONDS + 1),
            stop_sequences_named: false,
            conversation_key: None,
            title: None,
            run_id: Some(RunId("next".into())),
            request: Box::new(request("next")),
            kind: RunKind::FreshOrResume,
            key: SendKey::Minted,
            skip_materialization: false,
            delivery: Delivery::Queue,
            plan: None,
            order: None,
            reply,
        })
        .await;
    let held = started.elapsed();
    assert!(matches!(
        result.await.unwrap(),
        SendOutcome::RetentionInvalid(_)
    ));
    let read = actor.retention_timer.records_read;
    let bytes = backend.object_bytes_read() - bytes_before;
    let reads = backend.object_reads() - reads_before;
    let sealed_ledger = sealed.ledger_records;
    eprintln!("cold Send: {held:?}, retention records read: {read}, open records: {open_records}, sealed ledger records: {sealed_ledger}, object reads: {reads}, bytes: {bytes}");
    assert!(read <= open_records + sealed_ledger, "the first Send read {read} records for {open_records} in the open log and {sealed_ledger} in the sealed ledger (hold: {held:?})");
}

#[tokio::test]
async fn ledger_retention_matches_the_full_fold_across_seal_and_reopen() {
    let backend = MemoryBackend::default();
    let addr = SessionAddr(ADDR.into());
    let key = deployment();
    let mut session = Session::create(&backend, addr.clone(), triple(), &key, false)
        .await
        .unwrap();
    let mut timer = Timer::default();
    let cases = [
        (start("r1", 10_000), 60),
        (
            Record::Steer(Steer {
                input: Vec::new(),
                written_at_ms: None,
                tags_v1: None,
                receipt: Some(serde_json::json!({"retention": 45, "ts_ms": 11_000}).into()),
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            }),
            45,
        ),
        (
            Record::QueuedSend(QueuedSend {
                submission_id: "sub-queued".into(),
                send_id: None,
                input: Vec::new(),
                setup: Vec::new(),
                written_at_ms: None,
                ts_ms: Some(11_500),
                request: None,
                receipt: Some(serde_json::json!({"retention": 30}).into()),
                delivery: None,
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            }),
            30,
        ),
        (
            Record::Retraction(Retraction {
                submission_id: "sub-queued".into(),
                failure: None,
                ended: None,
            }),
            30,
        ),
        (
            Record::Pause(Pause {
                run_id: "r1".into(),
                reason: PauseReason::Restart,
                ts_ms: Some(12_000),
                error: None,
                account_limit: None,
                spend_limit: None,
                routing_admission: None,
            }),
            30,
        ),
        (end("r1", 11_900), 30),
    ];
    for (record, seconds) in cases {
        session.append(&[record], true).await.unwrap();
        assert_timer_matches_full_fold(&session, &mut timer, seconds).await;
    }
    session
        .seal_carrying(None, &Default::default(), 12_001)
        .await
        .unwrap();
    drop(session);

    let mut session = Session::load(&backend, addr.clone(), &triple(), &key)
        .await
        .unwrap();
    let mut timer = Timer::default();
    let ledger = session.head().ledger_dir.as_ref().unwrap().object.clone();
    let page = backend.get_object(&addr, &ledger).await.unwrap().unwrap();
    backend.set_object(&addr, &ledger, vec![0]);
    assert!(
        timer.seconds(&session).await.is_err(),
        "an unreadable ledger cannot supply a retention answer"
    );
    assert_eq!(
        timer.at, 0,
        "a failed read must leave the cursor ready to retry"
    );
    backend.set_object(&addr, &ledger, page);
    assert_timer_matches_full_fold(&session, &mut timer, 30).await;
    assert_eq!(timer.fold.decided(), (30, 11_900, Some(41_900)));
    session.append(&[start("r2", 12_100)], true).await.unwrap();
    assert_timer_matches_full_fold(&session, &mut timer, 30).await;
    assert_eq!(timer.fold.decided(), (30, 12_100, None));
    session.append(&[end("r2", 12_200)], true).await.unwrap();
    assert_timer_matches_full_fold(&session, &mut timer, 30).await;
    assert_eq!(timer.fold.decided(), (30, 12_200, Some(42_200)));
}

async fn assert_timer_matches_full_fold<B: SessionBackend>(
    session: &Session<B>,
    timer: &mut Timer,
    seconds: u64,
) {
    let full = session.records_from(0).await.unwrap();
    let expected = crate::retention::store::store_policy(&full).unwrap();
    assert_eq!(timer.seconds(session).await.unwrap(), Some(seconds));
    assert_eq!(timer.fold.decided(), expected);
    let clock = broca_core::clock::Clock::default();
    assert_eq!(
        timer.deadline(session, false, Some(&clock)).await,
        expected.2
    );
}
