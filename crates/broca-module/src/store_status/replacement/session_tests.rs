use std::collections::BTreeMap;

use broca_protocol::{BindPrincipal, RunFinishReason, SubmissionRequest};
use broca_session_loop::parts::MemoryParts;
use broca_session_loop::queue::{queued_send, Queued, Receipt};
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend, Version};
use broca_session_store::codec::Id128;
use broca_session_store::head::SessionTriple;
use broca_session_store::idindex::{IdKind, IndexError};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{
    Delivery, DeliveryOrdered, QueueEnd, Record, Retraction, RunEnd, RunStart,
};
use broca_session_store::session::{Session, SessionError};
use serde_json::{json, Value};

use super::{replacement_proven, StatusError};
use crate::store_send_states::tests::run_start;

const OLD: &str = "Old/opaque:01";
const NEW: &str = "new-message";
const RUN: &str = "queued-run";
const SUBMISSION: &str = "sub-queued-run";
const OWNER: &str = "module-a";
const DELEGATE: &str = "module-b";
const AT_MS: u64 = 10;

fn principal(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

fn addr() -> SessionAddr {
    SessionAddr("0123456789abcdef".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/synthetic".into(),
        harness: "replacement-test".into(),
        session: "chat".into(),
    }
}

fn deployment(cipher: Cipher) -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32]).creating(cipher)
}

async fn create(backend: &MemoryBackend, cipher: Cipher) -> Session<&MemoryBackend> {
    Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap()
}

fn queued(submission: &str, sent_by: Option<&str>) -> Record {
    let request: SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "queued question"}]}],
    }))
    .unwrap();
    Record::QueuedSend(
        queued_send(
            submission,
            Some(OLD),
            &request,
            &Receipt {
                principal: Some(principal(OWNER)),
                sent_by: sent_by.map(principal),
                ..Receipt::default()
            },
            Queued {
                written_at_ms: Some(AT_MS),
                ..Queued::default()
            },
            None,
            &mut MemoryParts::default(),
        )
        .unwrap(),
    )
}

fn order(submission: &str, modes: &[&str], sent_by: Option<&str>) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: submission.into(),
        order: json!({"modes": modes}),
        sent_by: sent_by.map(|id| json!(principal(id))),
    })
}

fn error(code: &str) -> Value {
    json!({"class": "transient", "provider_code": code, "message": "Synthetic failure"})
}

fn retraction(submission: &str, failure: Option<Value>, reason: Option<&str>) -> Record {
    Record::Retraction(Retraction {
        submission_id: submission.into(),
        failure,
        ended: reason.map(|reason| QueueEnd {
            reason: json!({"kind": reason}),
            at_ms: AT_MS + 1,
        }),
    })
}

fn refusal(reason: Option<&str>, code: &str) -> Record {
    retraction(
        SUBMISSION,
        Some(json!({"run_id": RUN, "error": error(code)})),
        reason,
    )
}

fn catalog_refusal() -> Record {
    refusal(Some("catalog_withdrawn"), "catalog_withdrawn")
}

fn owner_start(run: &str, submission: Option<&str>, send: Option<&str>) -> Box<RunStart> {
    let Record::RunStart(mut start) = run_start(run, submission, send.map(|id| (id, OWNER))) else {
        unreachable!("run start fixture")
    };
    start.principal = Some(json!(principal(OWNER)));
    start
}

fn run_end(run: &str, reason: RunFinishReason, error: Option<Value>) -> Record {
    Record::RunEnd(RunEnd {
        run_id: run.into(),
        reason,
        usage: None,
        ts_ms: Some(AT_MS + 1),
        retries_used: 0,
        interrupt_reason: None,
        error: error.map(Into::into),
    })
}

async fn check(
    session: &Session<&MemoryBackend>,
    sender: &str,
    old: &str,
    expected: bool,
    name: &str,
) {
    let result = replacement_proven(session, &principal(sender), old, NEW).await;
    assert!(
        matches!(result, Ok(actual) if actual == expected),
        "{name}: expected Ok({expected}), got {result:?}"
    );
}

#[tokio::test]
async fn recognizes_a_legacy_failure_and_each_modern_refusal() {
    for (name, reason, code) in [
        (
            "older failure-only retraction",
            None,
            "queued_send_unreadable",
        ),
        (
            "CatalogWithdrawn",
            Some("catalog_withdrawn"),
            "catalog_withdrawn",
        ),
        // No runtime path emits routing_refused yet, so append its stored form directly.
        (
            "RoutingRefused",
            Some("routing_refused"),
            "account_limit_exhausted",
        ),
        (
            "CredentialVaultUnavailable",
            Some("credential_vault_unavailable"),
            "credential_vault_unavailable",
        ),
        (
            "SelectionChanged",
            Some("selection_changed"),
            "selection_changed",
        ),
    ] {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, Cipher::None).await;
        session
            .append(&[queued(SUBMISSION, None)], true)
            .await
            .unwrap();
        session
            .append(&[refusal(reason, code)], true)
            .await
            .unwrap();
        check(&session, OWNER, OLD, true, name).await;
    }
}

#[tokio::test]
async fn attributes_a_refused_delegated_message_to_its_sender_not_its_owner() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    session
        .append(
            &[
                Record::RunStart(owner_start("owner-run", None, Some("owner-start"))),
                run_end("owner-run", RunFinishReason::Completed, None),
            ],
            true,
        )
        .await
        .unwrap();
    session
        .append(
            &[
                order(SUBMISSION, &["idle_start"], Some(DELEGATE)),
                queued(SUBMISSION, Some(DELEGATE)),
            ],
            true,
        )
        .await
        .unwrap();
    session.append(&[catalog_refusal()], true).await.unwrap();

    check(&session, DELEGATE, OLD, true, "recorded delegate").await;
    check(&session, OWNER, OLD, false, "session and running principal").await;
}

#[tokio::test]
async fn distinguishes_two_senders_sharing_a_send_id() {
    const WAITING: &str = "sub-delegated-run";
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    session
        .append(&[queued(SUBMISSION, None)], true)
        .await
        .unwrap();
    session
        .append(
            &[
                order(WAITING, &["idle_start"], Some(DELEGATE)),
                queued(WAITING, Some(DELEGATE)),
            ],
            true,
        )
        .await
        .unwrap();
    session.append(&[catalog_refusal()], true).await.unwrap();

    check(&session, OWNER, OLD, true, "refused sender").await;
    check(
        &session,
        DELEGATE,
        OLD,
        false,
        "waiting sender with the same id",
    )
    .await;
}

#[tokio::test]
async fn a_frozen_plan_successor_cannot_prove_its_predecessors_refusal() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    let mut parts = MemoryParts::default();
    let manifest = serde_json::from_value(json!({
        "plan": json!({"senders": [{"module": DELEGATE, "succeeds": OWNER, "idle_start": true}]}).to_string(),
        "plan_identity": "synthetic-plan",
        "composition_digest": "synthetic-composition",
        "tools": [],
        "fetches": [],
        "system_text": "",
        "system_digest": "synthetic-system",
        "join_version": 1,
        "role_versions": {},
    })).unwrap();
    let mut start = owner_start("planned-run", None, None);
    let rest =
        broca_session_loop::run::manifest_parts(&manifest, &mut parts, &mut start.setup).unwrap();
    start.run_choices = Some(json!({"manifest": rest}));
    session
        .append(
            &[
                Record::RunStart(start),
                run_end("planned-run", RunFinishReason::Completed, None),
            ],
            true,
        )
        .await
        .unwrap();
    let senders = broca_session_loop::plan::senders(&session.operations, &parts).unwrap();
    assert_eq!(
        cortexkit_role_llm_runner::sender_succession::predecessor(&senders, DELEGATE),
        Some(OWNER)
    );

    session
        .append(&[queued(SUBMISSION, None), catalog_refusal()], true)
        .await
        .unwrap();
    check(&session, OWNER, OLD, true, "recorded predecessor").await;
    check(&session, DELEGATE, OLD, false, "plan successor").await;
}

#[tokio::test]
async fn finds_the_exact_send_id_after_closing_and_reopening_the_chat() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    session
        .append(&[queued(SUBMISSION, None), catalog_refusal()], true)
        .await
        .unwrap();
    let incarnation = session.head().incarnation;
    session.close().await.unwrap();

    let reopened = Session::load(&backend, addr(), &triple(), &deployment(Cipher::None))
        .await
        .unwrap();
    assert_eq!(reopened.head().incarnation, incarnation);
    check(&reopened, OWNER, OLD, true, "exact stored id").await;
    check(&reopened, OWNER, "old/opaque:01", false, "changed case").await;
}

#[derive(Debug, PartialEq, Eq)]
struct StoredBytes {
    head: (Vec<u8>, Version),
    logs: BTreeMap<Id128, Vec<u8>>,
    objects: BTreeMap<String, Vec<u8>>,
    setup: BTreeMap<String, Vec<u8>>,
}

async fn stored_bytes(backend: &MemoryBackend) -> StoredBytes {
    let addr = addr();
    let head = backend.read_head(&addr).await.unwrap().unwrap();
    let mut logs = BTreeMap::new();
    for log in backend.log_names(&addr) {
        let end = backend.log_end(&addr, &log).await.unwrap();
        logs.insert(log, backend.read_log(&addr, &log, 0..end).await.unwrap());
    }
    let mut objects = BTreeMap::new();
    for name in backend.object_names(&addr) {
        let bytes = backend.get_object(&addr, &name).await.unwrap().unwrap();
        objects.insert(name, bytes);
    }
    let mut setup = BTreeMap::new();
    for name in backend.setup_names() {
        let bytes = backend.get_setup(&name).await.unwrap().unwrap();
        setup.insert(name, bytes);
    }
    StoredBytes {
        head,
        logs,
        objects,
        setup,
    }
}

#[tokio::test]
async fn rereads_sealed_refusals_without_writes_in_both_cipher_modes() {
    for (name, cipher) in [
        ("plain", Cipher::None),
        ("encrypted", Cipher::XChaCha20Poly1305),
    ] {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, cipher).await;
        session
            .append(&[queued(SUBMISSION, None), catalog_refusal()], true)
            .await
            .unwrap();
        session.seal(None, AT_MS + 2).await.unwrap();
        session.close().await.unwrap();

        let reopened = Session::load(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        assert_eq!(reopened.head().cipher(), cipher, "{name}");
        assert!(
            reopened.head().id_index.is_some(),
            "{name}: expected an on-disk id index"
        );
        assert!(
            reopened
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .all(|(_, record)| !matches!(
                    record,
                    Record::QueuedSend(_) | Record::Retraction(_)
                )),
            "{name}: queue and refusal must be sealed"
        );

        let seq = reopened.next_seq();
        let bytes = stored_bytes(&backend).await;
        check(&reopened, OWNER, OLD, true, name).await;
        check(&reopened, OWNER, OLD, true, name).await;
        assert_eq!(reopened.next_seq(), seq, "{name}: next sequence");
        assert_eq!(stored_bytes(&backend).await, bytes, "{name}: durable bytes");
    }
}

#[tokio::test]
async fn sealed_refusal_is_not_proof_that_its_waiting_replacement_was_also_refused() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, cipher).await;
        session
            .append(&[queued(SUBMISSION, None), catalog_refusal()], true)
            .await
            .unwrap();
        check(&session, OWNER, OLD, true, "recorded refusal").await;
        let Record::QueuedSend(mut retry) = queued("sub-second", None) else {
            unreachable!()
        };
        let mut request = retry.request.as_ref().unwrap().parse();
        request["service_tier_level"] = Value::Null;
        retry.request = Some(request.into());
        retry.delivery = Some("selected_turn".into());
        retry.send_id = Some(NEW.into());
        retry.replaces_send_id = Some(OLD.into());
        session
            .append(&[Record::QueuedSend(retry)], true)
            .await
            .unwrap();
        session.seal(None, AT_MS + 2).await.unwrap();
        session.close().await.unwrap();

        let reopened = Session::load(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        let before = stored_bytes(&backend).await;
        let pending = &reopened.operations.queue;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].send_id.as_deref(), Some(NEW));
        assert_eq!(pending[0].selected_turn, Some(true));
        let records = reopened
            .find_id(IdKind::SubmissionId, "sub-second")
            .await
            .unwrap();
        assert!(matches!(&records[..], [(_, Record::QueuedSend(send))]
            if send.is_selected_turn() && send.replaces_send_id.as_deref() == Some(OLD)));
        check(&reopened, OWNER, OLD, true, "earlier refusal").await;
        check(&reopened, DELEGATE, OLD, false, "another sender").await;
        assert!(
            !replacement_proven(&reopened, &principal(OWNER), NEW, "third")
                .await
                .unwrap()
        );
        assert_eq!(stored_bytes(&backend).await, before);
    }
}

#[tokio::test]
async fn a_started_run_with_an_error_and_no_delivery_record_is_not_proof() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    session
        .append(&[queued(SUBMISSION, None)], true)
        .await
        .unwrap();
    session
        .append(
            &[
                Record::RunStart(owner_start(RUN, Some(SUBMISSION), Some(OLD))),
                run_end(
                    RUN,
                    RunFinishReason::Error,
                    Some(error("account_limit_exhausted")),
                ),
            ],
            true,
        )
        .await
        .unwrap();
    let run = session.find_id(IdKind::RunId, RUN).await.unwrap();
    assert!(
        matches!(run.as_slice(), [(_, Record::RunStart(_)), (_, Record::RunEnd(end))] if end.reason == RunFinishReason::Error && end.error.is_some())
    );
    let submission = session
        .find_id(IdKind::SubmissionId, SUBMISSION)
        .await
        .unwrap();
    assert!(matches!(
        submission.as_slice(),
        [(_, Record::QueuedSend(_)), (_, Record::RunStart(_))]
    ));

    check(
        &session,
        OWNER,
        OLD,
        false,
        "started run that ended in error",
    )
    .await;
}

#[tokio::test]
async fn joining_another_turn_is_not_proof() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    let carrier = "carrying-run";
    session
        .append(
            &[Record::RunStart(owner_start(
                carrier,
                None,
                Some("carrier-send"),
            ))],
            true,
        )
        .await
        .unwrap();
    let queued = queued(SUBMISSION, None);
    let Record::QueuedSend(send) = &queued else {
        unreachable!("queued send fixture")
    };
    let delivered = Record::Delivery(Delivery {
        submission_id: SUBMISSION.into(),
        run_id: carrier.into(),
        mode: "steer".into(),
        input: send.input.clone(),
        tool_call_id: None,
        appended_text: None,
        written_at_ms: Some(AT_MS),
        tags_v1: None,
        input_listed: None,
        message: None,
    });
    session
        .append(&[order(SUBMISSION, &["steer"], None), queued], true)
        .await
        .unwrap();
    session.append(&[delivered], true).await.unwrap();
    let submission = session
        .find_id(IdKind::SubmissionId, SUBMISSION)
        .await
        .unwrap();
    assert!(
        matches!(submission.last(), Some((_, Record::Delivery(delivery))) if delivery.run_id == carrier)
    );

    check(&session, OWNER, OLD, false, "delivered to another turn").await;
}

#[tokio::test]
async fn neither_waiting_nor_a_simple_retraction_is_proof() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    session
        .append(&[queued(SUBMISSION, None)], true)
        .await
        .unwrap();
    check(&session, OWNER, OLD, false, "still waiting").await;
    session
        .append(&[retraction(SUBMISSION, None, None)], true)
        .await
        .unwrap();
    check(&session, OWNER, OLD, false, "retraction without a failure").await;
}

#[tokio::test]
async fn neither_an_import_id_nor_an_unknown_id_is_proof() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    let mut start = owner_start("imported-run", None, Some(OLD));
    start.seeded = Some(true);
    session
        .append(
            &[
                Record::RunStart(start),
                run_end("imported-run", RunFinishReason::Completed, None),
            ],
            true,
        )
        .await
        .unwrap();
    assert!(
        matches!(session.find_id(IdKind::SendId, OLD).await.unwrap().as_slice(), [(_, Record::RunStart(start))] if start.seeded == Some(true))
    );
    check(
        &session,
        OWNER,
        OLD,
        false,
        "only a seeded run names the id",
    )
    .await;
    check(
        &session,
        OWNER,
        "not-in-this-session",
        false,
        "unknown to this session",
    )
    .await;
}

#[tokio::test]
async fn propagates_a_missing_index_object_from_the_backend() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, Cipher::None).await;
    session
        .append(&[queued(SUBMISSION, None), catalog_refusal()], true)
        .await
        .unwrap();
    session.seal(None, AT_MS + 2).await.unwrap();
    check(&session, OWNER, OLD, true, "intact sealed index").await;
    let root = session.head().id_index.clone().unwrap();
    let (_, version) = backend.read_head(&addr()).await.unwrap().unwrap();
    backend
        .delete_object(&addr(), &root, version)
        .await
        .unwrap();

    let result = replacement_proven(&session, &principal(OWNER), OLD, NEW).await;
    assert!(
        matches!(&result, Err(StatusError::Session(SessionError::Index(IndexError::Missing(name)))) if name == &root),
        "expected a failed index read for {root}, got {result:?}"
    );
}
