use std::sync::Arc;

use broca_core::admission::selected_turn_identity_digest;
use broca_protocol::BindPrincipal;
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::queue::{self, Receipt};
use broca_session_loop::writer::Writer as _;
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::idindex::IndexError;
use broca_session_store::record::{QueueEnd, Record, Retraction, SessionRefresh};
use broca_session_store::session::{Session, SessionError};
use broca_session_store::synthetic::{Runs, Shape};
use cortexkit_role_llm_runner::selected_turn::{decode, Request};
use serde_json::{json, Value};

use super::decision::{Decision, ReadFault, Refusal, Reuse};
use super::{SendOutcome, StoreActor};
use crate::store_actor::tests::{
    bind, deployment, executor, plan_manifest, triple, untooled, ADDR,
};
use crate::store_status::StatusError;

const NEW: &str = "guarded-retry";
const OLD: &str = "prior-send";
const OWNER: &str = "synthetic-owner";
const PREVIOUS: &str = "synthetic-previous";
const SELECTED: &str = "sub-selected";
const GOLDEN: &str =
    "broca.selected-turn.v1:1bd87b63b5a66158a7de77fd3219f0db0e99b4a7349190ec6b9859b442ad06f4";

type Actor = StoreActor<&'static MemoryBackend>;

fn principal(module_id: &str) -> BindPrincipal {
    BindPrincipal::Reserved {
        module_id: module_id.into(),
    }
}

fn request_with(change: impl FnOnce(&mut Value)) -> Request {
    let mut params = json!({
        "delivery": "selected_turn",
        "send_id": NEW,
        "model": {"provider": "fake", "model": "fake"},
        "replaces": {"send_id": OLD},
        "prompt": "synthetic selected retry",
    });
    change(&mut params);
    decode(params.as_object().unwrap(), true).unwrap().unwrap()
}

fn request() -> Request {
    request_with(|_| {})
}

async fn fresh() -> (Actor, &'static MemoryBackend) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(ADDR.into()),
        triple(),
        &deployment(),
        false,
    )
    .await
    .unwrap();
    (
        StoreActor::new(
            bind(),
            session,
            Arc::new(executor(vec![], None)),
            Box::new(MemoryParts::default()),
        ),
        backend,
    )
}

fn queued(
    parts: &mut SharedParts,
    submission: &str,
    key: &str,
    sender: Option<BindPrincipal>,
    selected: Option<Option<&str>>,
) -> Record {
    let mut queued = queue::queued_send(
        submission,
        Some(key),
        &untooled("synthetic selected retry"),
        &Receipt {
            principal: sender,
            request_identity_digest: selected.flatten().map(str::to_owned),
            ..Receipt::default()
        },
        Default::default(),
        None,
        parts,
    )
    .unwrap();
    if selected.is_some() {
        let mut stored = queued.request.as_ref().unwrap().parse();
        stored["service_tier_level"] = Value::Null;
        queued.request = Some(stored.into());
        queued.delivery = Some("selected_turn".into());
        queued.replaces_send_id = Some(OLD.into());
    }
    Record::QueuedSend(queued)
}

async fn append(actor: &mut Actor, records: &[Record]) {
    actor.session.append(records, true).await.unwrap();
}

async fn store_send(
    actor: &mut Actor,
    submission: &str,
    key: &str,
    sender: Option<BindPrincipal>,
    selected: Option<Option<&str>>,
) {
    let record = queued(&mut actor.parts, submission, key, sender, selected);
    append(actor, &[record]).await;
}

fn ended(submission: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: submission.into(),
        failure: None,
        ended: Some(QueueEnd {
            reason: json!({"kind": "catalog_withdrawn"}),
            at_ms: 20,
        }),
    })
}

async fn prove_old(actor: &mut Actor, sender: BindPrincipal) {
    store_send(actor, "sub-prior", OLD, Some(sender), None).await;
    append(actor, &[ended("sub-prior")]).await;
}

async fn refresh(actor: &mut Actor, generation: u64, senders: Value, model: Value) {
    let mut setup = Vec::new();
    let manifest = plan_manifest("sender-plan", json!({"senders": senders, "model": model}));
    let manifest =
        broca_session_loop::run::manifest_parts(&manifest, &mut actor.parts, &mut setup).unwrap();
    let run_in_progress = actor.session.operations().run.is_some();
    append(
        actor,
        &[Record::SessionRefresh(SessionRefresh {
            generation,
            policy: "immediately".into(),
            run_in_progress,
            applies_from_next_run: true,
            setup,
            manifest,
            selection: Some(model),
            refetch: Vec::new(),
            system_note: None,
            accepted_at_ms: None,
            model_timing: None,
        })],
    )
    .await;
}

async fn begin(
    actor: &mut Actor,
    runs: &mut Runs,
    id: &str,
    change: impl FnOnce(&mut broca_session_store::record::RunStart),
) {
    let mut opening = runs.start(id);
    let Record::RunStart(start) = &mut opening[0][0] else {
        panic!("a synthetic run must start with RunStart");
    };
    change(start);
    for batch in opening {
        append(actor, &batch).await;
    }
}

async fn finish(actor: &mut Actor, runs: &mut Runs, id: &str) {
    for batch in runs.finish(id, 1) {
        append(actor, &batch).await;
    }
}

async fn decide(actor: &Actor, request: &Request, sender: &BindPrincipal) -> Decision {
    let head = actor.session.next_seq();
    let decision = tokio::time::timeout(
        broca_test_support::EVENT_HANG_GUARD,
        actor.decide_selected_turn(request, sender),
    )
    .await
    .expect("the indexed decision should complete without dispatching a run");
    assert_eq!(
        actor.session.next_seq(),
        head,
        "the decision appended records"
    );
    decision
}

fn assert_refused(decision: Decision, expected: Refusal) {
    match decision {
        Decision::Refused(actual) => assert_eq!(actual, expected),
        other => panic!("expected {expected:?}; got {other:?}"),
    }
}

#[tokio::test]
async fn repeat_reads_the_waiting_started_and_finished_receipts() {
    let (mut actor, _) = fresh().await;
    let sender = BindPrincipal::Direct;
    store_send(
        &mut actor,
        SELECTED,
        NEW,
        Some(sender.clone()),
        Some(Some(GOLDEN)),
    )
    .await;
    let request = request();
    let waiting = decide(&actor, &request, &sender).await;
    assert!(
        matches!(waiting, Decision::Repeat(SendOutcome::Pending { submission_id, .. }) if submission_id.0 == SELECTED)
    );

    let mut runs = Runs::new(&Shape::production(2), 0);
    begin(&mut actor, &mut runs, "selected", |start| {
        start.submission_id = Some(SELECTED.into());
        start.send_id = Some(NEW.into());
        assert!(start.principal.is_none() && start.run_choices.is_none());
    })
    .await;
    let active = decide(&actor, &request, &sender).await;
    assert!(
        matches!(&active, Decision::Repeat(SendOutcome::Active { run_id, delivered: Some(_) }) if run_id.0 == "selected"),
        "expected the active receipt; got {active:?}"
    );
    finish(&mut actor, &mut runs, "selected").await;
    let finished = decide(&actor, &request, &sender).await;
    assert!(
        matches!(&finished, Decision::Repeat(SendOutcome::Finished { run_id, delivered: Some(_), .. }) if run_id.0 == "selected"),
        "expected the finished receipt; got {finished:?}"
    );
}

#[tokio::test]
async fn a_linked_start_must_agree_with_the_queued_identity() {
    for (submission, sender) in [
        (Some(SELECTED), Some(json!(principal("other")))),
        (Some(SELECTED), Some(json!({"unrecognized": true}))),
        (Some("sub-not-selected"), None),
    ] {
        let (mut actor, _) = fresh().await;
        store_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(BindPrincipal::Direct),
            Some(Some(GOLDEN)),
        )
        .await;
        let mut runs = Runs::new(&Shape::production(2), 0);
        begin(&mut actor, &mut runs, "selected", |start| {
            start.submission_id = submission.map(str::to_owned);
            start.send_id = Some(NEW.into());
            start.principal = sender;
        })
        .await;
        let outcome = decide(&actor, &request(), &BindPrincipal::Direct).await;
        assert!(
            matches!(outcome, Decision::ContradictoryEvidence),
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn exact_namespace_is_checked_before_payload_and_predecessor_refusals() {
    let (mut actor, _) = fresh().await;
    let sender = principal(OWNER);
    store_send(
        &mut actor,
        SELECTED,
        NEW,
        Some(sender.clone()),
        Some(Some(GOLDEN)),
    )
    .await;
    let different_input = request_with(|p| p["prompt"] = "different input".into());
    assert_refused(
        decide(&actor, &different_input, &sender).await,
        Refusal::SendIdReuse(Reuse::RequestDiffers),
    );
    let different_predecessor = request_with(|p| p["replaces"]["send_id"] = "another-old".into());
    assert_refused(
        decide(&actor, &different_predecessor, &sender).await,
        Refusal::SendIdReuse(Reuse::Predecessor),
    );
    store_send(&mut actor, "sub-other", NEW, Some(principal("other")), None).await;
    assert!(matches!(
        decide(&actor, &request(), &sender).await,
        Decision::Repeat(_)
    ));
    store_send(&mut actor, "sub-ordinary", NEW, Some(sender.clone()), None).await;
    assert_refused(
        decide(&actor, &different_predecessor, &sender).await,
        Refusal::SendIdReuse(Reuse::Delivery),
    );
}

#[tokio::test]
async fn a_steer_conflicts_unless_its_receipt_names_another_sender() {
    let (mut actor, _) = fresh().await;
    let sender = BindPrincipal::Direct;
    let mut runs = Runs::new(&Shape::production(2), 0);
    begin(&mut actor, &mut runs, "ongoing", |_| {}).await;
    store_send(
        &mut actor,
        SELECTED,
        NEW,
        Some(sender.clone()),
        Some(Some(GOLDEN)),
    )
    .await;
    for (sent_by, repeats) in [(Some(principal("other")), true), (None, false)] {
        let mut receipt = json!({"send_id": NEW});
        if let Some(sent_by) = sent_by {
            receipt["sent_by"] = json!(sent_by);
        }
        append(
            &mut actor,
            &[Record::Steer(broca_session_store::record::Steer {
                input: Vec::new(),
                written_at_ms: None,
                tags_v1: None,
                receipt: Some(receipt.into()),
                media: Vec::new(),
                message_marks: None,
                named_speaker: None,
                kept_notice: None,
            })],
        )
        .await;
        let outcome = decide(&actor, &request(), &sender).await;
        if repeats {
            assert!(matches!(outcome, Decision::Repeat(_)), "{outcome:?}");
        } else {
            assert_refused(outcome, Refusal::SendIdReuse(Reuse::Delivery));
        }
    }
}

#[tokio::test]
async fn unresolved_duplicate_or_unbacked_evidence_never_repeats() {
    let sender = BindPrincipal::Direct;
    for digest in [
        None,
        Some("ordinary:1234"),
        Some("broca.selected-turn.v1:1"),
    ] {
        let (mut actor, _) = fresh().await;
        store_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(sender.clone()),
            Some(digest),
        )
        .await;
        let outcome = decide(&actor, &request(), &sender).await;
        assert!(
            matches!(outcome, Decision::ContradictoryEvidence),
            "{outcome:?}"
        );
    }
    for (sub, key, other) in [
        ("sub-other", NEW, Some(sender.clone())),
        ("sub-other", NEW, None),
        (SELECTED, "different-key", Some(principal("other"))),
    ] {
        let (mut actor, _) = fresh().await;
        store_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(sender.clone()),
            Some(Some(GOLDEN)),
        )
        .await;
        if sub == SELECTED {
            append(&mut actor, &[ended(SELECTED)]).await;
        }
        store_send(&mut actor, sub, key, other, Some(Some(GOLDEN))).await;
        let outcome = decide(&actor, &request(), &sender).await;
        assert!(
            matches!(outcome, Decision::ContradictoryEvidence),
            "{outcome:?}"
        );
    }
    for changed_submission in [false, true] {
        let (mut actor, _) = fresh().await;
        store_send(&mut actor, SELECTED, NEW, Some(sender.clone()), None).await;
        let marker = &mut actor.session.operations.queue[0];
        marker.selected_turn = Some(true);
        if changed_submission {
            marker.submission_id = "sub-absent".into();
        }
        let outcome = decide(&actor, &request(), &sender).await;
        assert!(
            matches!(outcome, Decision::ContradictoryEvidence),
            "{outcome:?}"
        );
    }
}

#[tokio::test]
async fn succession_uses_only_the_current_plans_one_hop_and_not_its_choice() {
    let (mut actor, _) = fresh().await;
    let sender = principal(OWNER);
    let request = request();
    let changed = request_with(|p| p["prompt"] = "another payload".into());
    let digest = selected_turn_identity_digest(&changed);
    let senders = json!([
        {"module": OWNER, "succeeds": PREVIOUS, "idle_start": true},
        {"module": PREVIOUS, "succeeds": "synthetic-two-back", "idle_start": true},
    ]);
    let selection = json!({"provider": "fake", "model": "fake"});
    let mut runs = Runs::new(&Shape::production(2), 0);
    begin(&mut actor, &mut runs, "first", |_| {}).await;
    refresh(&mut actor, 1, senders, selection.clone()).await;
    // The accepted choice is unreadable, but the sender relation lives in a separate read.
    actor.session.operations.plan.as_mut().unwrap().selection = Some(json!(7));
    assert!(matches!(
        actor.check_selected_turn_choice(request.model()),
        Err(ReadFault::Selection(_))
    ));

    store_send(
        &mut actor,
        SELECTED,
        NEW,
        Some(sender.clone()),
        Some(Some(GOLDEN)),
    )
    .await;
    store_send(
        &mut actor,
        "sub-two-back",
        NEW,
        Some(principal("synthetic-two-back")),
        None,
    )
    .await;
    assert!(
        matches!(decide(&actor, &request, &sender).await, Decision::Repeat(SendOutcome::Pending { submission_id, .. }) if submission_id.0 == SELECTED)
    );

    store_send(
        &mut actor,
        "sub-previous",
        NEW,
        Some(principal(PREVIOUS)),
        Some(Some(digest.as_str())),
    )
    .await;
    assert!(
        matches!(decide(&actor, &changed, &sender).await, Decision::Repeat(SendOutcome::Pending { submission_id, .. }) if submission_id.0 == "sub-previous")
    );
    assert_refused(
        decide(&actor, &request, &sender).await,
        Refusal::SendIdReuse(Reuse::RequestDiffers),
    );
    store_send(
        &mut actor,
        "sub-previous-two",
        NEW,
        Some(principal(PREVIOUS)),
        Some(Some(GOLDEN)),
    )
    .await;
    assert!(matches!(
        decide(&actor, &request, &sender).await,
        Decision::ContradictoryEvidence
    ));

    refresh(
        &mut actor,
        2,
        json!([{"module": OWNER, "idle_start": true}]),
        selection,
    )
    .await;
    assert!(
        matches!(decide(&actor, &request, &sender).await, Decision::Repeat(SendOutcome::Pending { submission_id, .. }) if submission_id.0 == SELECTED)
    );
    actor.parts = SharedParts::new(Box::new(MemoryParts::default()));
    let fault = decide(&actor, &request, &sender).await;
    assert!(
        matches!(fault, Decision::ReadFault(ReadFault::SenderSuccession(reason)) if reason.contains("accepted refresh"))
    );
}

#[tokio::test]
async fn fresh_requires_the_actual_senders_proof_then_the_latest_choice() {
    let (mut actor, _) = fresh().await;
    let sender = BindPrincipal::Direct;
    let request = request();
    prove_old(&mut actor, principal(PREVIOUS)).await;
    assert_refused(
        decide(&actor, &request, &sender).await,
        Refusal::ReplacedSendUnproven {
            send_id: OLD.into(),
        },
    );
    store_send(&mut actor, "sub-own-prior", OLD, Some(sender.clone()), None).await;
    append(&mut actor, &[ended("sub-own-prior")]).await;
    assert_refused(
        decide(&actor, &request, &sender).await,
        Refusal::SelectionChanged,
    );

    let mut runs = Runs::new(&Shape::production(2), 0);
    begin(&mut actor, &mut runs, "first", |_| {}).await;
    let choice = json!({"provider": "fake", "model": "fake"});
    refresh(&mut actor, 1, json!([]), choice).await;
    store_send(
        &mut actor,
        "sub-unrelated",
        NEW,
        Some(principal("other")),
        Some(Some(GOLDEN)),
    )
    .await;
    // The active run has not applied the refresh; admission still takes its accepted choice.
    let result = decide(&actor, &request, &sender).await;
    assert!(matches!(result, Decision::Fresh(digest) if digest.as_str() == GOLDEN));
    let standard = request_with(|p| p["service_tier"] = "standard".into());
    assert!(actor.check_selected_turn_choice(standard.model()).unwrap());

    let other_choice = json!({"provider": "fake", "model": "different"});
    refresh(&mut actor, 2, json!([]), other_choice).await;
    assert!(!actor.check_selected_turn_choice(request.model()).unwrap());
    assert_refused(
        decide(&actor, &request, &sender).await,
        Refusal::SelectionChanged,
    );
    actor.session.operations.plan.as_mut().unwrap().selection = Some(json!(7));
    let fault = decide(&actor, &request, &sender).await;
    assert!(
        matches!(fault, Decision::ReadFault(ReadFault::Selection(reason)) if reason.contains("recorded model choice"))
    );
    let missing = request_with(|p| p["replaces"]["send_id"] = "not-proved".into());
    assert_refused(
        decide(&actor, &missing, &sender).await,
        Refusal::ReplacedSendUnproven {
            send_id: "not-proved".into(),
        },
    );
}

#[tokio::test]
async fn a_missing_index_is_a_read_fault_not_missing_evidence() {
    let (mut actor, backend) = fresh().await;
    let sender = BindPrincipal::Direct;
    store_send(
        &mut actor,
        SELECTED,
        NEW,
        Some(sender.clone()),
        Some(Some(GOLDEN)),
    )
    .await;
    actor.session.seal(None, 30).await.unwrap();
    assert!(matches!(
        decide(&actor, &request(), &sender).await,
        Decision::Repeat(_)
    ));
    let addr = SessionAddr(ADDR.into());
    let root = actor.session.head().id_index.clone().unwrap();
    let (_, version) = backend.read_head(&addr).await.unwrap().unwrap();
    backend.delete_object(&addr, &root, version).await.unwrap();
    let outcome = decide(&actor, &request(), &sender).await;
    assert!(matches!(
        outcome,
        Decision::ReadFault(ReadFault::Status(StatusError::Session(SessionError::Index(IndexError::Missing(name))))) if name == root
    ));
}
