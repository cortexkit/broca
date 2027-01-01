use super::{executor, is_pending, text_step, untooled};
use crate::actor::{LineageCmd, SendKey, SendOutcome};
use crate::executor::RunKind;
use crate::store_actor::selected_turn::FirstToDrain;
use crate::store_actor::{tests, StoreActor};
use broca_protocol::{ContentBlock, Delivery, DeliveryOrder, Role, RunId};
use broca_session_loop::parts::{MemoryParts, SharedParts};
use broca_session_loop::{queue, Writer as _};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::record::{
    DeliveryOrdered, Record, Retraction, SendWaitReason, SendWaiting,
};
use broca_session_store::session::Session;
use serde_json::json;
use std::sync::Arc;
use tokio::sync::oneshot;

const ID: &str = "sub-r-reused";
type Actor = StoreActor<&'static MemoryBackend>;

fn order(modes: &[&str]) -> DeliveryOrder {
    serde_json::from_value(json!({"modes": modes})).unwrap()
}

fn occurrence(actor: &mut Actor, modes: &[&str], text: &str, marked: bool) -> [Record; 2] {
    occurrence_of(actor, ID, modes, text, marked)
}

fn occurrence_of(
    actor: &mut Actor,
    id: &str,
    modes: &[&str],
    text: &str,
    marked: bool,
) -> [Record; 2] {
    let request = untooled(text);
    let receipt = queue::Receipt {
        title: Some(text.into()),
        ..Default::default()
    };
    let mut send = queue::queued_send(
        id,
        id.strip_prefix("sub-r-"),
        &request,
        &receipt,
        queue::Queued::default(),
        None,
        &mut actor.parts,
    )
    .unwrap();
    send.refuse_spend_limit = marked.then_some(true);
    [
        Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: id.into(),
            order: serde_json::to_value(order(modes)).unwrap(),
            sent_by: None,
        }),
        Record::QueuedSend(send),
    ]
}

fn retraction(submission_id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: submission_id.into(),
        failure: None,
        ended: None,
    })
}

async fn retry(actor: &mut Actor, modes: &[&str], text: &str) -> SendOutcome {
    retry_with_mode(actor, modes, text, false).await
}

async fn retry_with_mode(
    actor: &mut Actor,
    modes: &[&str],
    text: &str,
    refuse: bool,
) -> SendOutcome {
    let mut request = untooled(text);
    request.refuse_spend_limit = refuse;
    let (reply, answer) = oneshot::channel();
    assert!(
        !actor
            .handle(LineageCmd::Send {
                send: crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: None,
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("r-reused".into())),
                    request: Box::new(request),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::SendId("reused".into()),
                    skip_materialization: false,
                    delivery: Delivery::Queue,
                    plan: None,
                    order: Some(Box::new(order(modes))),
                },
                reply,
            })
            .await
    );
    answer.await.unwrap()
}

#[tokio::test]
async fn current_queued_occurrence_reopens_marked_after_ordinary() {
    check_reopen(true).await;
}

#[tokio::test]
async fn current_queued_occurrence_reopens_ordinary_after_marked() {
    check_reopen(false).await;
}

async fn check_reopen(marked: bool) {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(tests::ADDR.into());
    let triple = tests::triple();
    let key = tests::deployment();
    let parts = SharedParts::new(Box::new(MemoryParts::default()));
    let provider = Arc::new(executor(vec![text_step("a1", "synthetic reply")], None));
    let make = |session| {
        StoreActor::new(
            tests::bind(),
            session,
            provider.clone(),
            Box::new(parts.clone()),
        )
    };
    let mut actor = make(
        Session::create(backend, addr.clone(), triple.clone(), &key, false)
            .await
            .unwrap(),
    );
    let (old, current): (&[_], &[_]) = if marked {
        (&["idle_start"], &["tool_result"])
    } else {
        (&["tool_result"], &["idle_start"])
    };
    let first = occurrence(&mut actor, old, "withdrawn input", !marked);
    actor.session.append(&first, true).await.unwrap();
    actor.session.append(&[retraction(ID)], true).await.unwrap();
    actor.session.seal(None, 42).await.unwrap();
    let second = occurrence(&mut actor, current, "surviving input", marked);
    actor.session.append(&second, true).await.unwrap();
    let wait = |waiting| {
        Record::SendWaiting(SendWaiting {
            submission_id: ID.into(),
            reason: SendWaitReason::SpendCheck,
            first_refused_ms: 43,
            waiting,
            at_ms: 43,
        })
    };
    if !marked {
        // Otherwise a successful retry can drain the queue before `actor.recover()` runs.
        actor.session.append(&[wait(true)], true).await.unwrap();
    }
    actor.session.close().await.unwrap();

    let mut actor = make(Session::load(backend, addr, &triple, &key).await.unwrap());
    let before = actor.session.position();
    let pending = &actor.session.operations().queue;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].refuse_spend_limit, marked.then_some(true));
    let send = actor.queued(ID).await.unwrap().unwrap();
    assert_eq!(send.refuse_spend_limit, marked.then_some(true));
    assert_eq!(
        queue::receipt_field(&send, "title"),
        Some(json!("surviving input"))
    );
    let first = actor.first_to_drain().await.unwrap();
    if marked {
        assert!(matches!(first, FirstToDrain::Empty));
    } else {
        assert!(matches!(first, FirstToDrain::Ready(id, _) if id == ID));
    }
    assert_eq!(
        crate::store_status::queued_send_fate(&actor.session, "r-reused")
            .await
            .unwrap(),
        Some(broca_core::delivery_order::QueuedSendFate::Pending)
    );
    let template =
        serde_json::from_value(json!({"id":"saved", "digest":"0".repeat(64), "slots":{}})).unwrap();
    let mut templated = untooled("");
    let run = RunId("r-reused".into());
    actor
        .ordered_template_input(
            &mut templated,
            &template,
            (Some(&run), &run),
            &SendKey::SendId("reused".into()),
            &mut Default::default(),
        )
        .await
        .unwrap();
    assert_eq!(templated.input, untooled("surviving input").input);
    is_pending(
        &retry_with_mode(&mut actor, current, "surviving input", marked).await,
        "reused",
    );
    assert_eq!(
        retry_with_mode(&mut actor, old, "withdrawn input", marked).await,
        SendOutcome::SendIdReuse {
            differing: "delivery"
        }
    );
    assert_eq!(
        retry_with_mode(&mut actor, current, "withdrawn input", marked).await,
        SendOutcome::SendIdReuse { differing: "input" }
    );
    assert_eq!(actor.session.position(), before);
    assert!(provider.provider.inner.calls().is_empty());
    if !marked {
        actor.session.append(&[wait(false)], true).await.unwrap();
        actor.recover().await;
        assert!(actor.run.is_some());
        actor.run_current_to_end().await;
        assert!(actor.session.operations().queue.is_empty());
        let calls = provider.provider.inner.calls();
        assert_eq!(calls.len(), 1);
        let sent: Vec<_> = calls[0]
            .prompt
            .iter()
            .filter(|message| message.role == Role::User)
            .flat_map(|message| &message.content)
            .filter_map(|block| match block {
                ContentBlock::Text { text } => Some(text.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(sent, ["surviving input"]);
    }
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn current_queued_occurrence_delivers_new_input_with_equal_pending_values() {
    for refusal_floor in [false, true] {
        check_equal_pending_values(refusal_floor).await;
    }
}

async fn check_equal_pending_values(refusal_floor: bool) {
    use crate::store_actor::ordered::ORDER_READS;

    let runner = Arc::new(executor(
        vec![
            text_step("a1", "first reply"),
            text_step("a2", "later reply"),
        ],
        None,
    ));
    let mut actor = actor_with_executor(runner.clone()).await;
    if refusal_floor {
        let marked = occurrence(&mut actor, &["tool_result"], "withdrawn marked input", true);
        actor.session.append(&marked, true).await.unwrap();
        actor.session.append(&[retraction(ID)], true).await.unwrap();
    }
    assert_eq!(actor.reads_refusal_mode(), refusal_floor);
    let old = occurrence(&mut actor, &["idle_start"], "first input", false);
    actor.session.append(&old, true).await.unwrap();
    let pending = actor.session.operations().queue[0].clone();
    let order_reads = || (!refusal_floor).then(|| ORDER_READS.with(|reads| reads.get()));
    let before = order_reads();
    assert!(
        matches!(actor.first_to_drain().await.unwrap(), FirstToDrain::Ready(id, _) if id == ID)
    );
    let reads_before = order_reads();
    assert_eq!(reads_before, before.map(|count| count + 1));
    actor
        .session
        .append(&[retraction("sub-absent")], true)
        .await
        .unwrap();
    assert!(
        matches!(actor.first_to_drain().await.unwrap(), FirstToDrain::Ready(id, _) if id == ID)
    );
    assert_eq!(order_reads(), reads_before);
    actor.session.seal(None, 42).await.unwrap();
    assert!(
        matches!(actor.first_to_drain().await.unwrap(), FirstToDrain::Ready(id, _) if id == ID)
    );
    assert_eq!(order_reads(), reads_before);

    actor.session.append(&[retraction(ID)], true).await.unwrap();
    // The legacy reader keeps the first recorded order for a reused ID. The refusal reader
    // checks the current original and uses its records instead of the legacy order cache.
    let modes: &[&str] = if refusal_floor {
        &["tool_result", "idle_start"]
    } else {
        &["idle_start"]
    };
    let current = occurrence(&mut actor, modes, "new input", false);
    actor.session.append(&current, true).await.unwrap();
    assert_eq!(actor.session.operations().queue[0], pending);
    assert!(
        matches!(actor.first_to_drain().await.unwrap(), FirstToDrain::Ready(id, _) if id == ID)
    );
    assert_eq!(order_reads(), reads_before);
    let actual = actor.queued_order(ID).await.unwrap().unwrap().order;
    assert_eq!(
        serde_json::to_value(actual).unwrap(),
        serde_json::to_value(order(modes)).unwrap()
    );
    if refusal_floor {
        is_pending(&retry(&mut actor, modes, "new input").await, "reused");
    }

    let later = occurrence_of(
        &mut actor,
        "sub-r-later",
        &["idle_start"],
        "later input",
        false,
    );
    actor.session.append(&later, true).await.unwrap();
    actor.recover().await;
    assert!(actor.run.is_some());
    actor.run_to_end().await;
    assert!(actor.session.operations().queue.is_empty());
    let records = actor.session.open_log_records().await.unwrap();
    let started: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::RunStart(start) => start.submission_id.as_deref(),
            _ => None,
        })
        .collect();
    assert_eq!(started, [ID, "sub-r-later"]);
    let calls = runner.provider.inner.calls();
    assert_eq!(calls.len(), 2);
    let first_input: Vec<_> = calls[0]
        .prompt
        .iter()
        .filter(|message| message.role == Role::User)
        .flat_map(|message| &message.content)
        .filter_map(|block| match block {
            ContentBlock::Text { text } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(first_input, ["new input"]);
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn current_queued_occurrence_prefers_the_first_of_equal_pending_duplicates() {
    let mut actor = empty_actor().await;
    let marked = occurrence(&mut actor, &["tool_result"], "withdrawn marked input", true);
    actor.session.append(&marked, true).await.unwrap();
    actor.session.append(&[retraction(ID)], true).await.unwrap();
    actor.session.seal(None, 42).await.unwrap();
    let current = occurrence(
        &mut actor,
        &["tool_result", "idle_start"],
        "new input",
        false,
    );
    actor.session.append(&current, true).await.unwrap();

    // Two ordinary sends can share the ID and the same folded fields, but carry different input.
    let later = occurrence(&mut actor, &["idle_start"], "later input", false);
    actor.session.append(&later, true).await.unwrap();
    assert_eq!(
        actor.session.operations().queue[0],
        actor.session.operations().queue[1]
    );
    let queued = actor.queued(ID).await.unwrap().unwrap();
    assert_eq!(
        queue::receipt_field(&queued, "title"),
        Some(json!("new input"))
    );
    actor.session.close().await.unwrap();
}

#[tokio::test]
async fn current_queued_occurrence_preserves_legacy_lookup_without_the_mode() {
    let mut actor = empty_actor().await;
    let old = occurrence(&mut actor, &["tool_result"], "withdrawn", false);
    actor.session.append(&old, true).await.unwrap();
    actor.session.append(&[retraction(ID)], true).await.unwrap();
    actor.session.seal(None, 42).await.unwrap();
    let next = occurrence(&mut actor, &["idle_start"], "waiting", false);
    actor.session.append(&next, true).await.unwrap();
    assert!(matches!(
        actor.first_to_drain().await.unwrap(),
        FirstToDrain::Empty
    ));
    let queued = actor.queued(ID).await.unwrap().unwrap();
    assert_eq!(
        queue::receipt_field(&queued, "title"),
        Some(json!("waiting"))
    );
    let [_, Record::QueuedSend(mut unrelated)] =
        occurrence(&mut actor, &["idle_start"], "another submission", true)
    else {
        unreachable!()
    };
    unrelated.submission_id = "sub-other".into();
    actor
        .session
        .append(
            &[Record::QueuedSend(unrelated), retraction("sub-other")],
            true,
        )
        .await
        .unwrap();
    assert!(actor
        .session
        .head()
        .features
        .iter()
        .any(|name| name == broca_records::floor::PREPAID_REFUSAL_FEATURE));
    assert!(!actor
        .session
        .head()
        .features
        .iter()
        .any(|name| name == broca_records::floor::SELECTED_TURN_FEATURE));
    assert!(matches!(
        actor.first_to_drain().await.unwrap(),
        FirstToDrain::Empty
    ));
    let queued = actor.queued(ID).await.unwrap().unwrap();
    assert_eq!(
        queue::receipt_field(&queued, "title"),
        Some(json!("waiting"))
    );
    actor.session.close().await.unwrap();
}

async fn empty_actor() -> Actor {
    actor_with_executor(Arc::new(executor(Vec::new(), None))).await
}

async fn actor_with_executor(executor: Arc<tests::LoopExecutor>) -> Actor {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let session = Session::create(
        backend,
        SessionAddr(tests::ADDR.into()),
        tests::triple(),
        &tests::deployment(),
        false,
    )
    .await
    .unwrap();
    StoreActor::new(
        tests::bind(),
        session,
        executor,
        Box::new(MemoryParts::default()),
    )
}
