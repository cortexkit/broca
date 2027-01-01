use super::super::input_joins_run;
use crate::persistent_tests::{api_frozen, promoted_send, run_frozen, sleep_then_done, Ran};
use crate::run::OrderedSendsRead;
use crate::writer::Writer as _;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::record::{
    AccountQuestion, DeliveryOrdered, QueuedSpendRetry, Record, Retraction,
};
use serde_json::json;

const CANDIDATE: &str = "sub-candidate";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Original {
    Ordinary,
    Marked,
    Damaged,
    Missing,
}

fn send(id: &str, delivery: Option<&str>, marked: bool) -> Record {
    let Record::QueuedSend(mut send) = promoted_send(None, None).remove(0) else {
        unreachable!()
    };
    send.submission_id = id.into();
    send.delivery = delivery.map(str::to_owned);
    send.request = None;
    send.refuse_spend_limit = marked.then_some(true);
    Record::QueuedSend(send)
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

fn order(id: &str) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: id.into(),
        order: json!({"modes":["steer"]}),
        sent_by: None,
    })
}

async fn sleep_candidate(
    selected: bool,
    bound_follower: bool,
    interrupt: bool,
    original: Original,
) -> Ran {
    let mut ran = run_frozen(api_frozen(), sleep_then_done(1), Vec::new()).await;
    let mut records = vec![
        send("sub-names-mode", None, true),
        retract("sub-names-mode"),
    ];
    if selected {
        let Record::QueuedSend(mut selection) = send("sub-selection", Some("selected_turn"), false)
        else {
            unreachable!()
        };
        selection.send_id = Some("selection".into());
        selection.replaces_send_id = Some("previous".into());
        selection.request = Some(
            json!({"model":{"provider_module_id":"stub","model_id":"m"},"service_tier_level":null})
                .into(),
        );
        records.extend([Record::QueuedSend(selection), retract("sub-selection")]);
    }
    if !interrupt {
        records.push(order(CANDIDATE));
    }
    records.push(send(
        CANDIDATE,
        interrupt.then_some("interrupt"),
        original == Original::Marked,
    ));
    ran.session.append(&records, true).await.unwrap();
    let mut pending = ran.session.operations.queue[0].clone();
    match original {
        Original::Ordinary => {}
        Original::Marked => {
            ran.session.operations.queue[0].refuse_spend_limit = None;
            ran.session.operations.marked_send_count = 0;
        }
        Original::Missing => {
            ran.session
                .append(&[retract(CANDIDATE)], true)
                .await
                .unwrap();
            pending.refuse_spend_limit = None;
            ran.session.operations.queue.push(pending);
        }
        Original::Damaged => {
            let change = ran.session.seal(None, 1).await.unwrap().change;
            let object = format!("{}/l", broca_session_store::codec::hex(&change.0));
            ran.backend.set_object(
                ran.session.address(),
                &object,
                b"damaged ledger segment".to_vec(),
            );
        }
    }
    if bound_follower {
        let id = "sub-fixture-run";
        let question = include_str!("../../../../../broca-session-store/src/record/account_question/account_question.golden.json");
        let question = AccountQuestion::read(Raw::Len(question.trim_end().as_bytes())).unwrap();
        let retry =
            QueuedSpendRetry::new(id.into(), question, "saved choice".into(), 1, 10, 5).unwrap();
        ran.session
            .append(
                &[send(id, None, false), Record::QueuedSpendRetry(retry)],
                true,
            )
            .await
            .unwrap();
    }
    assert!(ran.session.names_refusal_mode());
    assert_eq!(ran.session.names_selected_turn(), selected);
    assert_eq!(ran.session.operations.marked_send_count, 0);
    assert_eq!(ran.session.operations.queue[0].submission_id, CANDIDATE);
    assert_eq!(ran.session.operations.has_spend_retries(), bound_follower);
    ran
}

async fn assert_signal(ran: &mut Ran, wakes: bool) {
    let before = ran.session.position();
    let pending = ran.session.operations.queue.clone();
    let mut read = OrderedSendsRead::for_run(&ran.admission);
    let found = input_joins_run(&mut ran.session, &mut read, 2, |_, _| false)
        .await
        .unwrap();
    assert_eq!(found, wakes);
    assert_eq!(
        ran.session.position(),
        before,
        "a signal check must not write an end or a delivery"
    );
    assert_eq!(ran.session.operations.queue, pending);
}

#[tokio::test]
async fn refusal_order_sleep_wakes_for_readable_originals_including_refusal_mode() {
    for selected in [false, true] {
        for bound in [false, true] {
            for interrupt in [false, true] {
                for original in [
                    Original::Ordinary,
                    Original::Marked,
                    Original::Damaged,
                    Original::Missing,
                ] {
                    let mut ran = sleep_candidate(selected, bound, interrupt, original).await;
                    assert_signal(
                        &mut ran,
                        matches!(original, Original::Ordinary | Original::Marked),
                    )
                    .await;
                }
            }
        }
    }
}

#[tokio::test]
async fn refusal_order_sleep_checks_a_steer_after_an_unreadable_join() {
    let mut ran = sleep_candidate(false, false, false, Original::Damaged).await;
    assert_signal(&mut ran, false).await;
    let other = "sub-ordinary-steer";
    ran.session
        .append(&[order(other), send(other, None, false)], true)
        .await
        .unwrap();
    assert_signal(&mut ran, true).await;
}
