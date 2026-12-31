//! An interrupt that ends a run paused for sign-in, keyed ordered sends after they left the
//! queue, a queued ordered send withdrawn, and a steer that leaves its model to the session under
//! a plan's model check, through the store actor, driven by the session the ordered sends use
//! ([`super::Pair`]). Each reply is pinned, and then what the session recorded.

use std::sync::Arc;

use broca_protocol::{Delivery, RunId, SubmissionId, SubmissionRequest};
use broca_records::record::SendEndReason;
use broca_session_store::keys::Cipher;
use serde_json::{json, Value};
use tokio::sync::oneshot;

use super::{
    core, from, marked, module, plan, prompts, reading, run_story, scoped, store, OpaqueJson, Pair,
    Record,
};
use crate::actor::{LineageCmd, SendKey, SendOutcome, SendPlan};
use crate::executor::RunKind;

cipher_tests!(
    an_interrupt_ends_a_sign_in_pause_and_runs_alike,
    an_interrupt_on_a_paused_run_says_whether_a_person_stopped_it,
    a_queued_ordered_send_is_retracted_alike,
    an_ended_or_delivered_ordered_sends_retry_is_answered_alike,
    a_steer_leaving_its_model_meets_the_plans_model_check_alike,
);

/// A run paused for sign-in owns the session, but an interrupt ends it: the interrupt is queued
/// and answered `pending`, the paused run ends `cancelled` without calling the model again, and
/// the interrupt's run answers on the next step of the script. The paused run's step announced a
/// message id it never placed, which the interrupt's message doesn't reuse, so message ids are set
/// aside.
async fn an_interrupt_ends_a_sign_in_pause_and_runs_alike(cipher: Cipher) {
    let pair = Pair::new(
        vec![store::auth_failure(), store::text_step("a2", "done")],
        false,
        cipher,
    )
    .await;
    pair.first("r1").await;
    pair.idle().await;
    let interrupt = pair
        .alike_as("i1", from(core(), "stop and do this"), Delivery::Interrupt)
        .await;
    assert!(
        matches!(interrupt, SendOutcome::Pending { .. }),
        "{interrupt:?}"
    );
    pair.idle().await;
    let (ledger, queue, _) = pair.assert_alike_ids(false).await;
    assert!(queue.is_empty(), "{queue:?}");
    assert_eq!(
        run_story(&ledger),
        ["start r1", "end cancelled", "start i1", "end completed"]
    );
}

/// A person's own message that interrupts a paused run is recorded as the person's stop, so what the
/// run left open is withdrawn as stopped by a person. A notice that interrupts it isn't.
async fn an_interrupt_on_a_paused_run_says_whether_a_person_stopped_it(cipher: Cipher) {
    let mut manifest = (*plan()).clone();
    manifest.plan = OpaqueJson::from_json_text(
        json!({"senders": [{"module": "gateway", "person": true, "interrupt": true}]}).to_string(),
    )
    .unwrap();
    let manifest = Arc::new(manifest);
    for person in [true, false] {
        let pair = Pair::new(
            vec![store::auth_failure(), store::text_step("a2", "done")],
            false,
            cipher,
        )
        .await;
        let first = pair
            .send("r1", scoped("first"), None, Some(manifest.clone()), None)
            .await;
        assert!(matches!(first, SendOutcome::Active { .. }), "{first:?}");
        pair.idle().await;
        let mut interrupt = from(module("gateway"), "stop and do this");
        if !person {
            interrupt = marked(interrupt, json!({"notice": true}));
        }
        let outcome = pair
            .send_as("i1", interrupt, Delivery::Interrupt, None, None, None)
            .await;
        assert!(
            matches!(outcome, SendOutcome::Pending { .. }),
            "{outcome:?}"
        );
        pair.idle().await;
        drop(pair.commands);
        let session = pair.served.await.unwrap();
        let records = session.open_log_records().await.unwrap();
        assert!(records.iter().any(|(_, record)| {
            matches!(record, Record::RunEnd(end) if end.run_id == "r1" && end.reason == broca_protocol::RunFinishReason::Cancelled)
        }));
        let reason = records.iter().find_map(|(_, record)| match record {
            Record::CancelRequest(cancel) if cancel.run_id == "r1" => cancel.reason.as_deref(),
            _ => None,
        });
        assert_eq!(reason, person.then_some("person_stopped"));
    }
}

/// Retracts the queued send `submission_id`, its reply pinned.
async fn retract_alike(pair: &Pair, submission_id: &str) -> crate::actor::RetractOutcome {
    let new = store::retract(&pair.commands, submission_id).await;
    broca_test_support::pin!(format!("the retractions of {submission_id} differ"), new);
    new
}

/// An ordered send waiting for a boundary of the running run is withdrawn before it is
/// delivered, and its retry is answered `retracted`; the run never delivers it. Alike.
async fn a_queued_ordered_send_is_retracted_alike(cipher: Cipher) {
    let pair = Pair::new(reading(), true, cipher).await;
    pair.first("r1").await;
    let order = json!({"modes": ["steer"]});
    let queued = pair
        .alike(
            "r-k1",
            from(core(), "also this"),
            Some(order.clone()),
            Some("k1"),
        )
        .await;
    assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    assert_eq!(
        retract_alike(&pair, "sub-r-k1").await,
        crate::actor::RetractOutcome::Retracted
    );
    let retry = pair
        .alike("r-k1", from(core(), "also this"), Some(order), Some("k1"))
        .await;
    assert_eq!(
        retry,
        SendOutcome::Retracted {
            submission_id: SubmissionId("sub-r-k1".into()),
        }
    );
    pair.release();
    pair.release();
    pair.idle().await;
    let (ledger, queue, _) = pair.assert_alike().await;
    assert!(queue.is_empty(), "{queue:?}");
    assert!(
        !ledger.iter().any(|entry| entry["delivered"] == "sub-r-k1"),
        "the retracted send was never delivered: {ledger:#?}"
    );
}

/// The retry of a keyed ordered send that a later one under the same dedupe key superseded is
/// answered with that ending; the retries of sends a running run delivered, one riding on a tool
/// result and one steered in, are answered from the run that took them, with a receipt naming the
/// message. Alike, but for the message id and call key a receipt names, which each session mints
/// from its own ids (see [`keyless`]).
async fn an_ended_or_delivered_ordered_sends_retry_is_answered_alike(cipher: Cipher) {
    let pair = Pair::new(reading(), true, cipher).await;
    pair.first("r1").await;
    let riding = json!({"modes": ["tool_result"], "dedupe_key": "d"});
    let steering = json!({"modes": ["steer"]});
    let sends: [(&str, &str, &Value); 3] = [
        ("k1", "note one", &riding),
        ("k2", "note two", &riding),
        ("k3", "also this", &steering),
    ];
    for (key, text, order) in sends {
        let queued = pair
            .alike(
                &format!("r-{key}"),
                from(core(), text),
                Some(order.clone()),
                Some(key),
            )
            .await;
        assert!(matches!(queued, SendOutcome::Pending { .. }), "{queued:?}");
    }
    let superseded = pair
        .alike(
            "r-k1",
            from(core(), "note one"),
            Some(riding.clone()),
            Some("k1"),
        )
        .await;
    assert!(
        matches!(superseded, SendOutcome::SendEnded { .. }),
        "{superseded:?}"
    );
    pair.release();
    pair.release();
    pair.idle().await;
    for (key, text, order) in sends {
        let new = pair
            .send(
                &format!("r-{key}"),
                from(core(), text),
                Some(order.clone()),
                None,
                Some(key),
            )
            .await;
        broca_test_support::pin!(format!("the retry of {key}"), keyless(new.clone()));
        assert!(
            !matches!(new, SendOutcome::Error(_) | SendOutcome::Pending { .. }),
            "{key}: {new:?}"
        );
    }
    pair.assert_alike().await;
}

#[tokio::test]
async fn an_ordered_tool_result_retry_rejects_changed_text_before_and_after_delivery() {
    let pair = Pair::new(reading(), true, Cipher::None).await;
    assert!(matches!(
        pair.send("r1", from(core(), "first"), None, Some(plan()), None)
            .await,
        SendOutcome::Active { .. }
    ));
    let retry = |text| {
        pair.send(
            "r-note",
            from(core(), text),
            Some(json!({"modes": ["tool_result"]})),
            None,
            Some("note"),
        )
    };
    let pending = retry("original note").await;
    assert!(
        matches!(pending, SendOutcome::Pending { .. }),
        "{pending:?}"
    );
    assert_eq!(retry("original note").await, pending);
    let reuse = SendOutcome::SendIdReuse { differing: "input" };
    assert_eq!(retry("changed note").await, reuse, "still queued");

    pair.release();
    // The second model call remains gated, so the recorded delivery belongs to an active run.
    broca_test_support::wait_until("the tool-result note is delivered", || async {
        match retry("original note").await {
            SendOutcome::Active {
                delivered: Some(_), ..
            } => Ok(()),
            outcome => Err(format!("{outcome:?}")),
        }
    })
    .await;
    let delivered = retry("changed note").await;
    pair.release();
    pair.idle().await;
    assert!(matches!(
        retry("original note").await,
        SendOutcome::Finished {
            delivered: Some(_),
            ..
        }
    ));
    let finished = retry("changed note").await;
    let sent = prompts(pair.store.provider.inner.calls());
    assert_eq!(sent.len(), 2);
    assert!(sent[1].iter().any(|text| text.contains("original note")));
    assert!(!sent
        .iter()
        .flatten()
        .any(|text| text.contains("changed note")));
    assert_eq!(
        [delivered, finished],
        [reuse.clone(), reuse],
        "delivered and finished retries"
    );
}

#[tokio::test]
async fn an_expired_ordered_send_only_replays_for_the_same_content() {
    let pair = Pair::new(reading(), true, Cipher::None).await;
    assert!(matches!(
        pair.send("r1", from(core(), "first"), None, Some(plan()), None)
            .await,
        SendOutcome::Active { .. }
    ));
    let send = |text, order| {
        pair.send(
            "r-note",
            from(core(), text),
            Some(order),
            None,
            Some("note"),
        )
    };
    let expired = send(
        "original note",
        json!({"modes": ["tool_result"], "expires_at_ms": 1}),
    )
    .await;
    assert!(matches!(
        expired,
        SendOutcome::SendEnded {
            reason: SendEndReason::Expired,
            ..
        }
    ));
    let retry_order = json!({"modes": ["tool_result"]});
    assert_eq!(send("original note", retry_order.clone()).await, expired);
    assert_eq!(
        send("changed note", retry_order).await,
        SendOutcome::SendIdReuse { differing: "input" }
    );
}

/// `outcome` with the message id its step receipt names and the call key its delivery names kept
/// only as whether they are there: each session mints them from its own ids, which differ run to
/// run.
fn keyless(outcome: SendOutcome) -> SendOutcome {
    let mut outcome = super::super::step_ref_minted(outcome);
    if let SendOutcome::Finished {
        delivered: Some(delivered),
        ..
    }
    | SendOutcome::Active {
        delivered: Some(delivered),
        ..
    }
    | SendOutcome::Paused {
        delivered: Some(delivered),
        ..
    } = &mut outcome
    {
        if let Some(key) = delivered.call_key.as_mut() {
            *key = "<call key>".into();
        }
    }
    outcome
}

/// A plan whose one system-text item asks for the model `id` of the stub provider.
fn checking(id: &str) -> Arc<broca_fetch_plan::Plan> {
    Arc::new(broca_fetch_plan::Plan {
        text: "{}".into(),
        identity: "plan-1".into(),
        tool_items: Vec::new(),
        routes: Default::default(),
        system_text_items: vec![broca_fetch_plan::plan::Item {
            provider: "persona".into(),
            preset: None,
            params: json!({"model": {"provider": "stub", "id": id}})
                .as_object()
                .cloned()
                .unwrap(),
            optional: false,
            output_refs: false,
            facts: None,
        }],
        compaction_item: None,
        user_grants: Vec::new(),
        step_items: Vec::new(),
        cache: None,
        composition: Default::default(),
        composition_digest: "composition".into(),
        composed: Default::default(),
        render_tags: false,
        senders: Vec::new(),
    })
}

/// A steer from the owner that leaves its model to the session, sent with the session's plan
/// checking the model `id`. Returns the reply.
async fn steer_checked(pair: &Pair, run_id: &str, text: &str, id: &str) -> SendOutcome {
    let mut request: SubmissionRequest = from(core(), text);
    request.inherit_frozen = [broca_protocol::request::InheritedParam::Model]
        .into_iter()
        .collect();
    let plan = || SendPlan {
        identity: "plan-1".into(),
        manifest: None,
        model_check: Some(checking(id)),
    };
    let (reply, answer) = oneshot::channel();
    pair.commands
        .send(LineageCmd::Send {
            send: crate::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId(run_id.into())),
                request: Box::new(request),
                kind: RunKind::FreshOrResume,
                key: SendKey::Minted,
                skip_materialization: false,
                delivery: Delivery::Steer,
                plan: Some(Box::new(plan())),
                order: None,
            },
            reply,
        })
        .unwrap();
    answer.await.unwrap()
}

/// A steer that leaves its model to the session joins the running run, whose model its plan's
/// model check is held to: a plan asking for another model refuses the steer by name, and one
/// asking for the run's model lets it join. Alike.
async fn a_steer_leaving_its_model_meets_the_plans_model_check_alike(cipher: Cipher) {
    let pair = Pair::new(reading(), true, cipher).await;
    pair.first("r1").await;
    let new = steer_checked(&pair, "s1", "use another", "another").await;
    broca_test_support::pin!("the refused steer's reply", new);
    assert!(
        matches!(
            new,
            SendOutcome::PlanRefused(broca_fetch_plan::Refusal::PlanModelMismatch { .. })
        ),
        "{new:?}"
    );
    let new = steer_checked(&pair, "s2", "also this", "m").await;
    broca_test_support::pin!("the admitted steer's reply", new);
    assert!(matches!(new, SendOutcome::Active { .. }), "{new:?}");
    pair.release();
    pair.release();
    pair.idle().await;
    pair.assert_alike().await;
}
