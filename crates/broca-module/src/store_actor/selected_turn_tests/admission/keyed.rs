use broca_protocol::{Delivery, RunId, SubmissionId};
use broca_session_store::idindex::IdKind;

use super::*;
use crate::actor::{LineageCmd, SendKey};
use crate::executor::RunKind;

#[tokio::test]
async fn exact_key_reads_its_current_waiting_started_and_ended_receipts_after_reopen() {
    for cipher in Cipher::ALL {
        let fixture = Fixture::new(cipher);
        let mut actor = fixture.create().await;
        let mut runs = runs();
        first_plan(&mut actor, &mut runs).await;
        finish(&mut actor, &mut runs, "first").await;

        let request = request();
        let sender = principal(OWNER);
        queue_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(sender.clone()),
            Some((&request, Some(GOLDEN))),
        )
        .await;
        seal(&mut actor).await;
        actor = fixture.reopen(actor).await;
        assert_pending(fixture.decide(&actor, &request, &sender).await, SELECTED);

        let mut changed = choice();
        changed["model"] = "different-today".into();
        refresh(&mut actor, 1, json!([]), Some(changed)).await;
        actor = fixture.reopen(actor).await;
        assert!(!actor.check_selected_turn_choice(request.model()).unwrap());
        assert_pending(fixture.decide(&actor, &request, &sender).await, SELECTED);

        begin(&mut actor, &mut runs, "selected", |_, start| {
            start.submission_id = Some(SELECTED.into());
            start.send_id = Some(NEW.into());
            start.model = ModelHandle::new("fake", "fake");
            start.principal = Some(json!(sender));
        })
        .await;
        actor = fixture.reopen(actor).await;
        let run_id = RunId("selected".into());
        let delivered = Some(crate::store_actor::turn_receipt(&run_id));
        assert_repeat(
            fixture.decide(&actor, &request, &sender).await,
            SendOutcome::Active {
                run_id: run_id.clone(),
                delivered: delivered.clone(),
            },
        );

        let reason = match cipher {
            Cipher::None => {
                finish(&mut actor, &mut runs, "selected").await;
                RunFinishReason::Completed
            }
            Cipher::XChaCha20Poly1305 => {
                end_in_error(&mut actor, "selected").await;
                RunFinishReason::Error
            }
        };
        seal(&mut actor).await;
        actor = fixture.reopen(actor).await;
        assert_repeat(
            fixture.decide(&actor, &request, &sender).await,
            SendOutcome::Finished {
                run_id,
                reason,
                delivered,
            },
        );
    }
}

#[tokio::test]
async fn ordinary_and_steered_keys_conflict_alone_and_beside_a_selected_use() {
    for use_steer in [false, true] {
        let fixture = Fixture::new(Cipher::None);
        let mut actor = fixture.create().await;
        let sender = principal(OWNER);
        let request = request();
        if use_steer {
            let mut runs = runs();
            first_plan(&mut actor, &mut runs).await;
            // Without sent_by a legacy steer does not establish a different sender's namespace.
            steer(&mut actor, &mut runs, "first", NEW, None).await;
        } else {
            queue_send(&mut actor, "sub-ordinary", NEW, Some(sender.clone()), None).await;
        }
        actor = fixture.reopen(actor).await;
        assert_reuse(
            fixture.decide(&actor, &request, &sender).await,
            Reuse::Delivery,
        );

        queue_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(sender.clone()),
            Some((&request, Some(GOLDEN))),
        )
        .await;
        actor = fixture.reopen(actor).await;
        assert_reuse(
            fixture.decide(&actor, &request, &sender).await,
            Reuse::Delivery,
        );
    }
}

#[tokio::test]
async fn ordinary_retry_refuses_a_held_selected_send_without_its_digest() {
    let fixture = Fixture::new(Cipher::None);
    let mut actor = fixture.create().await;
    let sender = principal(OWNER);
    let request = request();
    let mut runs = runs();
    first_plan(&mut actor, &mut runs).await;
    finish(&mut actor, &mut runs, "first").await;
    refresh(
        &mut actor,
        1,
        json!([{"module": OWNER, "idle_start": true}]),
        Some(choice()),
    )
    .await;
    queue_send(
        &mut actor,
        SELECTED,
        NEW,
        Some(sender.clone()),
        Some((&request, None)),
    )
    .await;
    let queued_segment = seal(&mut actor).await;
    actor = fixture.reopen(actor).await;
    assert_contradictory(fixture.decide(&actor, &request, &sender).await);
    let bytes = stored_bytes(&fixture.root);
    assert_eq!(
        ordinary_retry(&mut actor, &sender).await,
        SendOutcome::SendIdReuse {
            differing: "delivery"
        }
    );

    // A named sender's ordinary request resolves ownership from the records before it reaches
    // the held-queue guard. Probe the guard after that resolution: it must refuse from the
    // marker without reading the record that would contain the digest.
    let reads = fixture.io.fail_reads_of(queued_segment);
    let control = actor.session.find_id(IdKind::SubmissionId, SELECTED).await;
    assert!(
        control.is_err(),
        "queued segment fault was not reached: {control:?}"
    );
    let count = reads.load(Relaxed);
    assert_eq!(
        actor.held_queued_repeat(&RunId("selected".into())).await,
        Some(SendOutcome::SendIdReuse {
            differing: "delivery"
        })
    );
    assert_eq!(reads.load(Relaxed), count);
    assert_eq!(stored_bytes(&fixture.root), bytes);
}

async fn ordinary_retry(actor: &mut Actor, sender: &BindPrincipal) -> SendOutcome {
    use tokio::sync::oneshot;

    let mut request = untooled(PROMPT);
    request.principal = Some(sender.clone());
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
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
                        run_id: None,
                        request: Box::new(request),
                        kind: RunKind::FreshOrResume,
                        key: SendKey::SendId(NEW.into()),
                        skip_materialization: false,
                        delivery: Delivery::Queue,
                        plan: None,
                        order: None,
                    },
                    reply,
                })
                .await
        );
        answer.await.unwrap()
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn invalid_digests_unresolved_senders_and_unbacked_markers_never_establish_a_use() {
    let request = request();
    let sender = principal(OWNER);
    let wrong_version = GOLDEN.replacen(".v1:", ".v2:", 1);
    let wrong_prefix = GOLDEN.replacen("broca.", "other.", 1);
    for (recorded_sender, digest) in [
        (None, Some(GOLDEN)),
        (Some(sender.clone()), None),
        (Some(sender.clone()), Some(wrong_prefix.as_str())),
        (Some(sender.clone()), Some(wrong_version.as_str())),
        (Some(sender.clone()), Some(&GOLDEN[..GOLDEN.len() - 1])),
    ] {
        let fixture = Fixture::new(Cipher::XChaCha20Poly1305);
        let mut actor = fixture.create().await;
        queue_send(
            &mut actor,
            SELECTED,
            NEW,
            recorded_sender,
            Some((&request, digest)),
        )
        .await;
        actor = fixture.reopen(actor).await;
        assert_contradictory(fixture.decide(&actor, &request, &sender).await);
    }

    let fixture = Fixture::new(Cipher::None);
    let mut actor = fixture.create().await;
    let placeholder = request_with(|p| p["send_id"] = "placeholder-key".into());
    queue_send(
        &mut actor,
        "sub-placeholder",
        placeholder.send_id(),
        Some(sender.clone()),
        Some((&placeholder, Some(GOLDEN))),
    )
    .await;
    // Persist a queue marker for which neither the send-id index nor the submission index has a
    // record. The marker must prevent freshness, but by itself cannot supply a receipt.
    let pending = &mut actor.session.operations.queue[0];
    pending.submission_id = "sub-absent".into();
    pending.send_id = Some(NEW.into());
    seal(&mut actor).await;
    actor = fixture.reopen(actor).await;
    assert_eq!(
        actor.session.operations().queue[0].selected_turn,
        Some(true)
    );
    assert_eq!(
        actor.session.operations().queue[0].submission_id,
        "sub-absent"
    );
    assert!(actor
        .session
        .find_id(IdKind::SubmissionId, "sub-absent")
        .await
        .unwrap()
        .is_empty());
    assert_contradictory(fixture.decide(&actor, &request, &sender).await);
}

#[tokio::test]
async fn an_unrelated_namespace_never_supplies_a_receipt_or_blocks_freshness() {
    for selected in [false, true] {
        let fixture = Fixture::new(Cipher::XChaCha20Poly1305);
        let mut actor = fixture.create().await;
        let mut runs = runs();
        first_plan(&mut actor, &mut runs).await;
        finish(&mut actor, &mut runs, "first").await;
        let sender = principal(OWNER);
        let request = request();
        refuse_before_delivery(&mut actor, "sub-prior", sender.clone()).await;
        queue_send(
            &mut actor,
            "sub-unrelated",
            NEW,
            Some(principal(OTHER)),
            selected.then_some((&request, Some(GOLDEN))),
        )
        .await;
        actor = fixture.reopen(actor).await;
        assert_fresh(fixture.decide(&actor, &request, &sender).await, &request);
        queue_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(sender.clone()),
            Some((&request, Some(GOLDEN))),
        )
        .await;
        actor = fixture.reopen(actor).await;
        assert_pending(fixture.decide(&actor, &request, &sender).await, SELECTED);
    }
}

#[tokio::test]
async fn either_namespace_short_circuits_repeats_reuse_and_ambiguity_before_proof_or_choice() {
    for namespace in [OWNER, PREVIOUS] {
        let fixture = Fixture::new(Cipher::XChaCha20Poly1305);
        let mut actor = fixture.create().await;
        let sender = principal(OWNER);
        let request = request();
        refuse_before_delivery(&mut actor, "sub-prior", sender.clone()).await;
        let old_segment = seal(&mut actor).await;
        let mut runs = runs();
        let first = first_plan(&mut actor, &mut runs).await;
        refresh(&mut actor, 1, senders_with_succession(), None).await;
        queue_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(principal(namespace)),
            Some((&request, Some(GOLDEN))),
        )
        .await;
        actor = fixture.reopen(actor).await;

        let original = fixture.io.fail_reads_of(old_segment);
        let choice_part = fixture.setup_key().name(&first);
        let model = fixture.io.fail_reads_of(choice_part.clone());
        assert_pending(fixture.decide(&actor, &request, &sender).await, SELECTED);
        let changed = request_with(|p| p["prompt"] = "different payload".into());
        assert_reuse(
            fixture.decide(&actor, &changed, &sender).await,
            Reuse::RequestDiffers,
        );
        let changed = request_with(|p| p["replaces"]["send_id"] = "different-predecessor".into());
        assert_reuse(
            fixture.decide(&actor, &changed, &sender).await,
            Reuse::Predecessor,
        );
        queue_send(
            &mut actor,
            "sub-duplicate",
            NEW,
            Some(principal(namespace)),
            Some((&request, Some(GOLDEN))),
        )
        .await;
        actor = fixture.reopen(actor).await;
        assert_contradictory(fixture.decide(&actor, &request, &sender).await);
        assert_eq!(
            original.load(Relaxed),
            0,
            "{namespace}: read the predecessor"
        );
        assert_eq!(model.load(Relaxed), 0, "{namespace}: read the choice");

        // A fresh key reaches these same boundaries. The sender relation stays readable even
        // with both faults armed because it belongs to the accepted refresh, not the first plan.
        let fresh = request_with(|p| p["send_id"] = "unused-fresh-key".into());
        let fault = fixture.decide(&actor, &fresh, &sender).await;
        assert!(
            matches!(fault, Decision::ReadFault(ReadFault::Status(_))),
            "{fault:?}"
        );
        assert!(original.load(Relaxed) > 0);
        assert_eq!(model.load(Relaxed), 0);
        fixture.io.clear_faults();
        let model = fixture.io.fail_reads_of(choice_part);
        let fault = fixture.decide(&actor, &fresh, &sender).await;
        assert!(
            matches!(fault, Decision::ReadFault(ReadFault::Selection(_))),
            "{fault:?}"
        );
        assert!(model.load(Relaxed) > 0);
    }
}

#[tokio::test]
async fn only_the_current_one_hop_namespace_can_preempt_this_senders_receipt() {
    let fixture = Fixture::new(Cipher::None);
    let mut actor = fixture.create().await;
    let mut runs = runs();
    first_plan(&mut actor, &mut runs).await;
    finish(&mut actor, &mut runs, "first").await;
    refresh(&mut actor, 1, senders_with_succession(), Some(choice())).await;
    let sender = principal(OWNER);
    let request = request();
    queue_send(
        &mut actor,
        "sub-two-back",
        NEW,
        Some(principal("synthetic-two-back")),
        None,
    )
    .await;
    queue_send(
        &mut actor,
        SELECTED,
        NEW,
        Some(sender.clone()),
        Some((&request, Some(GOLDEN))),
    )
    .await;
    actor = fixture.reopen(actor).await;
    assert_pending(fixture.decide(&actor, &request, &sender).await, SELECTED);

    let changed = request_with(|p| p["prompt"] = "previous sender's payload".into());
    let digest = selected_turn_identity_digest(&changed);
    queue_send(
        &mut actor,
        "sub-previous",
        NEW,
        Some(principal(PREVIOUS)),
        Some((&changed, Some(digest.as_str()))),
    )
    .await;
    actor = fixture.reopen(actor).await;
    // The sender relation remains readable when the accepted model is invalid. Neither locating
    // the previous sender nor answering its retry should validate the model choice.
    actor.session.operations.plan.as_mut().unwrap().selection = Some(json!(7));
    assert!(matches!(
        actor.check_selected_turn_choice(request.model()),
        Err(ReadFault::Selection(_))
    ));
    assert_pending(
        fixture.decide(&actor, &changed, &sender).await,
        "sub-previous",
    );
    assert_reuse(
        fixture.decide(&actor, &request, &sender).await,
        Reuse::RequestDiffers,
    );

    refresh(
        &mut actor,
        2,
        json!([{"module": OWNER, "idle_start": true}]),
        Some(choice()),
    )
    .await;
    actor = fixture.reopen(actor).await;
    assert_pending(fixture.decide(&actor, &request, &sender).await, SELECTED);
}

#[tokio::test]
async fn two_exact_previous_uses_are_ambiguous_even_with_this_senders_exact_match() {
    let fixture = Fixture::new(Cipher::None);
    let mut actor = fixture.create().await;
    let mut runs = runs();
    first_plan(&mut actor, &mut runs).await;
    finish(&mut actor, &mut runs, "first").await;
    refresh(&mut actor, 1, senders_with_succession(), Some(choice())).await;
    let request = request();
    for (submission, name) in [
        (SELECTED, OWNER),
        ("sub-previous", PREVIOUS),
        ("sub-duplicate", PREVIOUS),
    ] {
        queue_send(
            &mut actor,
            submission,
            NEW,
            Some(principal(name)),
            Some((&request, Some(GOLDEN))),
        )
        .await;
    }
    actor = fixture.reopen(actor).await;
    assert_contradictory(fixture.decide(&actor, &request, &principal(OWNER)).await);
}

#[tokio::test]
async fn an_unreadable_previous_use_does_not_fall_through_to_this_senders_exact_match() {
    let fixture = Fixture::new(Cipher::XChaCha20Poly1305);
    let mut actor = fixture.create().await;
    let sender = principal(OWNER);
    let request = request();
    queue_send(
        &mut actor,
        "sub-previous",
        NEW,
        Some(principal(PREVIOUS)),
        Some((&request, Some(GOLDEN))),
    )
    .await;
    let previous_segment = seal(&mut actor).await;
    let mut runs = runs();
    first_plan(&mut actor, &mut runs).await;
    refresh(&mut actor, 1, senders_with_succession(), Some(choice())).await;
    queue_send(
        &mut actor,
        SELECTED,
        NEW,
        Some(sender.clone()),
        Some((&request, Some(GOLDEN))),
    )
    .await;
    actor = fixture.reopen(actor).await;
    let reads = fixture.io.fail_reads_of(previous_segment);
    assert!(!actor
        .session
        .find_id(IdKind::SubmissionId, SELECTED)
        .await
        .unwrap()
        .is_empty());
    assert_eq!(
        reads.load(Relaxed),
        0,
        "the own submission must be independently readable"
    );
    let fault = fixture.decide(&actor, &request, &sender).await;
    assert!(
        matches!(fault, Decision::ReadFault(ReadFault::Status(_))),
        "{fault:?}"
    );
    assert!(reads.load(Relaxed) > 0);
    fixture.io.clear_faults();
    assert_pending(
        fixture.decide(&actor, &request, &sender).await,
        "sub-previous",
    );
}

fn assert_repeat(decision: Decision, expected: SendOutcome) {
    match decision {
        Decision::Repeat(actual) => assert_eq!(actual, expected),
        other => panic!("expected Repeat with {expected:?}; got {other:?}"),
    }
}

fn assert_pending(decision: Decision, submission: &str) {
    assert_repeat(
        decision,
        SendOutcome::Pending {
            submission_id: SubmissionId(submission.into()),
            send_awaits: None,
        },
    );
}

fn assert_reuse(decision: Decision, reason: Reuse) {
    assert_refusal(decision, Refusal::SendIdReuse(reason));
}

fn assert_contradictory(decision: Decision) {
    assert!(
        matches!(decision, Decision::ContradictoryEvidence),
        "{decision:?}"
    );
}
