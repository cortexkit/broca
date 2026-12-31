use broca_session_store::idindex::IdKind;

use super::*;

#[tokio::test]
async fn refused_predecessor_is_fresh_before_and_after_sealing_in_both_stores() {
    for cipher in Cipher::ALL {
        let fixture = Fixture::new(cipher);
        let mut actor = fixture.create().await;
        let mut runs = runs();
        first_plan(&mut actor, &mut runs).await;
        finish(&mut actor, &mut runs, "first").await;
        let sender = principal(OWNER);
        let request = request();
        refuse_before_delivery(&mut actor, "sub-other-prior", principal(OTHER)).await;
        assert_unproven(fixture.decide(&actor, &request, &sender).await, OLD);
        refuse_before_delivery(&mut actor, "sub-own-prior", sender.clone()).await;
        assert_fresh(fixture.decide(&actor, &request, &sender).await, &request);

        seal(&mut actor).await;
        actor = fixture.reopen(actor).await;
        assert!(actor.session.head().id_index.is_some());
        assert!(actor
            .session
            .open_log_records()
            .await
            .unwrap()
            .iter()
            .all(|(_, record)| !matches!(record, Record::QueuedSend(_) | Record::Retraction(_))));
        assert_fresh(fixture.decide(&actor, &request, &sender).await, &request);
        let explicit = request_with(|params| params["service_tier"] = "standard".into());
        assert!(actor.check_selected_turn_choice(explicit.model()).unwrap());
        assert_fresh(fixture.decide(&actor, &explicit, &sender).await, &explicit);
    }
}

#[tokio::test]
async fn a_fresh_key_does_not_replace_self_pending_steered_started_or_other_senders() {
    enum Predecessor {
        SelfId,
        Pending,
        Steered,
        DeliveredThenFailed,
        Unrelated,
        PreviousName,
    }

    use Predecessor::*;
    for kind in [
        SelfId,
        Pending,
        Steered,
        DeliveredThenFailed,
        Unrelated,
        PreviousName,
    ] {
        let fixture = Fixture::new(Cipher::XChaCha20Poly1305);
        let mut actor = fixture.create().await;
        let sender = principal(OWNER);
        let mut runs = runs();
        first_plan(&mut actor, &mut runs).await;
        if matches!(kind, Steered) {
            steer(&mut actor, &mut runs, "first", OLD, Some(sender.clone())).await;
        }
        finish(&mut actor, &mut runs, "first").await;
        refresh(&mut actor, 1, senders_with_succession(), Some(choice())).await;

        let request = match kind {
            SelfId => request_with(|p| p["replaces"]["send_id"] = NEW.into()),
            Pending | DeliveredThenFailed => {
                queue_send(&mut actor, "sub-prior", OLD, Some(sender.clone()), None).await;
                if matches!(kind, DeliveredThenFailed) {
                    begin(&mut actor, &mut runs, "prior", |_, start| {
                        start.submission_id = Some("sub-prior".into());
                        start.send_id = Some(OLD.into());
                        start.principal = Some(json!(sender));
                    })
                    .await;
                    end_in_error(&mut actor, "prior").await;
                }
                request()
            }
            Steered => request(),
            Unrelated | PreviousName => {
                let name = if matches!(kind, PreviousName) {
                    PREVIOUS
                } else {
                    OTHER
                };
                refuse_before_delivery(&mut actor, "sub-prior", principal(name)).await;
                request()
            }
        };
        actor = fixture.reopen(actor).await;
        assert!(actor.check_selected_turn_choice(request.model()).unwrap());
        assert_unproven(
            fixture.decide(&actor, &request, &sender).await,
            &request.replaces().send_id,
        );
        if matches!(kind, PreviousName) {
            let changed = request_with(|p| p["model"]["model"] = "not-current".into());
            assert!(!actor.check_selected_turn_choice(changed.model()).unwrap());
            assert_unproven(fixture.decide(&actor, &changed, &sender).await, OLD);
        }
    }
}

#[tokio::test]
async fn fresh_reads_the_original_then_the_choice_and_keeps_each_read_fault_typed() {
    let fixture = Fixture::new(Cipher::None);
    let mut actor = fixture.create().await;
    let sender = principal(OWNER);
    let request = request();
    refuse_before_delivery(&mut actor, "sub-prior", sender.clone()).await;
    assert_refusal(
        fixture.decide(&actor, &request, &sender).await,
        Refusal::SelectionChanged,
    );
    let original = seal(&mut actor).await;
    let mut runs = runs();
    let first = first_plan(&mut actor, &mut runs).await;
    // The accepted sender manifest is readable and distinct from the first plan that still
    // supplies the model choice. This lets either read fail without failing the other.
    refresh(&mut actor, 1, senders_with_succession(), None).await;
    actor = fixture.reopen(actor).await;
    let original_reads = fixture.io.fail_reads_of(original);
    let choice_reads = fixture.io.fail_reads_of(fixture.setup_key().name(&first));

    let result = fixture.decide(&actor, &request, &sender).await;
    assert!(
        matches!(result, Decision::ReadFault(ReadFault::Status(_))),
        "{result:?}"
    );
    assert!(original_reads.load(Relaxed) > 0);
    assert_eq!(choice_reads.load(Relaxed), 0);

    let unknown = request_with(|p| p["replaces"]["send_id"] = "not-proved".into());
    assert_unproven(
        fixture.decide(&actor, &unknown, &sender).await,
        "not-proved",
    );
    assert_eq!(
        choice_reads.load(Relaxed),
        0,
        "an unproved predecessor must skip the choice read"
    );

    fixture.io.clear_faults();
    let choice_reads = fixture.io.fail_reads_of(fixture.setup_key().name(&first));
    let result = fixture.decide(&actor, &request, &sender).await;
    assert!(
        matches!(&result, Decision::ReadFault(ReadFault::Selection(reason)) if reason.contains("fixture object")),
        "{result:?}"
    );
    assert!(choice_reads.load(Relaxed) > 0);
    fixture.io.clear_faults();
    assert_fresh(fixture.decide(&actor, &request, &sender).await, &request);
}

#[tokio::test]
async fn accepted_refresh_changes_admission_and_rechecks_the_reopened_queued_choice() {
    for cipher in Cipher::ALL {
        let fixture = Fixture::new(cipher);
        let mut actor = fixture.create().await;
        let sender = principal(OWNER);
        let mut runs = runs();
        first_plan(&mut actor, &mut runs).await;
        refuse_before_delivery(&mut actor, "sub-prior", sender.clone()).await;

        let new_model = json!({
            "provider": "fake", "model": "new-choice", "variant": "synthetic-variant",
            "service_tier": "standard",
        });
        refresh(&mut actor, 1, json!([]), Some(new_model.clone())).await;
        let old = request();
        let new = request_with(|p| {
            p["model"] = new_model.clone();
            p["model"].as_object_mut().unwrap().remove("service_tier");
            p["service_tier"] = "standard".into();
        });
        assert_eq!(
            actor
                .session
                .operations()
                .plan
                .as_ref()
                .unwrap()
                .applied_generation,
            0
        );
        assert!(actor.session.operations().run.is_some());
        assert_fresh(fixture.decide(&actor, &new, &sender).await, &new);
        assert_refusal(
            fixture.decide(&actor, &old, &sender).await,
            Refusal::SelectionChanged,
        );

        let digest = selected_turn_identity_digest(&new);
        queue_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(sender.clone()),
            Some((&new, Some(digest.as_str()))),
        )
        .await;
        actor = fixture.reopen(actor).await;
        let model = queued_model(&actor).await;
        assert_eq!(&model, new.model());
        assert!(actor.check_selected_turn_choice(&model).unwrap());

        let mut later = new_model;
        later["variant"] = "later-variant".into();
        refresh(&mut actor, 2, json!([]), Some(later)).await;
        actor = fixture.reopen(actor).await;
        assert_eq!(
            actor
                .session
                .operations()
                .plan
                .as_ref()
                .unwrap()
                .applied_generation,
            0
        );
        let reopened_model = queued_model(&actor).await;
        assert_eq!(reopened_model, model);
        assert!(!actor.check_selected_turn_choice(&reopened_model).unwrap());
    }
}

async fn queued_model(actor: &Actor) -> PlanModel {
    let stored = actor
        .session
        .find_id(IdKind::SubmissionId, SELECTED)
        .await
        .unwrap();
    let [(_, Record::QueuedSend(send))] = &stored[..] else {
        panic!("expected one reopened queued record, got {stored:?}");
    };
    assert!(send.is_selected_turn());
    let rest = send.request.as_ref().unwrap().parse();
    assert!(queue::has_frozen_tier(send));
    serde_json::from_value(json!({
        "provider": rest["model"]["provider_module_id"],
        "model": rest["model"]["model_id"],
        "variant": rest["variant"],
        "service_tier": queue::service_tier_level(send).unwrap(),
    }))
    .unwrap()
}

fn assert_unproven(decision: Decision, old: &str) {
    assert_refusal(
        decision,
        Refusal::ReplacedSendUnproven {
            send_id: old.into(),
        },
    );
}
