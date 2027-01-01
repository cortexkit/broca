use super::*;
use crate::codec::routing_admission_tests::golden_bytes;
use crate::keys::DeploymentKey;
use crate::record::{
    AuthRefrozen, CompactionEnrolled, EnrolledEntries, PartKind, PartRef, Pause, RoutingAdmission,
    RunEnd, RunStart,
};
use crate::setup::SetupStore;
use broca_protocol::RunFinishReason;
use broca_records::floor::ROUTING_ADMISSION_FEATURE;

mod comparison;
mod later;

const GUESS: &str = "fixture-run:ffffffffffffffff";

cipher_tests!(
    queued_start_accepts_a_saved_replacement,
    queued_start_keeps_model_choice_and_spending_question_across_seal,
    queued_start_keeps_the_replacement_bound_to_a_spending_retry,
    queued_start_refuses_mismatched_pauses_and_starts,
    queued_start_cannot_cross_work_or_queue_transitions,
    queued_start_requires_unambiguous_preexisting_authority,
    queued_start_ungranted_replacements_must_end_before_model_work,
    queued_start_seal_checks_only_its_carry,
    queued_start_requires_its_frozen_render,
);

fn question(id: &str) -> JsonValue {
    let mut value = question_json(id);
    value["admission"]["params"]
        .as_object_mut()
        .unwrap()
        .remove("card");
    value["admission"]["params"]["service_tier"] = json!("fast");
    value
}

fn evidence(pause: &mut Pause, admission: &JsonValue) {
    pause.routing_admission = Some(Box::new(
        RoutingAdmission::read(Raw::Len(admission.to_string().as_bytes())).unwrap(),
    ));
}

fn pause(id: &str, question: &JsonValue) -> Pause {
    let Record::Pause(mut pause) = Record::decode(77, &golden_bytes()).unwrap() else {
        unreachable!()
    };
    pause.run_id = RUN.into();
    pause.spend_limit.as_mut().unwrap().request_id = id.into();
    evidence(&mut pause, &question["admission"]);
    pause
}

fn start(question: &JsonValue, render: &PartRef, marker: Option<&str>) -> Box<RunStart> {
    let Record::RunStart(mut start) = run_start(RUN) else {
        unreachable!()
    };
    start.submission_id = Some(SUBMISSION.into());
    start.send_id = Some("send-fixture".into());
    start.setup = vec![render.clone()];
    start.model.model_id = question["model"].as_str().unwrap().into();
    start.principal = Some(json!({"kind":"direct"}));
    start.scope = question.get("scope").cloned();
    start.route_decision_id = question["admission"]["params"]["decision_id"]
        .as_str()
        .map(str::to_owned);
    // Not the frozen tier; a start's convenience member cannot prove the request's tier.
    start.service_tier = Some("standard".into());
    start.run_choices = Some(json!({"config":{"served_provider":question["provider"]}}));
    if let Some(marker) = marker {
        start.run_choices.as_mut().unwrap()["record"] = json!({"queued_placement_id":marker});
    }
    start
}

fn end(reason: RunFinishReason) -> Record {
    Record::RunEnd(RunEnd {
        run_id: RUN.into(),
        reason,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

async fn setup(
    store: &LocalBackend,
    key: &DeploymentKey,
    cipher: Cipher,
    value: &JsonValue,
) -> PartRef {
    let key = key.setup_key_for(cipher).unwrap();
    SetupStore::new(store, &key)
        .put(PartKind::RenderConfig, value.to_string().as_bytes())
        .await
        .unwrap()
        .0
}

fn render() -> JsonValue {
    json!({"wire_mode":"fast", "wire_model_id":"fixture-fast-model", "service_tier_applied":"fast"})
}

async fn save_replacement(session: &mut Session<&LocalBackend>, saved: &JsonValue) {
    let mut retired = question(SECOND);
    retired["admission"]["params"]["candidates"]["view_digest"] = json!("offer-b");
    session
        .append(
            &[
                opted_in(),
                with_question(question(RUN), None),
                with_question(retired, Some(RUN)),
                with_question(saved.clone(), Some(SECOND)),
            ],
            true,
        )
        .await
        .unwrap();
}

async fn refused(
    session: &mut Session<&LocalBackend>,
    root: &Root,
    name: &str,
    records: &[Record],
) {
    let before = AppendSnapshot::read(session, root).await;
    let error = session.append(records, true).await.unwrap_err();
    assert!(
        matches!(error, SessionError::QueuedAdmissionRefused(_)),
        "{name}: {error:?}"
    );
    assert_eq!(AppendSnapshot::read(session, root).await, before, "{name}");
    assert!(!session.poisoned());
}

fn queued_start_keeps_the_replacement_bound_to_a_spending_retry(cipher: Cipher) {
    use crate::record::QueuedSpendRetry;
    use broca_records::floor::SPEND_RETRY_FEATURE;
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let saved = question(NEXT);
        save_replacement(&mut session, &saved).await;
        let part = setup(&store, &key, cipher, &render()).await;
        let retry = Record::QueuedSpendRetry(
            QueuedSpendRetry::new(
                SUBMISSION.into(),
                AccountQuestion::read(Raw::Len(saved.to_string().as_bytes())).unwrap(),
                "choice-b".into(),
                100,
                150,
                110,
            )
            .unwrap(),
        );
        let started = Record::RunStart(start(&saved, &part, Some(NEXT)));
        let paused = Record::Pause(pause(NEXT, &saved));
        // Even a retry of the right question must already be durable at a marked start.
        refused(
            &mut session,
            &root,
            "retry in start batch",
            &[retry.clone(), started.clone(), paused.clone()],
        )
        .await;
        session.append(&[retry], true).await.unwrap();
        session.seal(None, 105).await.unwrap();
        session.close().await.unwrap();
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(session.operations.bound_send(SUBMISSION).is_some());
        let before = AppendSnapshot::read(&session, &root).await;
        let conflict = with_question(question(GUESS), Some(NEXT));
        assert!(matches!(
            session.append(&[conflict], true).await,
            Err(SessionError::QueuedSpendRetryRefused(_))
        ));
        assert_eq!(AppendSnapshot::read(&session, &root).await, before);
        session.append(&[started, paused], true).await.unwrap();
        assert!(!session.operations.has_spend_retries());
        assert!(session.operations.queue.is_empty());
        session.seal(None, 120).await.unwrap();
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(!reopened.operations.has_spend_retries());
        let current = reopened
            .operations
            .run
            .as_ref()
            .unwrap()
            .start
            .as_ref()
            .unwrap();
        assert_eq!(current.queued_placement_id().unwrap(), Some(NEXT));
        for name in [
            QUEUED_ADMISSION_FEATURE,
            ROUTING_ADMISSION_FEATURE,
            SPEND_RETRY_FEATURE,
        ] {
            assert!(root.features().contains(&name.to_owned()), "{name}");
        }
    });
}

fn queued_start_keeps_model_choice_and_spending_question_across_seal(cipher: Cipher) {
    use crate::record::ModelFollow;
    use broca_records::floor::MODEL_CHOICE_FEATURE;

    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut saved = question(NEXT);
        // The message follows the chat's model, but the sender chose Fast.
        saved["admission"]["params"]
            .as_object_mut()
            .unwrap()
            .remove("decision_id");
        save_replacement(&mut session, &saved).await;
        let part = setup(&store, &key, cipher, &render()).await;
        let mut following = start(&saved, &part, Some(NEXT));
        following.model_follow = Some(Box::new(ModelFollow {
            tier: Some("fast".into()),
        }));
        let paused = Record::Pause(pause(NEXT, &saved));

        // Neither the saved account question nor the model choice replaces the other's check.
        let mut stale = following.clone();
        stale.run_choices.as_mut().unwrap()["record"]["queued_placement_id"] = json!(SECOND);
        refused(
            &mut session,
            &root,
            "retired question",
            &[Record::RunStart(stale), paused.clone()],
        )
        .await;
        let mut bad_tier = following.clone();
        bad_tier.model_follow.as_mut().unwrap().tier = Some("not-a-tier".into());
        let before = AppendSnapshot::read(&session, &root).await;
        assert!(matches!(
            session
                .append(&[Record::RunStart(bad_tier), paused.clone()], true)
                .await,
            Err(SessionError::InvalidModelChoice(_))
        ));
        assert_eq!(AppendSnapshot::read(&session, &root).await, before);

        session
            .append(&[Record::RunStart(following.clone()), paused], true)
            .await
            .unwrap();
        session.seal(None, 120).await.unwrap();
        session.close().await.unwrap();
        let reopened = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        let run = reopened.operations.run.as_ref().unwrap();
        let start = run.start.as_ref().unwrap();
        assert_eq!(start.model_follow, following.model_follow);
        assert_eq!(start.queued_placement_id().unwrap(), Some(NEXT));
        assert_eq!(run.paused, Some(broca_protocol::PauseReason::SpendLimit));
        assert!(reopened.operations.queue.is_empty());
        for feature in [
            MODEL_CHOICE_FEATURE,
            QUEUED_ADMISSION_FEATURE,
            ROUTING_ADMISSION_FEATURE,
        ] {
            assert!(root.features().contains(&feature.to_owned()), "{feature}");
            assert!(
                reopened.head().features.contains(&feature.to_owned()),
                "{feature}"
            );
        }
    });
}

fn queued_start_accepts_a_saved_replacement(cipher: Cipher) {
    block_on(async {
        for (first_installed, explicit_sender) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let mut saved = question(NEXT);
            let module = json!({"kind":"reserved", "module_id":"fixture-sender"});
            if first_installed {
                let Record::QueuedSend(mut send) = opted_in() else {
                    unreachable!()
                };
                send.receipt = Some(json!({"principal":module}).into());
                let admission = saved["admission"].as_object_mut().unwrap();
                admission.remove("base_wire_model_id");
                let params = admission
                    .get_mut("params")
                    .unwrap()
                    .as_object_mut()
                    .unwrap();
                params.remove("decision_id");
                params.remove("service_tier");
                session
                    .append(
                        &[Record::QueuedSend(send), with_question(saved.clone(), None)],
                        true,
                    )
                    .await
                    .unwrap();
            } else {
                save_replacement(&mut session, &saved).await;
            }
            let mut rendered = render();
            rendered["service_tier_applied"] = json!("standard");
            let part = setup(&store, &key, cipher, &rendered).await;
            let mut start = start(&saved, &part, Some(NEXT));
            start.render_identity = Some(json!({"service_tier_applied":"fast"}));
            start.scope.as_mut().unwrap()["scope_epoch"] = json!(1);
            let mut admitted = saved.clone();
            if first_installed {
                start.principal = Some(module.clone());
                start
                    .run_choices
                    .as_mut()
                    .unwrap()
                    .as_object_mut()
                    .unwrap()
                    .remove("config");
                start.model.provider_module_id = saved["provider"].as_str().unwrap().into();
                admitted["admission"]["base_wire_model_id"] = json!("fixture-base-model");
            }
            if explicit_sender {
                // A valid display sender takes precedence over the different submitting principal.
                start.run_choices.as_mut().unwrap()["record"]["sent_by"] = start
                    .principal
                    .replace(if first_installed {
                        json!({"kind":"direct"})
                    } else {
                        module
                    })
                    .unwrap();
            }
            let mut batch = vec![Record::RunStart(start)];
            if !first_installed {
                let entries = EnrolledEntries { entries: vec![] };
                batch.push(Record::CompactionEnrolled(CompactionEnrolled {
                    through_ordinal: 0,
                    tag_floor: 0,
                    tag_high: 0,
                    overlay: session.put_enrollment(&entries).await.unwrap(),
                }));
            }
            batch.push(Record::Pause(pause(NEXT, &admitted)));
            session.append(&batch, true).await.unwrap();
            assert!(session.operations.queue.is_empty());
            assert!(root
                .features()
                .contains(&QUEUED_ADMISSION_FEATURE.to_owned()));
            assert!(root
                .features()
                .contains(&ROUTING_ADMISSION_FEATURE.to_owned()));
            session.close().await.unwrap();
            let session = Session::load(&store, addr(), &triple(), &key)
                .await
                .unwrap();
            assert!(session.operations.queue.is_empty());
            assert_eq!(
                session
                    .operations
                    .run
                    .as_ref()
                    .unwrap()
                    .start
                    .as_ref()
                    .unwrap()
                    .queued_placement_id()
                    .unwrap(),
                Some(NEXT)
            );
        }
    });
}

fn queued_start_refuses_mismatched_pauses_and_starts(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut saved = question(NEXT);
        saved["scope"]["scope_epoch"] = json!(2);
        save_replacement(&mut session, &saved).await;
        let part = setup(&store, &key, cipher, &render()).await;
        let mut start = start(&saved, &part, Some(NEXT));
        start.scope.as_mut().unwrap()["scope_epoch"] = json!(3);
        let close = pause(NEXT, &saved);
        let start_record = Record::RunStart(start.clone());

        for id in [RUN, SECOND, GUESS] {
            let mut other = start.clone();
            other.run_choices.as_mut().unwrap()["record"]["queued_placement_id"] = json!(id);
            refused(
                &mut session,
                &root,
                "marker id",
                &[Record::RunStart(other), Record::Pause(close.clone())],
            )
            .await;
            let mut other = saved.clone();
            other["admission"]["params"]["admission_id"] = json!(id);
            for request_id in [id, NEXT] {
                refused(
                    &mut session,
                    &root,
                    "pause admission id",
                    &[
                        start_record.clone(),
                        Record::Pause(pause(request_id, &other)),
                    ],
                )
                .await;
            }
        }
        refused(
            &mut session,
            &root,
            "missing pause",
            std::slice::from_ref(&start_record),
        )
        .await;
        let mut without_evidence = close.clone();
        without_evidence.routing_admission = None;
        assert_append_refused(
            &mut session,
            &root,
            &[start_record.clone(), Record::Pause(without_evidence)],
            "invalid routing pause for the marked start",
        )
        .await;
        refused(
            &mut session,
            &root,
            "pause not last",
            &[
                start_record.clone(),
                Record::Pause(close.clone()),
                event("after the pause"),
            ],
        )
        .await;
        let mut another = close.clone();
        another.run_id = "other-run".into();
        refused(
            &mut session,
            &root,
            "pause full run id",
            &[start_record.clone(), Record::Pause(another)],
        )
        .await;

        for (field, value) in [
            ("auth_method", json!("oauth")),
            ("conversation_key_source", json!("session")),
            ("pinned_credential_id", JsonValue::Null),
            ("base_wire_model_id", json!("different-base")),
        ] {
            let mut changed = saved.clone();
            let admission = changed["admission"].as_object_mut().unwrap();
            if value.is_null() {
                admission.remove(field);
            } else {
                admission.insert(field.into(), value);
            }
            refused(
                &mut session,
                &root,
                field,
                &[start_record.clone(), Record::Pause(pause(NEXT, &changed))],
            )
            .await;
        }
        for (field, value) in [
            (
                "candidates",
                json!({"accounts":[], "view_digest":"other-offer"}),
            ),
            ("decision_id", json!("other-decision")),
            ("service_tier", json!("standard")),
            ("service_tier", json!("priority")),
            ("card", json!("never")),
            ("card", JsonValue::Null),
        ] {
            let mut changed = saved.clone();
            changed["admission"]["params"][field] = value;
            refused(
                &mut session,
                &root,
                field,
                &[start_record.clone(), Record::Pause(pause(NEXT, &changed))],
            )
            .await;
        }
        let mut changed = saved.clone();
        changed["admission"]["params"]["candidates"]["accounts"]
            .as_array_mut()
            .unwrap()
            .reverse();
        refused(
            &mut session,
            &root,
            "candidate order",
            &[start_record.clone(), Record::Pause(pause(NEXT, &changed))],
        )
        .await;
        changed = saved.clone();
        changed["admission"]
            .as_object_mut()
            .unwrap()
            .remove("base_wire_model_id");
        refused(
            &mut session,
            &root,
            "base wire model removed",
            &[start_record, Record::Pause(pause(NEXT, &changed))],
        )
        .await;

        let check_start = |field: &'static str, change: fn(&mut RunStart)| {
            let mut changed = start.clone();
            change(&mut changed);
            (field, changed)
        };
        let mut starts = vec![
            check_start("submission", |s| s.submission_id = Some("sub-other".into())),
            check_start("send", |s| s.send_id = Some("another-send".into())),
            check_start("model", |s| s.model.model_id = "different-model".into()),
            check_start("decision", |s| s.route_decision_id = None),
            check_start("older scope", |s| {
                s.scope.as_mut().unwrap()["scope_epoch"] = json!(1)
            }),
            check_start("other scope owner", |s| {
                s.scope.as_mut().unwrap()["owner"] = json!({"kind":"unverified"})
            }),
            check_start("missing principal", |s| s.principal = None),
            check_start("other sender", |s| {
                s.principal = Some(json!({"kind":"reserved", "module_id":"other-sender"}))
            }),
        ];
        for provider in [
            JsonValue::Null,
            json!(1),
            json!("  "),
            json!("another-provider"),
        ] {
            let mut changed = start.clone();
            changed.run_choices.as_mut().unwrap()["config"]["served_provider"] = provider;
            starts.push(("served_provider", changed));
        }
        for value in [
            JsonValue::Null,
            json!("direct"),
            json!({"kind":"reserved"}),
            json!({"kind":"unverified"}),
        ] {
            let mut changed = start.clone();
            changed.run_choices.as_mut().unwrap()["record"]["sent_by"] = value.clone();
            starts.push(("sent_by", changed));
            let mut changed = start.clone();
            changed.principal = Some(value);
            starts.push(("principal", changed));
        }
        for (field, changed) in starts {
            refused(
                &mut session,
                &root,
                field,
                &[Record::RunStart(changed), Record::Pause(close.clone())],
            )
            .await;
        }
        session
            .append(&[Record::RunStart(start), Record::Pause(close)], true)
            .await
            .unwrap();
        assert!(session.operations.queue.is_empty());
    });
}

fn queued_start_cannot_cross_work_or_queue_transitions(cipher: Cipher) {
    use super::super::restore_boundary::{attempt, run_end};
    use crate::fold::media::tests::{assistant, step_start};

    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let saved = question(NEXT);
        save_replacement(&mut session, &saved).await;
        let part = setup(&store, &key, cipher, &render()).await;
        let auth = Record::AuthRefrozen(AuthRefrozen {
            replaces: None,
            run_id: RUN.into(),
            ts_ms: None,
            auth_selection: json!({"fixture":true}),
        });
        let mut other_pause = pause(RUN, &question(RUN));
        other_pause.run_id = "other-run".into();
        other_pause.spend_limit.as_mut().unwrap().request_id = "other-run".into();
        other_pause.routing_admission = None;
        let changes = [
            ("queue another send for the submission", queued(SUBMISSION)),
            ("start another run", run_start("other-run")),
            ("pause another run", Record::Pause(other_pause)),
            ("end another run", run_end("other-run")),
            ("attempt", attempt(RUN, 1, 200)),
            ("assistant", assistant(RUN, 1, vec![])),
            ("step", step_start(RUN, 1)),
            ("record an account", auth),
        ];
        for marker in [Some(NEXT), None] {
            let start = Record::RunStart(start(&saved, &part, marker));
            let last = if marker.is_some() {
                Record::Pause(pause(NEXT, &saved))
            } else {
                end(RunFinishReason::Error)
            };
            for (name, change) in &changes {
                refused(
                    &mut session,
                    &root,
                    name,
                    &[start.clone(), change.clone(), last.clone()],
                )
                .await;
            }
        }
    });
}

fn queued_start_requires_unambiguous_preexisting_authority(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let part = setup(&store, &key, cipher, &render()).await;
        let saved = question(NEXT);
        let marked = Record::RunStart(start(&saved, &part, Some(NEXT)));
        let last = Record::Pause(pause(NEXT, &saved));
        let unmarked = Record::RunStart(start(&saved, &part, None));
        session
            .append(&[opted_in(), with_question(question(RUN), None)], true)
            .await
            .unwrap();
        let replacement = with_question(saved.clone(), Some(RUN));
        refused(
            &mut session,
            &root,
            "replace before marked start",
            &[replacement.clone(), marked.clone(), last.clone()],
        )
        .await;
        let replacement_r1 = with_question(question(SECOND), Some(RUN));
        refused(
            &mut session,
            &root,
            "replace before ungranted open start",
            &[replacement_r1.clone(), unmarked.clone()],
        )
        .await;
        let mut bare = pause(RUN, &question(RUN));
        bare.routing_admission = None;
        refused(
            &mut session,
            &root,
            "replace before ungranted bare pause",
            &[replacement_r1, unmarked.clone(), Record::Pause(bare)],
        )
        .await;
        session.append(&[replacement], true).await.unwrap();
        let wait = Record::AccountWait(AccountWait {
            submission_id: SUBMISSION.into(),
            since_ms: 50,
            cause_since_ms: 50,
            reason: AccountWaitReason::AuthRequired,
            next_ms: None,
            pool_reset: None,
        });
        refused(
            &mut session,
            &root,
            "earlier wait transition",
            &[wait, marked.clone(), last.clone()],
        )
        .await;

        // Interrupt delivery orders the questionless entry before the send with the question.
        let Record::QueuedSend(mut duplicate) = queued(SUBMISSION) else {
            unreachable!()
        };
        duplicate.delivery = Some("interrupt".into());
        duplicate.send_id = Some("send-other".into());
        session
            .append(&[Record::QueuedSend(duplicate)], true)
            .await
            .unwrap();
        assert!(session.operations.queue[0].account_question.is_none());
        assert!(session.operations.queue[1].account_question.is_some());
        refused(
            &mut session,
            &root,
            "ambiguous marked start",
            &[marked, last],
        )
        .await;
        refused(
            &mut session,
            &root,
            "ambiguous unmarked start",
            &[unmarked, end(RunFinishReason::Error)],
        )
        .await;
        assert_eq!(session.operations.queue.len(), 2);
    });
}

fn queued_start_ungranted_replacements_must_end_before_model_work(cipher: Cipher) {
    block_on(async {
        for (card_never, finish) in [false, true].into_iter().flat_map(|card| {
            [RunFinishReason::Error, RunFinishReason::Cancelled].map(|reason| (card, reason))
        }) {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let mut saved = question(NEXT);
            if card_never {
                saved["admission"]["params"]["card"] = json!("never");
            }
            save_replacement(&mut session, &saved).await;
            let part = setup(&store, &key, cipher, &render()).await;
            let start = Record::RunStart(start(&saved, &part, None));
            let mut bare = pause(RUN, &question(RUN));
            bare.routing_admission = None;
            refused(
                &mut session,
                &root,
                "bare pause",
                &[start.clone(), Record::Pause(bare)],
            )
            .await;
            refused(
                &mut session,
                &root,
                "second pause",
                &[start.clone(), Record::Pause(pause(NEXT, &saved))],
            )
            .await;
            refused(
                &mut session,
                &root,
                "completed",
                &[start.clone(), end(RunFinishReason::Completed)],
            )
            .await;
            refused(&mut session, &root, "open", std::slice::from_ref(&start)).await;
            session.append(&[start, end(finish)], true).await.unwrap();
            assert!(session.operations.queue.is_empty());
        }

        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let saved = question(NEXT);
        save_replacement(&mut session, &saved).await;
        let part = setup(&store, &key, cipher, &render()).await;
        let mut granted = start(&saved, &part, None);
        granted.auth_selection = Some(json!({"admission_id": NEXT}));
        let granted = Record::RunStart(granted);
        let second = pause(NEXT, &saved);
        refused(
            &mut session,
            &root,
            "grant with a second request id",
            &[granted.clone(), Record::Pause(second.clone())],
        )
        .await;
        let mut mismatched = second;
        mismatched.spend_limit.as_mut().unwrap().request_id = RUN.into();
        refused(
            &mut session,
            &root,
            "grant with second evidence and bare request id",
            &[granted.clone(), Record::Pause(mismatched)],
        )
        .await;
        session.append(&[granted], true).await.unwrap();
        assert!(session.operations.queue.is_empty());
    });
}

fn queued_start_seal_checks_only_its_carry(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let saved = question(NEXT);
        save_replacement(&mut session, &saved).await;
        let part = setup(&store, &key, cipher, &render()).await;
        let start = Record::RunStart(start(&saved, &part, Some(NEXT)));
        let mut stale = question(SECOND);
        stale["admission"]["params"]["candidates"]["view_digest"] = json!("offer-b");
        let rejected = [start.clone(), Record::Pause(pause(SECOND, &stale))];
        let before = AppendSnapshot::read(&session, &root).await;
        assert!(matches!(
            session.seal_carrying(None, &carried(&rejected), 100).await,
            Err(SessionError::QueuedAdmissionRefused(_))
        ));
        assert_eq!(AppendSnapshot::read(&session, &root).await, before);
        assert!(!session.poisoned());

        let close = Record::Pause(pause(NEXT, &saved));
        session
            .seal_carrying(None, &carried(&[start.clone(), close.clone()]), 101)
            .await
            .unwrap();
        assert!(session.operations.queue.is_empty());
        assert!(session
            .head()
            .features
            .iter()
            .any(|name| name == QUEUED_ADMISSION_FEATURE));
        assert!(session
            .head()
            .features
            .iter()
            .any(|name| name == ROUTING_ADMISSION_FEATURE));
        // The next seal moves this batch into history; the send is no longer there to check.
        session.seal(None, 102).await.unwrap();
        session.close().await.unwrap();
        let session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(session.operations.queue.is_empty());
        assert_eq!(
            session
                .operations
                .run
                .as_ref()
                .unwrap()
                .start
                .as_ref()
                .unwrap()
                .queued_placement_id()
                .unwrap(),
            Some(NEXT)
        );
        let (_, found) = session.newest_pause(RUN).await.unwrap().unwrap();
        let Record::Pause(close) = close else {
            unreachable!()
        };
        assert_eq!(found.as_ref(), &close);
    });
}

fn queued_start_requires_its_frozen_render(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let saved = question(NEXT);
        save_replacement(&mut session, &saved).await;
        let close = Record::Pause(pause(NEXT, &saved));
        let missing = PartRef {
            kind: PartKind::RenderConfig,
            digest: crate::setup::digest(b"missing fixture"),
        };
        let mut no_part = start(&saved, &missing, Some(NEXT));
        no_part.service_tier = Some("fast".into());
        assert_append_refused(
            &mut session,
            &root,
            &[Record::RunStart(no_part.clone()), close.clone()],
            "marked start requires a readable frozen render",
        )
        .await;
        let setup_key = key.setup_key_for(cipher).unwrap();
        store
            .put_setup(
                &setup_key.name(&missing.digest),
                b"corrupt synthetic setup bytes",
            )
            .await
            .unwrap();
        assert_append_refused(
            &mut session,
            &root,
            &[Record::RunStart(no_part), close.clone()],
            "marked start requires a readable frozen render",
        )
        .await;

        let mut different_tier = render();
        different_tier["service_tier_applied"] = json!("standard");
        let part = setup(&store, &key, cipher, &different_tier).await;
        let mut wrong_tier = start(&saved, &part, Some(NEXT));
        wrong_tier.service_tier = Some("fast".into());
        assert_append_refused(
            &mut session,
            &root,
            &[Record::RunStart(wrong_tier), close.clone()],
            "routing request does not match the frozen service tier",
        )
        .await;

        for mode in [None, Some(JsonValue::Null), Some(json!(7))] {
            let mut missing_wire = render();
            let members = missing_wire.as_object_mut().unwrap();
            if let Some(mode) = mode {
                members.insert("wire_mode".into(), mode);
            } else {
                members.remove("wire_mode");
            }
            let part = setup(&store, &key, cipher, &missing_wire).await;
            refused(
                &mut session,
                &root,
                "saved base id needs string wire mode",
                &[
                    Record::RunStart(start(&saved, &part, Some(NEXT))),
                    close.clone(),
                ],
            )
            .await;
        }
    });
}

#[test]
fn queued_start_pending_setup_key_requires_a_reopen() {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let cipher = Cipher::XChaCha20Poly1305;
        let key = deployment(cipher);
        key.set_granted([1, 2].into());
        let extra = DeploymentKey::new(2, &[6; 32]);
        let part = setup(&store, &extra, cipher, &render()).await;
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let saved = question(NEXT);
        save_replacement(&mut session, &saved).await;
        let batch = [
            Record::RunStart(start(&saved, &part, Some(NEXT))),
            Record::Pause(pause(NEXT, &saved)),
        ];
        let why = "a setup key for the marked start is unavailable";
        assert_append_refused(&mut session, &root, &batch, why).await;
        assert!(key.install(extra));
        assert_append_refused(&mut session, &root, &batch, why).await;
        session.close().await.unwrap();

        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        session.append(&batch, true).await.unwrap();
        assert!(session.operations.queue.is_empty());
    });
}
