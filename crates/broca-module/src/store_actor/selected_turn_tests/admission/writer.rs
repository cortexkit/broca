use super::*;
use crate::session_cmd::{LineageCmd, SendKey};
use crate::store_actor::selected_turn::FirstToDrain;
use crate::store_actor::tests::send_exactly;
use broca_protocol::spend_budget::VerdictRequest;
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};

#[derive(Default)]
pub(super) struct HeldBudget {
    pub(super) reserved: tokio::sync::Notify,
    released: Mutex<Vec<(String, String)>>,
}

#[async_trait::async_trait]
impl BudgetOwner for HeldBudget {
    fn needs_check(&self, _: &broca_records::record::AuthSelection) -> bool {
        false
    }

    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }

    async fn verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        panic!("a known hold does not need a spending lookup to release it")
    }

    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        assert_eq!(
            release.dispatch,
            broca_session_loop::spend_limit::ModelDispatch::NothingSent
        );
        let run_id = release.run_id;
        let hold_id = release.hold_id.to_owned();
        self.released.lock().unwrap().push((run_id.into(), hold_id));
        true
    }
}

fn enable(actor: &mut Actor, fixture: &Fixture) {
    let registry = crate::LineageRegistry::new(Arc::new(crate::opener::DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(fixture.root.join("leases"))),
        fixture.effects.clone(),
        Arc::new(crate::store_open::StoreSlot::awaiting_key(
            &fixture.root,
            None,
        )),
    )));
    registry.enable_selected_turns_for_test();
    actor.registry = Some(registry.handle());
}

async fn ready(fixture: &Fixture) -> Actor {
    let mut actor = fixture.create().await;
    let mut runs = runs();
    first_plan(&mut actor, &mut runs).await;
    finish(&mut actor, &mut runs, "first").await;
    refuse_before_delivery(&mut actor, "sub-prior", BindPrincipal::Direct).await;
    actor
}

fn submitted(text: &str) -> SubmissionRequest {
    let mut send = untooled(text);
    send.model = ModelHandle::new("fake", "fake");
    send.principal = Some(BindPrincipal::Direct);
    send.scope = broca_protocol::SendScope::Internal;
    send
}

async fn deliver(commands: &tokio::sync::mpsc::UnboundedSender<LineageCmd>) -> SendOutcome {
    send_exactly(
        commands,
        NEW,
        submitted(PROMPT),
        SendKey::SelectedTurn(Box::new(request())),
        broca_protocol::Delivery::Queue,
        None,
    )
    .await
}

async fn intake(actor: &mut Actor, key: SendKey, prompt: &str) -> SendOutcome {
    intake_with_mode(actor, key, prompt, false).await
}

async fn intake_with_mode(
    actor: &mut Actor,
    key: SendKey,
    prompt: &str,
    refuse: bool,
) -> SendOutcome {
    let mut request = submitted(prompt);
    request.refuse_spend_limit = refuse;
    let (reply, answer) = tokio::sync::oneshot::channel();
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
                    kind: crate::executor::RunKind::FreshOrResume,
                    key,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
                reply,
            })
            .await
    );
    answer.await.unwrap()
}

#[tokio::test]
async fn selected_turn_stale_at_intake_does_not_change_storage_or_model_calls() {
    for cipher in Cipher::ALL {
        let fixture = Fixture::new(cipher);
        let mut actor = ready(&fixture).await;
        enable(&mut actor, &fixture);
        let before = stored_bytes(&fixture.root);
        let effects = fixture.effects();
        let bad = request_with(|p| p["model"]["model"] = "no-longer-selected".into());
        let outcome = intake(&mut actor, SendKey::SelectedTurn(Box::new(bad)), PROMPT).await;
        assert!(
            matches!(
                outcome,
                SendOutcome::DeliveryRefused {
                    code: "selection_changed",
                    ..
                }
            ),
            "{outcome:?}"
        );
        assert_eq!(stored_bytes(&fixture.root), before);
        assert_eq!(fixture.effects(), effects);
    }
}

#[tokio::test]
async fn selected_turns_and_an_ordinary_send_start_in_acceptance_order_after_reopen() {
    for cipher in Cipher::ALL {
        let fixture = Fixture::scripted(cipher, 4);
        let mut actor = fixture.create().await;
        let mut history = runs();
        first_plan(&mut actor, &mut history).await;
        enable(&mut actor, &fixture);
        actor.now_ms = Arc::new(|| 1_700_000_010_000);
        // Deliberately use reverse key order with a shared clock to distinguish accept order.
        let mut expected = Vec::new();
        for id in ["z", "ordinary", "m", "a"] {
            let key = if id == "ordinary" {
                SendKey::SendId(id.into())
            } else {
                let old = format!("old-{id}");
                let submission = format!("sub-{old}");
                queue_send(
                    &mut actor,
                    &submission,
                    &old,
                    Some(BindPrincipal::Direct),
                    None,
                )
                .await;
                append(
                    &mut actor,
                    &[Record::Retraction(Retraction {
                        submission_id: submission,
                        failure: None,
                        ended: Some(QueueEnd {
                            reason: json!({"kind":"start_refused"}),
                            at_ms: 1_700_000_000_001,
                        }),
                    })],
                )
                .await;
                SendKey::SelectedTurn(Box::new(request_with(|p| {
                    p["send_id"] = id.into();
                    p["replaces"]["send_id"] = old.into();
                    p["prompt"] = id.into();
                })))
            };
            let outcome = intake_with_mode(&mut actor, key, id, id == "z").await;
            let SendOutcome::Pending { submission_id, .. } = outcome else {
                panic!("{outcome:?}")
            };
            expected.push(submission_id.0);
        }
        finish(&mut actor, &mut history, "first").await;
        let mut actor = fixture.reopen(actor).await;
        enable(&mut actor, &fixture);
        let (commands, inbox) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(actor.serve(inbox));
        broca_test_support::wait_until("all four queued model requests", || async {
            let seen = fixture.effects().provider_calls;
            (seen == 4)
                .then_some(())
                .ok_or_else(|| format!("saw {seen} requests"))
        })
        .await;
        drop(commands);
        let session = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, task)
            .await
            .unwrap()
            .unwrap();
        let records = session.open_log_records().await.unwrap();
        let starts: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::RunStart(start) if start.submission_id.is_some() => Some(start),
                _ => None,
            })
            .collect();
        assert_eq!(
            starts
                .iter()
                .map(|start| start.submission_id.clone().unwrap())
                .collect::<Vec<_>>(),
            expected
        );
        for (index, (start, selected)) in starts
            .into_iter()
            .zip([true, false, true, true])
            .enumerate()
        {
            assert_eq!(start.model_follow.is_some(), selected);
            assert_eq!(start.refuse_spend_limit, (index == 0).then_some(true));
        }
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn selected_turn_same_millisecond_retries_share_one_start_and_origin_after_reopen() {
    for cipher in Cipher::ALL {
        let fixture = Fixture::new(cipher);
        let mut actor = ready(&fixture).await;
        enable(&mut actor, &fixture);
        actor.now_ms = Arc::new(|| 1_700_000_010_000);
        let (commands, inbox) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(actor.serve(inbox));
        let (a, b) = tokio::join!(deliver(&commands), deliver(&commands));
        assert!(matches!(a, SendOutcome::Pending { .. }), "{a:?}");
        assert!(
            matches!(
                b,
                SendOutcome::Pending { .. }
                    | SendOutcome::Active { .. }
                    | SendOutcome::Finished { .. }
            ),
            "{b:?}"
        );
        broca_test_support::wait_until("selected turn finishes", || async {
            let outcome = deliver(&commands).await;
            match outcome {
                SendOutcome::Finished { .. } => Ok(()),
                _ => Err(format!("selected turn has not finished: {outcome:?}")),
            }
        })
        .await;
        drop(commands);
        let session = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, task)
            .await
            .unwrap()
            .unwrap();
        let actor = fixture.actor(session, fixture.backend()).await;
        let actor = fixture.reopen(actor).await;
        let records = actor.session.find_id(IdKind::SendId, NEW).await.unwrap();
        let mut originals = records.iter().filter_map(|(_, record)| match record {
            Record::QueuedSend(send) => Some(send),
            _ => None,
        });
        let original = originals.next().unwrap();
        assert!(originals.next().is_none());
        assert_eq!(original.delivery.as_deref(), Some("selected_turn"));
        assert_eq!(original.replaces_send_id.as_deref(), Some(OLD));
        assert_eq!(
            original.request.as_ref().unwrap().parse()["service_tier_level"],
            Value::Null
        );
        let starts: Vec<_> = records
            .iter()
            .filter_map(|(_, record)| match record {
                Record::RunStart(start) => Some(start),
                _ => None,
            })
            .collect();
        assert_eq!(starts.len(), 1);
        assert_eq!(
            starts[0]
                .model_follow
                .as_ref()
                .expect("selected origin")
                .tier,
            None
        );
        assert_eq!(fixture.effects().provider_calls, 1);
        let first = actor.session.find_id(IdKind::RunId, "first").await.unwrap();
        assert!(first.iter().any(
            |(_, record)| matches!(record, Record::RunStart(start) if start.model_follow.is_none())
        ));
    }
}

#[tokio::test]
async fn selected_turn_last_writer_guard_sees_changed_choice_and_releases_a_known_hold() {
    for cipher in Cipher::ALL {
        let mut fixture = Fixture::new(cipher);
        let budget = Arc::new(HeldBudget::default());
        Arc::get_mut(&mut fixture.effects).unwrap().held_budget = Some(budget.clone());
        let mut actor = ready(&fixture).await;
        enable(&mut actor, &fixture);
        let selected = request();
        queue_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(BindPrincipal::Direct),
            Some((&selected, Some(GOLDEN))),
        )
        .await;
        actor.drain().await;
        assert!(actor
            .run
            .as_ref()
            .is_some_and(|run| !run.started && run.selected_start.is_some()));
        tokio::time::timeout(
            broca_test_support::EVENT_HANG_GUARD,
            budget.reserved.notified(),
        )
        .await
        .unwrap();
        // The run's executor can finish preparing the batch, but it cannot write it until
        // the actor serves its writer. Change the durable choice at that exact boundary.
        refresh(
            &mut actor,
            1,
            json!([]),
            Some(json!({"provider":"fake","model":"another"})),
        )
        .await;
        let (commands, inbox) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(actor.serve(inbox));
        broca_test_support::wait_until("selected turn ends without a model call", || async {
            let outcome = deliver(&commands).await;
            match outcome {
                SendOutcome::SendEnded {
                    reason: broca_records::record::SendEndReason::SelectionChanged,
                    ..
                } => Ok(()),
                _ => Err(format!("selected turn has not ended: {outcome:?}")),
            }
        })
        .await;
        drop(commands);
        let session = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, task)
            .await
            .unwrap()
            .unwrap();
        let records = session
            .find_id(IdKind::SubmissionId, SELECTED)
            .await
            .unwrap();
        assert!(records
            .iter()
            .all(|(_, record)| !matches!(record, Record::RunStart(_))));
        assert_eq!(fixture.effects().provider_calls, 0);
        broca_test_support::wait_until("release of the late-selected spending hold", || async {
            let releases = budget.released.lock().unwrap();
            matches!(releases.as_slice(), [(run, hold)] if run == "selected" && hold == "selected-hold")
                .then_some(()).ok_or_else(|| format!("{releases:?}"))
        }).await;
        session.close().await.unwrap();
    }
}

#[tokio::test]
async fn selected_turn_after_reopen_checks_choice_and_ends_without_starting() {
    for cipher in Cipher::ALL {
        let fixture = Fixture::new(cipher);
        let mut actor = ready(&fixture).await;
        let request = request();
        queue_send(
            &mut actor,
            SELECTED,
            NEW,
            Some(BindPrincipal::Direct),
            Some((&request, Some(GOLDEN))),
        )
        .await;
        let mut actor = fixture.reopen(actor).await;
        assert!(
            matches!(actor.first_to_drain().await.unwrap_or_else(|e| panic!("{e:?}")), FirstToDrain::Ready(id, Some(_)) if id == SELECTED)
        );
        refresh(
            &mut actor,
            1,
            json!([]),
            Some(json!({"provider":"fake","model":"another"})),
        )
        .await;
        enable(&mut actor, &fixture);
        actor.drain().await;
        assert_eq!(fixture.effects().provider_calls, 0);
        let records = actor
            .session
            .find_id(IdKind::SubmissionId, SELECTED)
            .await
            .unwrap();
        let ended = records
            .iter()
            .find_map(|(_, record)| match record {
                Record::Retraction(ended) => Some(ended),
                _ => None,
            })
            .expect("selected turn ended");
        assert_eq!(
            ended.ended.as_ref().unwrap().reason,
            json!({"kind":"selection_changed"})
        );
        let failure = ended.failure.as_ref().unwrap();
        assert_eq!(failure["error"]["provider_code"], "selection_changed");
        assert_eq!(failure["error"]["class"], "permanent");
        assert!(records
            .iter()
            .all(|(_, record)| !matches!(record, Record::RunStart(_))));
        assert!(matches!(
            actor
                .decide_selected_turn(&request, &BindPrincipal::Direct)
                .await,
            Decision::Repeat(SendOutcome::SendEnded {
                reason: broca_records::record::SendEndReason::SelectionChanged,
                ..
            })
        ));
    }
}
