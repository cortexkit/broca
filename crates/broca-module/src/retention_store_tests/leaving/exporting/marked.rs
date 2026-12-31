use super::*;
use broca_session_store::keys::Cipher;
use broca_session_store::record::{DeliveryOrdered, StepStart};
use cortexkit_role_llm_runner::sealed::FreezeRequest;

#[derive(Clone, Copy, Debug)]
enum Held {
    Run,
    Starter,
    FollowOn,
}

impl Held {
    fn busy(self) -> Option<&'static str> {
        match self {
            Self::Run => Some(broca_wire::agent_data::busy::reason_codes::RUN_ACTIVE),
            Self::Starter => Some("send_queued"),
            Self::FollowOn => None,
        }
    }
}

async fn seed_held(
    rig: &Rig,
    key: &BindIdentity,
    cipher: Cipher,
    checkpoint: bool,
    held: Held,
) -> u64 {
    let backend = LocalBackend::for_state_root(CLASS.store_root(&rig.root), &rig.root);
    let mut session = Session::create(
        &backend,
        addr(key),
        triple(key),
        &deployment().creating(cipher),
        false,
    )
    .await
    .unwrap();
    let mut records = vec![started("r1", None)];
    records.extend((1..=4).flat_map(|ordinal| user_message(ordinal, ordinal - 1)));
    records.extend([store_end("r1", ENDED_MS), store_billed("r1")]);
    match held {
        Held::Run => {
            let Record::RunStart(mut start) = started("r2", None) else {
                unreachable!();
            };
            start.refuse_spend_limit = Some(true);
            records.extend([
                Record::RunStart(start),
                Record::StepStart(StepStart {
                    answer_check: None,
                    run_id: "r2".into(),
                    step_id: 1,
                    mid: None,
                    started_at_ms: None,
                    account_ref: None,
                    steers: Vec::new(),
                }),
            ]);
        }
        Held::Starter | Held::FollowOn => {
            let Record::QueuedSend(mut send) = store_queued(None, ENDED_MS) else {
                unreachable!();
            };
            send.refuse_spend_limit = Some(true);
            if matches!(held, Held::FollowOn) {
                records.push(Record::DeliveryOrdered(DeliveryOrdered {
                    submission_id: send.submission_id.clone(),
                    order: json!({"modes": ["tool_result"]}),
                    sent_by: None,
                }));
            }
            records.push(Record::QueuedSend(send));
        }
    }
    session.append(&records, true).await.unwrap();
    if checkpoint {
        session.seal(None, ENDED_MS).await.unwrap();
    }
    let next = session.next_seq();
    session.close().await.unwrap();
    next
}

async fn held_tail(
    rig: &Rig,
    key: &BindIdentity,
    held: Held,
    frozen: bool,
    from: u64,
) -> Vec<Record> {
    let view = rig.runtime.current_view(key).await.unwrap().unwrap();
    assert_eq!(view.operations.harness_freeze.is_some(), frozen);
    let run = view.operations.run.as_ref().unwrap();
    match held {
        Held::Run => {
            assert!(view.operations.queue.is_empty());
            assert_eq!(run.run_id, "r2");
            assert!(run.is_marked());
            assert!(run.paused.is_none());
            assert!(run.cancel.is_none());
        }
        Held::Starter | Held::FollowOn => {
            assert_eq!(run.run_id, "r1");
            assert_eq!(run.finished, Some(RunFinishReason::Completed));
            let [pending] = view.operations.queue.as_slice() else {
                panic!("the marked send no longer stands alone in the queue");
            };
            assert_eq!(pending.submission_id, "queued");
            assert_eq!(pending.refuse_spend_limit, Some(true));
        }
    }
    if from == view.next_seq() {
        return Vec::new();
    }
    view.records_between(from, view.next_seq() - 1)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|(_, record)| (!matches!(record, Record::WriterOpened(_))).then_some(record))
        .collect()
}

fn caller() -> MoveCaller {
    MoveCaller {
        principal: Some(owner()),
        scope: SendScope::Internal,
    }
}

async fn freeze_held(rig: &Rig, key: &BindIdentity, held: Held) {
    let request = MoveRequest::Freeze(FreezeRequest::new(MOVE, "freeze-one"));
    let Ok(MoveAnswer::Freeze(answer)) = rig
        .registry
        .route_harness_move(key, caller(), request)
        .await
    else {
        panic!("a session that has held work can still freeze");
    };
    assert_eq!(answer.idle, held.busy().is_none());
    assert_eq!(answer.queued, u64::from(!matches!(held, Held::Run)));
    assert!(answer.paused.is_none());
}

async fn exercise_move(held: Held, name: &str) {
    let rig = Rig::new(name, Duration::from_secs(600)).await;
    let mut frozen_sessions = Vec::new();
    for (index, (cipher, checkpoint)) in [Cipher::None, Cipher::XChaCha20Poly1305]
        .into_iter()
        .flat_map(|cipher| [false, true].map(|checkpoint| (cipher, checkpoint)))
        .enumerate()
    {
        let key = rig.key(&format!("chat-{index}"));
        let from = seed_held(&rig, &key, cipher, checkpoint, held).await;
        freeze_held(&rig, &key, held).await;
        assert!(matches!(
            held_tail(&rig, &key, held, true, from).await.as_slice(),
            [Record::HarnessFrozen(frozen)] if frozen.move_id == MOVE
        ));
        frozen_sessions.push((key.clone(), next_seq(&rig, &key).await));
    }
    assert!(rig.registry.stop_and_seal().await);

    let rig = rig.restarted().await;
    let mut thawed_sessions = Vec::new();
    for (key, from) in frozen_sessions {
        freeze_held(&rig, &key, held).await;
        assert!(held_tail(&rig, &key, held, true, from).await.is_empty());

        let mut export = request("export-one");
        export.sealed = false;
        let outcome = rig.export_as(&key, Some(&owner()), &export).await;
        let package = if let Some(reason) = held.busy() {
            assert_eq!(outcome, Err(PackageError::NotFrozen(reason)));
            assert!(held_tail(&rig, &key, held, true, from).await.is_empty());
            None
        } else {
            let package = outcome.unwrap();
            assert_eq!(package.entries, 4);
            assert!(matches!(
                held_tail(&rig, &key, held, true, from).await.as_slice(),
                [Record::HarnessExported(export)] if export.package_id == package.package_id
            ));
            Some(package.package_id)
        };

        let thaw_from = next_seq(&rig, &key).await;
        let abort = MoveRequest::Abort(AbortRequest {
            move_id: MOVE.into(),
            request_key: "abort-one".into(),
        });
        assert_eq!(
            rig.registry.route_harness_move(&key, caller(), abort).await,
            Ok(MoveAnswer::Aborted)
        );
        // The abort replies before recovery. A command on the same actor waits for that recovery.
        rig.opened(&key).await;
        assert!(matches!(
            held_tail(&rig, &key, held, false, thaw_from).await.as_slice(),
            [Record::HarnessThawed(thawed)] if thawed.move_id == MOVE
        ));
        if let Some(id) = package {
            assert_eq!(rig.page(&id).await, Err(PackageError::Gone));
        }
        thawed_sessions.push((key.clone(), next_seq(&rig, &key).await));
    }
    assert!(rig.registry.stop_and_seal().await);

    let rig = rig.restarted().await;
    for (key, from) in thawed_sessions {
        rig.opened(&key).await;
        assert!(held_tail(&rig, &key, held, false, from).await.is_empty());
    }
    assert!(rig.registry.stop_and_seal().await);
}

async fn next_seq(rig: &Rig, key: &BindIdentity) -> u64 {
    rig.runtime
        .current_view(key)
        .await
        .unwrap()
        .unwrap()
        .next_seq()
}

#[tokio::test]
async fn marked_move_leaves_the_unpaused_run_held_and_export_waits() {
    exercise_move(Held::Run, "move-held-run").await;
}

#[tokio::test]
async fn marked_move_leaves_the_queued_starter_held_and_export_waits() {
    exercise_move(Held::Starter, "move-held-starter").await;
}

#[tokio::test]
async fn marked_move_exports_an_idle_chat_without_consuming_its_follow_on_send() {
    exercise_move(Held::FollowOn, "move-held-follow-on").await;
}
