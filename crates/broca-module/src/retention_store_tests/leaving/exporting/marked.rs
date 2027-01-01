use super::*;
use broca_session_store::keys::Cipher;
use broca_session_store::record::DeliveryOrdered;
use cortexkit_role_llm_runner::sealed::FreezeRequest;

async fn seed_follow_on(rig: &Rig, key: &BindIdentity, cipher: Cipher, checkpoint: bool) -> u64 {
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
    let Record::QueuedSend(mut send) = store_queued(None, ENDED_MS) else {
        unreachable!();
    };
    send.refuse_spend_limit = Some(true);
    records.extend([
        Record::DeliveryOrdered(DeliveryOrdered {
            submission_id: send.submission_id.clone(),
            order: json!({"modes": ["tool_result"]}),
            sent_by: None,
        }),
        Record::QueuedSend(send),
    ]);
    session.append(&records, true).await.unwrap();
    if checkpoint {
        session.seal(None, ENDED_MS).await.unwrap();
    }
    let next = session.next_seq();
    session.close().await.unwrap();
    next
}

async fn follow_on_tail(rig: &Rig, key: &BindIdentity, frozen: bool, from: u64) -> Vec<Record> {
    let view = rig.runtime.current_view(key).await.unwrap().unwrap();
    assert_eq!(view.operations.harness_freeze.is_some(), frozen);
    let run = view.operations.run.as_ref().unwrap();
    assert_eq!(run.run_id, "r1");
    assert_eq!(run.finished, Some(RunFinishReason::Completed));
    let [pending] = view.operations.queue.as_slice() else {
        panic!("the follow-on send no longer stands alone in the queue");
    };
    assert_eq!(pending.submission_id, "queued");
    assert_eq!(pending.refuse_spend_limit, Some(true));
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

async fn freeze_with_follow_on(rig: &Rig, key: &BindIdentity) {
    let request = MoveRequest::Freeze(FreezeRequest::new(MOVE, "freeze-one"));
    let Ok(MoveAnswer::Freeze(answer)) = rig
        .registry
        .route_harness_move(key, caller(), request)
        .await
    else {
        panic!("a session that has held work can still freeze");
    };
    assert!(answer.idle);
    assert_eq!(answer.queued, 1);
    assert!(answer.paused.is_none());
}

#[tokio::test]
async fn marked_move_exports_an_idle_chat_without_consuming_its_follow_on_send() {
    let rig = Rig::new("move-held-follow-on", Duration::from_secs(600)).await;
    let mut frozen_sessions = Vec::new();
    for (index, (cipher, checkpoint)) in [Cipher::None, Cipher::XChaCha20Poly1305]
        .into_iter()
        .flat_map(|cipher| [false, true].map(|checkpoint| (cipher, checkpoint)))
        .enumerate()
    {
        let key = rig.key(&format!("chat-{index}"));
        let from = seed_follow_on(&rig, &key, cipher, checkpoint).await;
        freeze_with_follow_on(&rig, &key).await;
        assert!(matches!(
            follow_on_tail(&rig, &key, true, from).await.as_slice(),
            [Record::HarnessFrozen(frozen)] if frozen.move_id == MOVE
        ));
        frozen_sessions.push((key.clone(), next_seq(&rig, &key).await));
    }
    assert!(rig.registry.stop_and_seal().await);

    let rig = rig.restarted().await;
    let mut thawed_sessions = Vec::new();
    for (key, from) in frozen_sessions {
        freeze_with_follow_on(&rig, &key).await;
        assert!(follow_on_tail(&rig, &key, true, from).await.is_empty());

        let mut export = request("export-one");
        export.sealed = false;
        let package = rig.export_as(&key, Some(&owner()), &export).await.unwrap();
        assert_eq!(package.entries, 4);
        assert!(matches!(
            follow_on_tail(&rig, &key, true, from).await.as_slice(),
            [Record::HarnessExported(export)] if export.package_id == package.package_id
        ));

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
            follow_on_tail(&rig, &key, false, thaw_from).await.as_slice(),
            [Record::HarnessThawed(thawed)] if thawed.move_id == MOVE
        ));
        assert_eq!(rig.page(&package.package_id).await, Err(PackageError::Gone));
        thawed_sessions.push((key.clone(), next_seq(&rig, &key).await));
    }
    assert!(rig.registry.stop_and_seal().await);

    let rig = rig.restarted().await;
    for (key, from) in thawed_sessions {
        rig.opened(&key).await;
        assert!(follow_on_tail(&rig, &key, false, from).await.is_empty());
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
