use super::*;
use crate::closed_view_load;
use broca_records::session_storage::StorageClass;
use broca_session_store::record::Event;
use broca_session_store::{expired, keys};

/// A sealed lookup with many hits needs storage; legacy events can name a submission without
/// queuing it or deciding its fate.
fn submission_history(run: &str) -> Vec<Record> {
    let submission_id = format!("sub-{run}");
    (0..40)
        .map(|_| {
            Record::Event(Event {
                name: "submission_observed".into(),
                run_id: None,
                body: Some(json!({"submission_id": submission_id})),
            })
        })
        .collect()
}

#[tokio::test]
async fn an_open_send_status_cannot_see_a_send_appended_after_its_actor_replied() {
    let _capacity_test = closed_view_load::CAPACITY_TEST.lock().await;
    let m = running_after(true, submission_history("r3")).await;
    let request = send("r3", "k3", None);
    let mut slots = Vec::new();
    for _ in 0..closed_view_load::MAX_BUILDS {
        slots.push(closed_view_load::acquire("test", "test").await);
    }

    let turn = Arc::new(());
    let mut poll = std::pin::pin!(crate::store_reads::turn::giving_back(
        turn.clone(),
        m.served(&request),
    ));
    assert!(futures::poll!(&mut poll).is_pending());
    assert_eq!(
        Arc::strong_count(&turn),
        1,
        "the poll reached the actor's queue"
    );
    // A second read from the same actor follows the first. Its reply proves the actor has already
    // handled the first request, and that this lookup needs the stored log.
    let StoreReadOutcome::Stored {
        position: before, ..
    } = m.ask_actor(request.clone()).await
    else {
        panic!("the actor should send the historical lookup to storage");
    };
    assert!(futures::poll!(&mut poll).is_pending());

    let sent = broca_test_support::wait_for(
        "the actor to append while the read waits for a slot",
        m.send_keyed("r3", "later", SendKey::SendId("k3".into())),
        || format!("actor slot: {:?}", m.registry.slot_state(&m.key)),
    )
    .await;
    assert!(matches!(sent, SendOutcome::Pending { .. }), "{sent:?}");
    let after = Session::stored_position(&m.backend(), &m.addr(), &deployment_key())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((after.version, after.log), (before.version, before.log));
    assert!(after.len > before.len);
    drop(slots);

    assert!(matches!(
        poll.await,
        StoreReadReply::SendStatus(Err(crate::serve::ServeError::UnknownSend))
    ));
    let later: Value = serde_json::from_slice(&bytes(m.served(&request).await)).unwrap();
    assert_eq!(later["state"], "pending", "{later}");
}

#[tokio::test]
async fn an_open_send_status_finds_a_sealed_empty_key_in_its_deletion_generation() {
    let m = module(vec![text_step("a1", "one"), text_step("a2", "two")]).await;
    let mut writer = Session::create(m.backend(), m.addr(), m.triple(), &deployment_key(), false)
        .await
        .unwrap();
    // The first deletion at an address assigns generation one. An empty send key has no send-id
    // index entry, so the status lookup must be able to recreate its original run id.
    const GENERATION: u64 = 1;
    let run = crate::send_fate::generation_keyed_run_id(writer.head(), "", GENERATION);
    writer
        .append(&submission_history(&run.0), true)
        .await
        .unwrap();
    writer.close().await.unwrap();
    expired::write(
        &StorageClass::Ephemeral.store_root(&m.dir),
        &m.addr(),
        &keys::random_id(),
        expired::Marker {
            format: 1,
            triple: m.triple(),
            expired_at_ms: 100,
            seq: 0,
            next_tag: 1,
            next_notice_seq: 1,
            runs: vec![],
            history_version: None,
            policy_deleted: None,
            deleted_at_ms: None,
        },
        keys::Cipher::XChaCha20Poly1305,
        &deployment_key(),
    )
    .unwrap();

    active(
        m.send_keyed(&run.0, "hello", SendKey::SendId(String::new()))
            .await,
    );
    m.gate.notify_one();
    m.ended(&run.0, "completed").await;
    active(m.send("r2", "again").await);
    m.gate.notify_one();
    m.ended("r2", "completed").await;
    m.close().await;
    let mut writer = m.writer().await;
    writer.seal(None, SEALED_MS).await.unwrap();
    writer.close().await.unwrap();
    expired::raise_forgotten(&StorageClass::Ephemeral.store_root(&m.dir), GENERATION + 1).unwrap();
    let _actor = m.registry.actor_for(&m.key).await.unwrap();

    let request = StoreReadRequest::SendStatus {
        assigned: None,
        send_id: String::new(),
        principal: None,
        include_replaced: false,
        recheck_access: false,
    };
    let StoreReadOutcome::Stored {
        deletion_generation,
        ..
    } = m.ask_actor(request.clone()).await
    else {
        panic!("the actor should send the sealed lookup to storage");
    };
    assert_eq!(deletion_generation, GENERATION);
    let before = loads(&m);
    let reply: Value = serde_json::from_slice(&bytes(m.served(&request).await)).unwrap();
    assert_eq!(reply["state"], "finished", "{reply}");
    assert_eq!(reply["run_id"], run.0, "{reply}");
    assert_eq!(
        loads(&m),
        before,
        "the actor's request was answered from its ledger"
    );
}
