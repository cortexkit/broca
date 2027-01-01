use super::*;
use broca_records::session_storage::StorageClass;
use broca_session_store::{backend::SessionAddr, record::Record, session::Session};

#[tokio::test]
async fn marked_warming_refuses_idle_and_manual_warms_and_arms_no_timer() {
    let dir = scratch();
    let config = warmable();
    let sent = Arc::default();
    let (registry, ordinary) =
        an_automatic_session(&dir, &sent, crate::actor::epoch_ms(), Some("head")).await;
    assert!(registry.stop_and_seal().await);
    let reboot = registry_at(&dir, true, Some(&config), Vec::new(), &sent, Cipher::None).await;
    let runtime = reboot.store_runtime().unwrap();
    let mut template = runtime
        .current_view(&ordinary)
        .await
        .unwrap()
        .unwrap()
        .ledger_tail_until(|record| matches!(record, Record::RunStart(_)))
        .await
        .unwrap();
    template.reverse();
    let class = runtime.class_of(&ordinary).unwrap().unwrap();
    assert_eq!(class, StorageClass::Durable);
    let mut keys = Vec::new();
    for (name, finished) in [("marked-finished", true), ("marked-unfinished", false)] {
        let key = BindIdentity::new(&ordinary.project_root, &ordinary.harness, name);
        let addr = SessionAddr(broca_core::session_addr(&key));
        let mut session = Session::create(
            runtime.backend(class),
            addr.clone(),
            crate::store_open::triple(&key),
            runtime.deployment(),
            false,
        )
        .await
        .unwrap();
        for (_, record) in &template {
            let record = match record {
                Record::RunStart(start) => {
                    let mut start = start.clone();
                    start.refuse_spend_limit = Some(true);
                    Record::RunStart(start)
                }
                Record::RunEnd(_) if !finished => break,
                Record::WriterOpened(_) | Record::Billed(_) => continue,
                record => record.clone(),
            };
            session.append(&[record], true).await.unwrap();
        }
        assert_eq!(
            session.operations.run.as_ref().unwrap().finished.is_some(),
            finished
        );
        assert!(session.operations.last_cache_send.is_some());
        let before = session.next_seq();
        session.close().await.unwrap();
        crate::store_open::recovery::register_candidate(&class.store_root(&dir), &addr).unwrap();
        keys.push((key, addr, before, finished));
    }

    let sweep = reboot.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    assert_eq!(sweep.warm_armed, 1, "{sweep:?}");
    let due = reboot.handle().idle_warm_due_ms(&ordinary).unwrap();
    reboot.handle().stop_idle_warm(&ordinary, "real_run");
    open_actor(&reboot, &ordinary).await;
    assert_eq!(reboot.handle().idle_warm_due_ms(&ordinary), Some(due));

    let expected = crate::store_actor::unserved("session.warm");
    for (key, _, _, finished) in &keys {
        if *finished {
            assert!(reboot.slot_state(key).is_none());
        }
        assert!(!reboot.handle().has_idle_warm(key));
        open_actor(&reboot, key).await;
        assert!(!reboot.handle().has_idle_warm(key));
        let manual = reboot.route_warm(key, None).await.unwrap();
        assert!(matches!(manual, WarmOutcome::Error(msg) if msg == expected));

        // A timer command already in the mailbox must also send nothing.
        let actor = reboot
            .actor_for_mode(key, None, None, true, None)
            .await
            .unwrap();
        let (reply, result) = tokio::sync::oneshot::channel();
        assert!(actor
            .send(crate::actor::LineageCmd::Warm {
                lineage_id: None,
                idle_auto: true,
                reply
            })
            .await
            .is_ok());
        assert!(matches!(result.await.unwrap(), WarmOutcome::Error(msg) if msg == expected));
        assert!(!reboot.handle().has_idle_warm(key));
    }
    assert!(sent.lock().unwrap().is_empty());
    assert!(reboot.stop_and_seal().await);
    for (key, addr, before, finished) in keys {
        let view = Session::view(
            runtime.backend(class),
            addr,
            &crate::store_open::triple(&key),
            runtime.deployment(),
        )
        .await
        .unwrap();
        let tail = view
            .ledger_tail_until(|record| matches!(record, Record::RunStart(_)))
            .await
            .unwrap();
        if finished {
            assert!(tail
                .iter()
                .all(|(seq, record)| *seq < before || matches!(record, Record::WriterOpened(_))));
        } else {
            // Opening can append the missing RunEnd without sending a cache-warm request.
            assert_eq!(
                view.operations.run.as_ref().unwrap().finished,
                Some(broca_protocol::RunFinishReason::Completed)
            );
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}
