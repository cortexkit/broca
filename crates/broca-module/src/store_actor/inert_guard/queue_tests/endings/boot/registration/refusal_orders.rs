use super::*;

#[tokio::test]
async fn refusal_order_recovery_index_retires_readable_joins_even_with_refusal_mode() {
    let disk = DiskRig::new(false).await;
    let mut keys = Vec::new();
    for (name, marked, stored_only, deadline) in [
        ("mode", true, false, false),
        ("stored-only", true, true, false),
        ("ordinary-join", false, false, false),
        ("ordinary-deadline", true, false, true),
    ] {
        let (_, mut actor) = Rig::new(Cipher::None).await;
        let mut records = if !marked {
            let id = "sub-floor";
            let mut records = queued(&mut actor, id, true, None);
            records.push(Record::Retraction(
                broca_session_store::record::Retraction {
                    submission_id: id.into(),
                    failure: None,
                    ended: None,
                },
            ));
            records
        } else {
            Vec::new()
        };
        records.extend(queued(
            &mut actor,
            MARKED,
            marked,
            Some(json!({"modes":["tool_result"]})),
        ));
        if deadline {
            records.extend(queued(
                &mut actor,
                ORDINARY,
                false,
                Some(json!({"modes":["tool_result"], "expires_at_ms": 1})),
            ));
        }
        append(&mut actor, &records).await;
        let key = disk.seed(name, &actor, true).await;
        if stored_only {
            let mut session = Session::load(
                disk.runtime.backend(CLASS),
                addr(&key),
                &triple_of(&key),
                disk.runtime.deployment(),
            )
            .await
            .unwrap();
            session.operations.queue[0].refuse_spend_limit = None;
            session.operations.marked_send_count = 0;
            session.seal(None, 1).await.unwrap();
            session.close().await.unwrap();
        }
        assert!(disk.registered(&key));
        keys.push((key, deadline));
    }

    // Retirement is a decision about members of a complete index, not about a rebuild's scan.
    recovery_index::complete(&CLASS.store_root(&disk.root.0)).unwrap();
    let registry = disk.registry();
    let first = sweep(&registry).await;
    assert_eq!(first.inspected, keys.len(), "{first:?}");
    assert_eq!(first.retired, 3, "{first:?}");
    assert_eq!(first.recovered, 1, "{first:?}");
    for (key, deadline) in &keys {
        if *deadline {
            let actor = registry.actor_for(key).await.unwrap();
            actor_idle(&actor).await;
        } else {
            assert!(!disk.registered(key), "{}", key.session);
        }
    }
    assert!(registry.stop_and_seal().await);
    for (key, _) in &keys {
        assert!(!disk.registered(key), "{}", key.session);
        let view = disk.view(key).await;
        assert_eq!(view.operations.queue.len(), 1, "{}", key.session);
        let pending = &view.operations.queue[0];
        assert_eq!(pending.submission_id, MARKED);
        if key.session == "stored-only" {
            assert_eq!(pending.refuse_spend_limit, None);
            assert_eq!(view.operations.marked_send_count, 0);
            assert!(pending.waits_for_run == Some(true));
        }
        if key.session == "ordinary-deadline" {
            let records = view.open_log_records().await.unwrap();
            let reasons: Vec<_> = records
                .iter()
                .filter_map(|(_, record)| match record {
                    Record::SendEnded(end) if end.submission_id == ORDINARY => end.reason.as_ref(),
                    _ => None,
                })
                .collect();
            assert_eq!(reasons, [&json!({"kind":"expired"})]);
        }
    }

    let reboot = disk.registry();
    let second = sweep(&reboot).await;
    assert_eq!(second.inspected, 0, "{second:?}");
    assert_eq!(second.retired, 0, "{second:?}");
    assert!(reboot.stop_and_seal().await);
    assert!(disk.runner.provider.inner.calls().is_empty());
    assert!(disk.runner.rebuild_points.lock().unwrap().is_empty());
}
