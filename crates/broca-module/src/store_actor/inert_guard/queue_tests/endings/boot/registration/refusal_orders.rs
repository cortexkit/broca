use super::*;

#[tokio::test]
async fn refusal_order_recovery_index_keeps_each_guard_and_retires_an_ordinary_join() {
    let disk = DiskRig::new(false).await;
    let mut keys = Vec::new();
    for (name, marked, selected, stored_only, deadline) in [
        ("mode", true, false, false, false),
        ("selection", false, true, false, false),
        ("stored-only", true, false, true, false),
        ("ordinary-join", false, false, false, false),
        ("ordinary-deadline", true, false, false, true),
    ] {
        let (_, mut actor) = Rig::new(Cipher::None).await;
        let mut records = if !marked && !selected {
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
        let order =
            (stored_only || (!marked && !selected)).then(|| json!({"modes":["tool_result"]}));
        let mut pending = queued(&mut actor, MARKED, marked, order);
        if selected {
            let Record::QueuedSend(send) = &mut pending[0] else {
                unreachable!()
            };
            send.delivery = Some("selected_turn".into());
            send.replaces_send_id = Some("prior-send".into());
            let mut request = send.request.as_ref().unwrap().parse();
            request["service_tier_level"] = Value::Null;
            send.request = Some(request.into());
        }
        records.extend(pending);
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
        keys.push((key, marked || selected));
    }

    // Retirement is a decision about members of a complete index, not about a rebuild's scan.
    recovery_index::complete(&CLASS.store_root(&disk.root.0)).unwrap();
    let registry = disk.registry();
    let first = sweep(&registry).await;
    assert_eq!(first.inspected, keys.len(), "{first:?}");
    assert_eq!(first.retired, 1, "{first:?}");
    for (key, held) in &keys {
        assert_eq!(disk.registered(key), *held, "{}", key.session);
        if *held {
            let actor = registry.actor_for(key).await.unwrap();
            actor_idle(&actor).await;
        }
    }
    assert!(registry.stop_and_seal().await);
    for (key, held) in &keys {
        assert_eq!(disk.registered(key), *held, "{}", key.session);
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
    assert_eq!(second.inspected, keys.len() - 1, "{second:?}");
    assert_eq!(second.retired, 0, "{second:?}");
    assert!(reboot.stop_and_seal().await);
    for (key, held) in &keys {
        assert_eq!(disk.registered(key), *held, "{}", key.session);
    }
    assert!(disk.runner.provider.inner.calls().is_empty());
    assert!(disk.runner.rebuild_points.lock().unwrap().is_empty());
}
