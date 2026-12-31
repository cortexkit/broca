use super::*;
use broca_test_support::LogCapture;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_request_shape_warm_spends_its_budget_on_the_newest_idle_heads() {
    let dir = scratch();
    let config = warmable();
    let sent = Arc::default();
    let now = crate::actor::epoch_ms();
    let keys: Vec<_> = (0..29)
        .map(|index| BindIdentity::new(dir.join("project"), "store-actor", format!("head-{index}")))
        .collect();
    let addresses: Vec<_> = keys.iter().map(broca_core::session_addr).collect();
    let mut small_heads: Vec<_> = (0..26).collect();
    small_heads.sort_by_key(|&i| &addresses[i]);
    let [tie_first, tie_second] = [small_heads[0], small_heads[1]];
    // Twenty-three heads are newer than the two tied heads, so only one of the tie fits.
    let mut offsets = (0..29).filter(|i| ![4, 5].contains(i));
    let times: Vec<_> = (0..keys.len())
        .map(|i| {
            now - 29
                + if [tie_first, tie_second].contains(&i) {
                    5
                } else {
                    offsets.next().unwrap()
                }
        })
        .collect();
    let steps = times
        .iter()
        .map(|&time| attempted_step("answer", "done", time))
        .collect();
    let original = registry_at(&dir, false, Some(&config), steps, &sent, Cipher::None).await;
    for (index, key) in keys.iter().enumerate() {
        let mut req = request("hello");
        req.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
        if index >= 26 {
            let text = "synthetic history ".repeat(155);
            req.input = (0..780)
                .map(|row| {
                    let role = if row % 2 == 0 {
                        broca_protocol::Role::User
                    } else {
                        broca_protocol::Role::Assistant
                    };
                    broca_protocol::Message::new(
                        role,
                        vec![broca_protocol::ContentBlock::Text {
                            text: format!("{row}: {text}").into(),
                        }],
                    )
                })
                .collect();
        }
        let outcome = original
            .route_submission(
                key,
                crate::session_cmd::ActorSend {
                    opening_agent_id: None,
                    list_wait: Default::default(),
                    session_class: Some("head".into()),
                    retention: None,
                    stop_sequences_named: false,
                    conversation_key: None,
                    title: None,
                    run_id: Some(RunId("seed".into())),
                    request: Box::new(req),
                    kind: RunKind::FreshOrResume,
                    key: SendKey::Minted,
                    skip_materialization: false,
                    delivery: broca_protocol::Delivery::Queue,
                    plan: None,
                    order: None,
                },
            )
            .await
            .unwrap();
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        broca_test_support::wait_until("the seed run ends", || async {
            match original.route_status(key).await {
                Ok(LineageStatus::Idle) => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
    }
    assert!(original.stop_and_seal().await);
    let reboot = registry_at(&dir, false, Some(&config), Vec::new(), &sent, Cipher::None).await;
    #[cfg(feature = "test-clock")]
    let mut sweep =
        sweep_with_first_tied_head_blocked(&reboot, &addresses[tie_first], &addresses[tie_second])
            .await;
    #[cfg(not(feature = "test-clock"))]
    let mut sweep = reboot.recover_store_crash_orphans().await.unwrap();
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    // The warm task inherits this span. A process-wide observer would also see
    // other registries reporting their own recovery passes in parallel tests.
    let capture = LogCapture::new();
    let pass = capture
        .in_scope(|| reboot.start_recovery_shape_warm(&mut sweep))
        .unwrap();
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, pass)
        .await
        .unwrap()
        .unwrap();
    let events: Vec<_> = capture
        .events()
        .into_iter()
        .filter(|event| event.target == "lifecycle")
        .collect();
    let [event] = events.as_slice() else {
        panic!("expected one warm-pass summary, got {events:?}");
    };
    eprintln!("synthetic startup shape pass: {:?}", event.fields);
    assert_eq!(event.fields["eligible"], "29");
    assert_eq!(event.fields["ready"], "24");
    assert_eq!(event.fields["skipped_budget"], "5");
    let chosen: Vec<String> = serde_json::from_str(&event.fields["chosen"]).unwrap();
    let mut newest: Vec<_> = addresses.iter().zip(times).collect();
    newest.sort_by(|(a, ta), (b, tb)| tb.cmp(ta).then_with(|| a.cmp(b)));
    assert_eq!(
        chosen,
        newest[..24]
            .iter()
            .map(|(address, _)| (*address).clone())
            .collect::<Vec<_>>()
    );
    assert_eq!(chosen.last(), Some(&addresses[tie_first]));
    assert!(!chosen.contains(&addresses[tie_second]));

    let runtime = reboot.store_runtime().unwrap();
    let view = runtime
        .current_view(keys.last().unwrap())
        .await
        .unwrap()
        .unwrap();
    let (seq, attempt) = view
        .records_from(0)
        .await
        .unwrap()
        .into_iter()
        .find_map(|(seq, record)| match record {
            broca_session_store::record::Record::Attempt(attempt) => Some((seq, attempt)),
            _ => None,
        })
        .unwrap();
    let digest = broca_session_store::codec::hex(&attempt.request_body_sha256.0);
    let cached = runtime
        .restart_shapes
        .for_session(view.head().incarnation.0)
        .get_with_history(&digest, Some(seq))
        .unwrap();
    assert_eq!(cached.shape.messages.len(), 780);
    eprintln!(
        "large head: shape_owned_bytes={} render_config_bytes={}",
        cached.shape.owned_bytes(),
        cached.history.unwrap().render_config.get().len(),
    );
    assert!(reboot.stop_and_seal().await);
    std::fs::remove_dir_all(dir).unwrap();
}

#[cfg(feature = "test-clock")]
async fn sweep_with_first_tied_head_blocked(
    registry: &LineageRegistry,
    first: &str,
    second: &str,
) -> crate::store_open::recovery::StoreRecoverySweep {
    let runtime = registry.store_runtime().unwrap();
    let (release, latch) = std::sync::mpsc::channel::<()>();
    let latch = Mutex::new(latch);
    let first = first.to_owned();
    assert!(runtime
        .recovery_head_read_hook
        .set(Box::new(move |addr| {
            if addr.0 == first {
                let _ = latch.lock().unwrap().recv();
            }
        }))
        .is_ok());
    let logs = LogCapture::new();
    let registry = registry.clone();
    let sweep = tokio::spawn(
        logs.scope_future(async move { registry.recover_store_crash_orphans().await.unwrap() }),
    );
    broca_test_support::wait_until(
        "the second tied head to finish before the first",
        || async {
            logs.events()
                .iter()
                .any(|event| {
                    event.message() == "store session recovery finished"
                        && event
                            .fields
                            .get("session")
                            .is_some_and(|session| session == second)
                })
                .then_some(())
                .ok_or_else(|| "the second tied head has not finished".into())
        },
    )
    .await;
    release.send(()).unwrap();
    sweep.await.unwrap()
}
