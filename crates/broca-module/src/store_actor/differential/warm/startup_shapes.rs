use super::*;
use broca_test_support::LogCapture;

#[tokio::test]
async fn startup_request_shape_warm_spends_its_budget_on_the_newest_idle_heads() {
    let dir = scratch();
    let config = warmable();
    let sent = Arc::default();
    let now = crate::actor::epoch_ms();
    let steps = (0..29)
        .map(|index| attempted_step("answer", "done", now - 29 + index))
        .collect();
    let original = registry_at(&dir, false, Some(&config), steps, &sent, Cipher::None).await;
    let mut newest = Vec::new();
    let mut newest_key = None;
    for index in 0..29 {
        let key = BindIdentity::new(dir.join("project"), "store-actor", format!("head-{index}"));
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
            .route_submission_with_order(
                &key,
                RunId("seed".into()),
                req,
                RunKind::FreshOrResume,
                SendKey::Minted,
                false,
                broca_protocol::Delivery::Queue,
                None,
                None,
                None,
                None,
                Some("head".into()),
                false,
                None,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, SendOutcome::Active { .. }), "{outcome:?}");
        broca_test_support::wait_until("the seed run ends", || async {
            match original.route_status(&key).await {
                Ok(LineageStatus::Idle) => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        let address = broca_core::session_addr(&key);
        newest.push(address);
        newest_key = Some(key);
    }
    assert!(original.stop_and_seal().await);
    let reboot = registry_at(&dir, false, Some(&config), Vec::new(), &sent, Cipher::None).await;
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
    newest.reverse();
    assert_eq!(chosen, &newest[..24]);

    let runtime = reboot.store_runtime().unwrap();
    let view = runtime
        .current_view(&newest_key.unwrap())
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
