//! The stand-in provider supplies what admission froze, including a request
//! that asked for Fast but stayed at Standard. Only the applied level counts.

use super::*;

cipher_tests!(applied_priority_opens_one_view_before_the_changed_request);

async fn applied_priority_opens_one_view_before_the_changed_request(
    cipher: broca_session_store::keys::Cipher,
) {
    let script = (1..=6)
        .map(|i| store::text_step(&format!("a{i}"), &format!("answer-{i}")))
        .collect();
    let (pair, compactor) = compacting_pair_in(script, false, cipher).await;
    let plan = compacting_plan();
    let mut previous = 0;
    for (i, (model, requested, applied, causes)) in [
        ("m", None, "standard", &[][..]),
        ("m", Some("fast"), "fast", &["tier_change"][..]),
        ("m", Some("fast"), "fast", &[][..]),
        ("m", None, "standard", &["tier_change"][..]),
        ("m", Some("fast"), "standard", &[][..]),
        (
            "another",
            Some("fast"),
            "fast",
            &["model_change", "tier_change"][..],
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let run = format!("r{}", i + 1);
        let mut req = limited(&run);
        req.model = broca_protocol::request::ModelHandle::new("stub", model);
        let mut config =
            serde_json::to_value(broca_provider::families::openai_chat_frozen_config(model))
                .unwrap();
        config["service_tier_applied"] = json!(applied);
        if let Some(asked) = requested {
            config["service_tier_requested"] = json!(asked);
        }
        if applied == "fast" {
            config["service_tier"] = json!("priority");
        }
        *pair.store.next_render_config.lock().unwrap() = Some(config);
        if i == 1 {
            compactor.drop_at_next_ride(2);
        }
        let outcome = pair
            .send(&run, req, (i == 0).then_some(&plan), Delivery::Queue)
            .await;
        assert!(
            matches!(outcome, SendOutcome::Active { .. }),
            "{run} {outcome:?}"
        );
        pair.idle().await;
        let calls = pair.store.provider.inner.calls();
        assert_eq!(calls.len(), i + 1, "{run}");
        let prompt = serde_json::to_string(&calls[i].prompt).unwrap();
        assert!(prompt.contains(&run), "{run} {prompt}");
        assert!(!prompt.contains("answer-1"), "{run} {prompt}");
        let bodies = compactor.bodies.lock().unwrap();
        let rides: Vec<_> = bodies
            .iter()
            .filter(|(method, _)| method == "compaction.ride")
            .collect();
        assert_eq!(
            rides.len(),
            previous + usize::from(!causes.is_empty()),
            "{run} {rides:?}"
        );
        if !causes.is_empty() {
            let body = &rides.last().unwrap().1;
            assert_eq!(body["causes"], json!(causes), "{run} {body}");
            let current = &body["conditions"]["model"];
            assert_eq!(current["model"], model);
            if applied == "standard" {
                assert!(current.get("service_tier").is_none(), "{body}");
            } else {
                assert_eq!(current["service_tier"], applied);
            }
        }
        previous = rides.len();
    }
    assert_eq!(compactor.views(), 1);
    drop(pair.commands);
    let session = pair.served.await.unwrap();
    let records = session.open_log_records().await.unwrap();
    assert_eq!(
        records
            .iter()
            .filter(|(_, r)| matches!(r, Record::ViewApplied(_)))
            .count(),
        1
    );
}
