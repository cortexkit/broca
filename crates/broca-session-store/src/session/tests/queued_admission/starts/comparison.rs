use super::*;
use crate::session::compare_queued_start;

cipher_tests!(
    queued_start_added_base_needs_a_distinct_wire_id,
    queued_start_comparison_does_not_widen_preflight,
);

#[test]
fn queued_start_compares_the_applied_level_without_a_pause() {
    let part = PartRef {
        kind: PartKind::RenderConfig,
        digest: crate::setup::digest(b"render already read"),
    };
    for (id, marker) in [(RUN, None), (NEXT, Some(NEXT))] {
        for tier in [
            Some("standard"),
            Some("fast"),
            Some("ultrafast"),
            Some("priority"),
            Some("flex"),
            Some("spot"),
            None,
        ] {
            let mut saved = question(id);
            let params = saved["admission"]["params"].as_object_mut().unwrap();
            if let Some(tier) = tier {
                params.insert("service_tier".into(), json!(tier));
            } else {
                params.remove("service_tier");
            }
            let mut operations = Operations::default();
            operations.apply(&opted_in()).unwrap();
            operations
                .apply(&with_question(saved.clone(), None))
                .unwrap();
            let pending = &operations.queue[0];
            let start = start(&saved, &part, marker);
            let mut render = render();
            render["service_tier_applied"] = json!(tier.unwrap_or("flex"));
            assert!(
                compare_queued_start(&start, pending, &render).is_ok(),
                "{id}, {tier:?}"
            );

            render["service_tier_applied"] =
                json!(if tier == Some("spot") { "flex" } else { "spot" });
            let result = compare_queued_start(&start, pending, &render);
            if tier.is_some() {
                assert!(
                    matches!(
                        result,
                        Err(SessionError::QueuedAdmissionRefused(
                            "routing request does not match the frozen service tier"
                        ))
                    ),
                    "{id}, {tier:?}"
                );
            } else {
                assert!(result.is_ok(), "{id} has no saved level");
            }
        }
    }
}

fn queued_start_added_base_needs_a_distinct_wire_id(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let mut saved = question(NEXT);
        saved["admission"]
            .as_object_mut()
            .unwrap()
            .remove("base_wire_model_id");
        save_replacement(&mut session, &saved).await;
        let mut admitted = saved.clone();
        admitted["admission"]["base_wire_model_id"] = json!("fixture-base-model");
        let close = Record::Pause(pause(NEXT, &admitted));
        let mut rendered = render();
        let part = setup(&store, &key, cipher, &rendered).await;
        let matching = start(&saved, &part, Some(NEXT));

        rendered["wire_model_id"] = admitted["admission"]["base_wire_model_id"].clone();
        let same_wire = setup(&store, &key, cipher, &rendered).await;
        let mut changed = matching.clone();
        changed.setup = vec![same_wire];
        assert_append_refused(
            &mut session,
            &root,
            &[Record::RunStart(changed), close.clone()],
            "routing pause does not preserve the current account question",
        )
        .await;

        session
            .append(&[Record::RunStart(matching), close], true)
            .await
            .unwrap();
        assert!(session.operations.queue.is_empty());
    });
}

fn queued_start_comparison_does_not_widen_preflight(cipher: Cipher) {
    block_on(async {
        for id in [None, Some(RUN), Some(NEXT)] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let mut session = Session::create(&store, addr(), triple(), &key, false)
                .await
                .unwrap();
            let saved = question(id.unwrap_or(RUN));
            if id.is_some() {
                session
                    .append(&[opted_in(), with_question(saved.clone(), None)], true)
                    .await
                    .unwrap();
            } else {
                session.append(&[queued(SUBMISSION)], true).await.unwrap();
            }
            let rendered = render();
            let part = setup(&store, &key, cipher, &rendered).await;
            let mut start = start(&saved, &part, None);
            start.route_decision_id = None;
            assert!(compare_queued_start(&start, &session.operations.queue[0], &rendered).is_err());

            // The store only compares the saved question to a marked start and its pause.
            let mut batch = vec![Record::RunStart(start)];
            match id {
                Some(RUN) => batch.push(Record::Pause(pause(RUN, &saved))),
                Some(NEXT) => batch.push(end(RunFinishReason::Cancelled)),
                None => {}
                _ => unreachable!(),
            }
            session.append(&batch, true).await.unwrap();
            assert!(session.operations.queue.is_empty());
        }
    });
}
