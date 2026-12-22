use super::*;
use broca_protocol::{
    frozen_applied_service_tier, frozen_requested_service_tier, frozen_service_tier,
    LogicalServiceTier,
};
use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, LOGICAL_SERVICE_TIER_FEATURE};

#[test]
fn logical_service_tier_reader_reopens_a_v15_mixed_history() {
    let runs = [
        (
            "legacy-flex",
            r#"{"wire_mode":"flex","wire_model_id":"model-flex"}"#,
            None,
            None,
            "standard",
        ),
        (
            "legacy-google",
            r#"{"service_tier":"priority","wire_model_id":"gemini"}"#,
            None,
            None,
            "fast",
        ),
        (
            "logical-flex",
            r#"{"service_tier_applied":"flex","service_tier_requested":"flex","wire_mode":"flex","wire_model_id":"model-flex"}"#,
            Some("flex"),
            Some("flex"),
            "flex",
        ),
        (
            "logical-google",
            r#"{"service_tier":"priority","service_tier_applied":"priority","service_tier_requested":"priority","wire_model_id":"gemini"}"#,
            Some("priority"),
            Some("priority"),
            "priority",
        ),
        (
            "future-applied",
            r#"{"service_tier_applied":"future-tier","wire_mode":"flex","wire_model_id":"model-flex"}"#,
            None,
            Some("future-tier"),
            "future-tier",
        ),
    ];

    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let floor = root.0.join(FEATURE_FLOOR_FILENAME);
        let key = DeploymentKey::new(7, &[42; 32]).creating(Cipher::XChaCha20Poly1305);
        let setup_key = key.setup_key_for(key.new_sessions()).unwrap();
        let setup = SetupStore::new(&store, &setup_key);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        for (run_id, render, _, applied, _) in runs {
            if applied.is_some() && !store.has_feature(LOGICAL_SERVICE_TIER_FEATURE).unwrap() {
                session.require_logical_service_tier().await.unwrap();
                assert!(read_floor(&floor)
                    .unwrap()
                    .contains(LOGICAL_SERVICE_TIER_FEATURE));
                assert!(session
                    .head()
                    .features
                    .iter()
                    .any(|name| name == LOGICAL_SERVICE_TIER_FEATURE));
            }
            let (part, _) = setup
                .put(PartKind::RenderConfig, render.as_bytes())
                .await
                .unwrap();
            let mut start = fixture_run_start(vec![part]);
            start.run_id = run_id.into();
            session
                .append(
                    &[
                        Record::RunStart(Box::new(start)),
                        Record::RunEnd(RunEnd {
                            run_id: run_id.into(),
                            reason: RunFinishReason::Completed,
                            usage: None,
                            ts_ms: None,
                            retries_used: 0,
                            interrupt_reason: None,
                            error: None,
                        }),
                    ],
                    true,
                )
                .await
                .unwrap();
            assert_eq!(
                read_floor(&floor)
                    .unwrap()
                    .contains(LOGICAL_SERVICE_TIER_FEATURE),
                applied.is_some(),
                "{run_id}"
            );
        }
        drop(session);

        let saved_floor = std::fs::read(&floor).unwrap();
        let reader = Session::view(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(reader
            .head()
            .features
            .iter()
            .any(|name| name == LOGICAL_SERVICE_TIER_FEATURE));
        for (run_id, render, requested, applied, recovered) in runs {
            let start = reader.find_run_start(run_id).await.unwrap().unwrap();
            let bytes = setup.get(&start.setup[0]).await.unwrap();
            assert_eq!(&*bytes, render.as_bytes(), "{run_id}");
            let render = start
                .render_config(serde_json::from_slice(&bytes).unwrap())
                .unwrap();
            assert_eq!(
                frozen_requested_service_tier(&render),
                requested,
                "{run_id}"
            );
            assert_eq!(frozen_applied_service_tier(&render), applied, "{run_id}");
            assert_eq!(frozen_service_tier(&render), recovered, "{run_id}");
            if run_id == "future-applied" {
                assert_eq!(
                    LogicalServiceTier::parse(frozen_service_tier(&render)),
                    None
                );
            }
        }
        assert_eq!(std::fs::read(&floor).unwrap(), saved_floor);
    });
}
