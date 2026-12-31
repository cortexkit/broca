use super::*;
use broca_protocol::{
    frozen_applied_service_tier, frozen_requested_service_tier, frozen_service_tier,
    LogicalServiceTier,
};
use broca_records::floor::{read_floor, FEATURE_FLOOR_FILENAME, LOGICAL_SERVICE_TIER_FEATURE};

#[test]
fn restore_covers_the_named_service_tier_even_without_a_spending_request() {
    use crate::session::restore::{check, restore, Finding, Restored};
    use broca_records::floor::{FORMAT_FLOOR_FILENAME, ROUTING_ADMISSION_FEATURE};
    use std::fs;

    block_on(async {
        for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
            for missing_name in [false, true] {
                let live = Root::new();
                let store = LocalBackend::new(&live.0);
                let key = DeploymentKey::new(7, &[42; 32]).creating(cipher);
                let mut session = Session::create(&store, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                session.require_logical_service_tier().await.unwrap();
                assert!(session.head().names(LOGICAL_SERVICE_TIER_FEATURE));
                assert!(!session.head().names(ROUTING_ADMISSION_FEATURE));
                session.close().await.unwrap();
                let before = store.read_stored_head(&addr()).unwrap().unwrap();
                drop(store);

                let copy = Root::new();
                fs::rename(&live.0, &copy.0).unwrap();
                let named = copy.0.join(FEATURE_FLOOR_FILENAME);
                let numeric = copy.0.join(FORMAT_FLOOR_FILENAME);
                if missing_name {
                    fs::remove_file(&named).unwrap();
                } else {
                    fs::remove_file(&numeric).unwrap();
                }
                let store = LocalBackend::new(&copy.0);
                let finding = check(&store, &addr(), &key).await.unwrap();
                let result = restore(&store, &addr(), &key, 200).await.unwrap();
                assert!(
                    matches!(finding, Some(Finding::Lacks(_))),
                    "{cipher:?} missing_name={missing_name}: {finding:?}, {result:?}"
                );
                assert!(matches!(
                    result,
                    Restored::Repaired {
                        written: None,
                        cut: None,
                        ..
                    }
                ));
                assert_eq!(store.read_stored_head(&addr()).unwrap().unwrap(), before);
                assert_eq!(check(&store, &addr(), &key).await.unwrap(), None);
                assert!(read_floor(&named)
                    .unwrap()
                    .contains(LOGICAL_SERVICE_TIER_FEATURE));
                assert!(!read_floor(&named)
                    .unwrap()
                    .contains(ROUTING_ADMISSION_FEATURE));
                let floor: serde_json::Value =
                    serde_json::from_slice(&fs::read(&numeric).unwrap()).unwrap();
                assert_eq!(floor["floors"]["sessions"], 15);
            }
        }
    });
}

#[test]
fn restore_does_not_assign_a_number_to_an_unknown_session_format() {
    use crate::session::restore::{check, restore, Finding, RestoreError, Restored};
    use broca_records::floor::FORMAT_FLOOR_FILENAME;
    use std::fs;

    block_on(async {
        let live = Root::new();
        let store = LocalBackend::new(&live.0);
        let key = DeploymentKey::new(7, &[42; 32]);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.require_logical_service_tier().await.unwrap();
        session.close().await.unwrap();
        let (bytes, version) = store.read_stored_head(&addr()).unwrap().unwrap();
        let (mut head, cipher) = crate::head::open(&bytes, &key).unwrap();
        head.features.push("record-fields/v999".into());
        store
            .write_head(
                &addr(),
                &crate::head::seal(&head, &cipher),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();
        let before = store.read_stored_head(&addr()).unwrap().unwrap();
        let numeric = live.0.join(FORMAT_FLOOR_FILENAME);
        fs::remove_file(&numeric).unwrap();
        let names = read_floor(&live.0.join(FEATURE_FLOOR_FILENAME)).unwrap();
        assert!(
            matches!(check(&store, &addr(), &key).await.unwrap(), Some(Finding::Refused(reason)) if reason.contains("unsupported session format"))
        );
        assert!(
            matches!(restore(&store, &addr(), &key, 200).await.unwrap(), Restored::Refused { reason } if reason.contains("unsupported session format"))
        );
        assert!(!numeric.try_exists().unwrap());
        assert_eq!(
            names,
            read_floor(&live.0.join(FEATURE_FLOOR_FILENAME)).unwrap()
        );
        assert_eq!(before, store.read_stored_head(&addr()).unwrap().unwrap());

        // The newest head lacks its log, and the one before it comes from a newer program. The
        // healthy one before that would lose what the newer program wrote.
        head.features.pop();
        head.open_log.as_mut().unwrap().change = crate::codec::Id128([0xAB; 16]);
        store
            .write_head(
                &addr(),
                &crate::head::seal(&head, &cipher),
                Some(version + 1),
                version + 2,
            )
            .await
            .unwrap();
        let before = store.read_stored_head(&addr()).unwrap().unwrap();
        assert!(matches!(
            check(&store, &addr(), &key).await.unwrap(),
            Some(Finding::Lacks(_))
        ));
        assert!(matches!(
            restore(&store, &addr(), &key, 200).await,
            Err(RestoreError::UnsupportedFormat)
        ));
        assert_eq!(before, store.read_stored_head(&addr()).unwrap().unwrap());
    });
}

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
