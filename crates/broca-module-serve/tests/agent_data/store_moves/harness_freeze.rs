use super::*;
use broca_session_store::record::{HarnessFrozen, Record};

#[tokio::test]
async fn harness_freeze_refuses_real_prepare_even_when_closed_or_sealed() {
    assert_real_prepare_refuses_harness_freeze(Cipher::XChaCha20Poly1305).await;
}

#[tokio::test]
async fn plain_harness_freeze_refuses_real_prepare_even_when_closed_or_sealed() {
    assert_real_prepare_refuses_harness_freeze(Cipher::None).await;
}

async fn assert_real_prepare_refuses_harness_freeze(cipher: Cipher) {
    let door = Arc::new(FakeDoor::default());
    let source = rig(
        root("store-harness-frozen"),
        door.clone(),
        DeploymentKey::new(7, &[4; 32]).creating(cipher),
    )
    .await;
    let mut from = Wire::new(&source, entorhinal(), true).await;
    let runtime = source.registry.store_runtime().unwrap();
    for (name, class, sealed) in [
        ("closed", StorageClass::Durable, false),
        ("sealed", StorageClass::Durable, true),
        ("ephemeral", StorageClass::Ephemeral, false),
    ] {
        let session = source.session(name);
        store_session_in(&source, &session, true, false, class).await;
        let addr = SessionAddr(broca_core::session_addr(&session));
        broca_core::SessionRefIndex::record_session(source.index.as_ref(), &addr.0, &session)
            .unwrap();
        let backend = LocalBackend::for_state_root(class.store_root(&source.root), &source.root);
        let mut writer = Session::load(
            &backend,
            addr.clone(),
            &triple(&session),
            runtime.deployment(),
        )
        .await
        .unwrap();
        writer
            .append(
                &[Record::HarnessFrozen(HarnessFrozen {
                    move_id: "harness-move".into(),
                    request_key: "freeze-request".into(),
                })],
                true,
            )
            .await
            .unwrap();
        if sealed {
            writer.seal(None, 1_000).await.unwrap();
            assert!(writer
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .all(|(_, record)| { !matches!(record, Record::HarnessFrozen(_)) }));
        }
        writer.close().await.unwrap();

        let params = source.params(CUT, std::slice::from_ref(&session));
        let busy = from
            .call("busy", json!({"refs":params["refs"]}))
            .await
            .unwrap();
        assert_eq!(busy["refs"][0]["state"], "busy", "{name}: {busy}");
        assert_eq!(busy["refs"][0]["reason_code"], "moving", "{name}: {busy}");
        let before = Session::stored_position(&backend, &addr, runtime.deployment())
            .await
            .unwrap();
        let error = assert_code(from.call("prepare", params).await, "busy");
        assert_eq!(
            error["detail"]["refs"][0]["reason_code"], "moving",
            "{name}: {error}"
        );
        let message = error["message"].as_str().unwrap();
        assert!(message.contains("harness"), "{name}: {error}");
        assert!(!source.fence(&session).with_extension("moving").exists());
        assert!(!source
            .root
            .join("session-store-moves/streams")
            .join(&addr.0)
            .exists());
        assert_eq!(
            Session::stored_position(&backend, &addr, runtime.deployment())
                .await
                .unwrap(),
            before
        );
    }
    assert!(!broca_module::cut_state::CutStore::new(&source.root)
        .path(CUT)
        .exists());
    assert_eq!(door.calls.load(Ordering::SeqCst), 0);

    let control = source.session("unfrozen");
    seed(&source, &control, true).await;
    let params = source.params(CUT, &[control]);
    let idle = from
        .call("busy", json!({"refs":params["refs"]}))
        .await
        .unwrap();
    assert_eq!(idle["refs"][0]["state"], "idle", "{idle}");
    from.call("prepare", params).await.unwrap();
    assert!(door.calls.load(Ordering::SeqCst) > 0);
}
