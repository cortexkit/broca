use super::{create_in, deployment, key, module, state_root, triple, NoRuns, StoreRuntime};
use crate::store_status::outgoing::{tests::verified_batch, Snapshot};
use broca_protocol::BindPrincipal;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::head;
use broca_session_store::keys::Cipher;
use std::num::NonZeroU128;
use std::sync::Arc;
use std::time::Duration;

#[tokio::test]
async fn both_runtime_start_paths_receive_the_verified_send_snapshot() {
    let root = state_root("runtime-restore-sends");
    let chat = triple(&key(&root, "replaced"));
    let snapshot = Snapshot::new([verified_batch(&chat, &[("displaced", "sender")]).await]);
    let setup = crate::store_open::StoreRuntimeSetup {
        run_index: None,
        state_root: root.clone(),
        outgoing_receipts: Some(Arc::new(snapshot)),
        executor: Arc::new(NoRuns),
        idle_ttl: Duration::from_secs(60),
        import_roots: None,
        omp_agent_folders: Default::default(),
        billing: None,
        run_events: None,
        send_states: None,
        part_folders: Vec::new(),
    };
    for runtime in [
        setup.open_without_key(None, Cipher::None).await.unwrap(),
        setup.open(deployment()).await.unwrap(),
    ] {
        let sender = BindPrincipal::Reserved {
            module_id: "sender".into(),
        };
        assert!(runtime
            .outgoing_receipts()
            .unwrap()
            .select(&chat)
            .unwrap()
            .contains(&sender, "displaced")
            .unwrap());
    }
    broca_test_support::remove_rig_dir(&root);
}

#[tokio::test]
async fn expired_send_checkpoint_renews_a_new_chats_history_without_guarding_send_status() {
    use crate::registry::StoreCreation;
    use crate::serve::{ServeError, ServeHandler};

    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let root = state_root(&format!("expired-exchange-{cipher:?}"));
        let exchange = NonZeroU128::new(9).unwrap();
        let snapshot = Snapshot::for_expired_exchange(exchange);
        let subject = key(&root, "returned-address");
        let expected =
            Snapshot::for_exchange(exchange, []).history_for_creation(&triple(&subject), 0);
        let deploy = deployment().creating(cipher);
        let runtime = StoreRuntime::open(&root, deploy, Arc::new(NoRuns), Duration::from_secs(60))
            .await
            .unwrap()
            .with_outgoing_receipts(snapshot);
        assert!(!runtime.has_outgoing_receipts());
        let runtime = Arc::new(runtime);
        let (opener, registry) = module(&root, runtime.clone());
        let sender = BindPrincipal::Reserved {
            module_id: "sender".into(),
        };
        assert!(matches!(
            registry
                .send_status(&subject, "earlier", Some(&sender))
                .await,
            Err(ServeError::UnknownSend)
        ));

        let actor = registry
            .actor_for_mode(
                &subject,
                None,
                Some("head".into()),
                false,
                Some(StoreCreation::Send),
            )
            .await
            .unwrap();
        let class = runtime.class_of(&subject).unwrap().unwrap();
        let backend = LocalBackend::new(class.store_root(&root));
        let address = SessionAddr(broca_core::session_addr(&subject));
        let (bytes, _) = backend.read_stored_head(&address).unwrap().unwrap();
        let (saved, _) = head::open(&bytes, runtime.deployment()).unwrap();
        assert_eq!(saved.cipher(), cipher);
        assert_eq!(saved.history_identity, Some(expected));
        assert_eq!(runtime.outgoing_receipt_counts(), (0, 0));
        drop(actor);
        assert!(registry.stop_and_seal().await);
        drop((runtime, opener, registry));
        broca_test_support::remove_rig_dir(&root);
    }
}

#[tokio::test]
async fn outgoing_receipts_stay_attached_when_an_actor_reopens() {
    for guarded in [true, false] {
        let root = state_root(if guarded { "guarded" } else { "no-guard" });
        let key = key(&root, "replaced");
        let triple = triple(&key);
        let snapshot = if guarded {
            let outgoing = broca_session_store::head::SessionTriple {
                project_root: root.join("previous-folder").to_string_lossy().into_owned(),
                ..triple.clone()
            };
            Snapshot::new([verified_batch(&outgoing, &[("displaced", "sender")]).await])
        } else {
            Snapshot::new([])
        };
        let runtime = Arc::new(
            StoreRuntime::open(
                &root,
                deployment(),
                Arc::new(NoRuns),
                Duration::from_secs(60),
            )
            .await
            .unwrap()
            .with_outgoing_receipts(snapshot),
        );

        assert!(!runtime.holds(&key).unwrap());
        let batch = runtime
            .outgoing_receipts()
            .and_then(|snapshot| snapshot.select(&triple));
        assert_eq!(batch.is_some(), guarded);
        if let Some(batch) = batch.as_ref() {
            let sender = BindPrincipal::Reserved {
                module_id: "sender".into(),
            };
            assert!(batch.contains(&sender, "displaced").unwrap());
            assert_eq!(Arc::strong_count(batch), 2);
        }
        assert_eq!(
            runtime.outgoing_receipt_counts(),
            if guarded { (1, 1) } else { (0, 0) }
        );

        create_in(&root, StorageClass::Ordinary, &key).await;
        for expected_selections in [2, 3] {
            let (_, registry) = module(&root, Arc::clone(&runtime));
            let actor = registry.actor_for(&key).await.unwrap();
            assert_eq!(registry.slot_state(&key), Some("open"));
            if let Some(batch) = batch.as_ref() {
                // In addition to this test and the snapshot, the running actor owns the batch.
                assert_eq!(Arc::strong_count(batch), 3);
            }
            assert_eq!(
                runtime.outgoing_receipt_counts(),
                if guarded {
                    (expected_selections, 1)
                } else {
                    (0, 0)
                }
            );
            drop(actor);
            assert!(registry.stop_and_seal().await);
        }
        drop(batch);
        drop(runtime);
        broca_test_support::remove_rig_dir(&root);
    }
}
