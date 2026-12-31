use super::*;

struct NoRuns;

#[async_trait::async_trait]
impl crate::executor::RunExecutor for NoRuns {}

#[tokio::test]
async fn marked_registration_survives_the_recheck_under_the_lease() {
    use broca_session_store::record::Record;
    use broca_session_store::synthetic::{Runs, Shape};

    let root = broca_test_support::scratch_root().join(format!(
        "marked-recheck-{}",
        broca_session_store::codec::hex(&broca_session_store::keys::random_id().0),
    ));
    let class = StorageClass::Ordinary;
    let store = class.store_root(&root);
    let runner = Arc::new(NoRuns);
    let runtime = Arc::new(
        StoreRuntime::open(
            &root,
            DeploymentKey::new(1, &[7; 32]),
            runner.clone(),
            std::time::Duration::from_secs(60),
        )
        .await
        .unwrap(),
    );
    let registry = crate::LineageRegistry::new(Arc::new(crate::opener::DefaultOpener::new(
        Arc::new(broca_core::FileLeaseStore::new(root.join("leases"))),
        runner,
        Arc::new(StoreSlot::loaded(runtime.clone())),
    )));
    super::super::recovery_index::complete(&store).unwrap();
    for marked in [false, true] {
        let key = BindIdentity::new(&root, "recheck", format!("marked-{marked}"));
        let addr = SessionAddr(broca_core::session_addr(&key));
        register_candidate(&store, &addr).unwrap();
        let mut session = Session::create(
            runtime.backend(class),
            addr.clone(),
            triple(&key),
            runtime.deployment(),
            false,
        )
        .await
        .unwrap();
        assert_eq!(recovery_owed(&session.operations, false, None), None);

        // The first observation was settled. A writer can leave marked work while the sweep
        // is on its way to the lease; the fresh fold must preserve the marker even then.
        if marked {
            let mut records: Vec<_> = Runs::new(&Shape::production(1), 0)
                .start("run")
                .into_iter()
                .flatten()
                .collect();
            for record in &mut records {
                if let Record::RunStart(start) = record {
                    start.refuse_spend_limit = Some(true);
                }
            }
            session.append(&records, true).await.unwrap();
            assert!(session.operations.run.as_ref().unwrap().is_marked());
            assert_eq!(recovery_owed(&session.operations, false, None), None);
        }
        session.close().await.unwrap();
        let (inventory, _) = Inventory::read(&runtime, class, None).unwrap();
        let result = registry
            .retire_settled_candidate(
                &runtime,
                &inventory,
                &addr,
                &key,
                &mut Pass::RestartCandidates.session(&addr.0),
                &mut RecoveryWaits::default(),
            )
            .await
            .unwrap();
        assert!(if marked {
            matches!(result, Disposition::Settled)
        } else {
            matches!(result, Disposition::Retired)
        });
        assert_eq!(
            super::super::recovery_index::registered_for_test(&store, &addr),
            marked
        );
    }
    let result = registry.recover_store_crash_orphans().await.unwrap();
    assert_eq!(
        (result.inspected, result.recovered, result.retired),
        (1, 0, 0),
        "{result:?}"
    );
    assert!(registry.stop_and_seal().await);
    drop(registry);
    drop(runtime);
    broca_test_support::remove_rig_dir(&root);
}
