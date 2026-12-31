use super::*;
use broca_session_loop::durable::{store_unstored, SetupParts};
use broca_session_store::setup::SetupKey;

mod registration;

struct Root(std::path::PathBuf);

impl Drop for Root {
    fn drop(&mut self) {
        broca_test_support::remove_rig_dir(&self.0);
    }
}

#[tokio::test]
async fn marked_ending_boot_sweep_records_the_cold_prediction() {
    let root = Root(broca_test_support::scratch_root().join(format!(
        "marked-boot-{}",
        broca_session_store::codec::hex(&broca_session_store::keys::random_id().0),
    )));
    std::fs::create_dir_all(&root.0).unwrap();
    let runner = Arc::new(executor(Vec::new(), None));
    let runtime = Arc::new(
        crate::store_open::StoreRuntime::open(
            &root.0,
            deployment().creating(Cipher::None),
            runner.clone(),
            Duration::from_secs(60),
        )
        .await
        .unwrap(),
    );
    let registry =
        crate::registry::LineageRegistry::new(Arc::new(crate::opener::DefaultOpener::new(
            Arc::new(broca_core::FileLeaseStore::new(root.0.join("leases"))),
            runner.clone(),
            Arc::new(crate::store_open::StoreSlot::loaded(runtime.clone())),
        )));
    registry.enable_restart_resumes();
    let class = StorageClass::Durable;
    let storage = SetupParts {
        backend: runtime.backend(class),
        key: SetupKey::plain(),
    };
    let mut parts = runtime.parts_for(class, Cipher::None).clone();
    let mut seeded = Vec::new();
    for (name, at) in [
        ("now", Some(CancelPoint::Now)),
        ("boundary", Some(CancelPoint::StepBoundary)),
        ("interrupt", None),
    ] {
        let (_, mut actor) = fixture(Cut::Paused(PauseReason::Restart)).await;
        if let Some(at) = at {
            append(
                &mut actor,
                &[Record::CancelRequest(CancelRequest {
                    run_id: RUN.into(),
                    at,
                    reason: None,
                })],
            )
            .await;
        } else {
            let marked = interrupts::interrupt(&mut actor, "marked", true);
            let ordinary = interrupts::interrupt(&mut actor, "ordinary", false);
            append(&mut actor, &[marked, ordinary]).await;
        }
        let start = actor.unfinished_run().unwrap().start.as_ref().unwrap();
        for part in &start.setup {
            assert_eq!(
                parts
                    .put(part.kind, &actor.parts.get(part).unwrap())
                    .unwrap(),
                *part
            );
        }
        store_unstored(&mut parts, Some(&storage)).await.unwrap();

        let records = actor
            .session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| {
                (!matches!(record, Record::WriterOpened(_))).then_some(record)
            })
            .collect::<Vec<_>>();
        let key = broca_protocol::BindIdentity::new(&root.0, "marked-boot", name);
        let addr = SessionAddr(broca_core::session_addr(&key));
        let triple = broca_session_store::head::SessionTriple {
            project_root: root.0.to_string_lossy().into_owned(),
            harness: key.harness,
            session: key.session,
        };
        let mut disk = Session::create(
            runtime.backend(class),
            addr.clone(),
            triple.clone(),
            runtime.deployment(),
            false,
        )
        .await
        .unwrap();
        disk.append(&records, true).await.unwrap();
        disk.close().await.unwrap();
        let cold = Session::view(
            runtime.backend(class),
            addr.clone(),
            &triple,
            runtime.deployment(),
        )
        .await
        .unwrap();
        let facts = crate::store_status::run_facts(&cold, &parts, RUN, false, None)
            .await
            .unwrap();
        let response = crate::store_status::status_response(facts, RUN, None).unwrap();
        assert_eq!(
            serde_json::to_value(response).unwrap()["state"],
            "cancelled"
        );
        seeded.push((addr, triple));
    }
    let sweep = tokio::time::timeout(EVENT_HANG_GUARD, registry.recover_store_crash_orphans())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sweep.recovered, 3, "{sweep:?}");
    assert_eq!(sweep.opened_for.get("run_cancel"), Some(&3), "{sweep:?}");
    assert!(sweep.failed.is_empty(), "{sweep:?}");
    registry.stop_and_seal().await;
    for (addr, triple) in seeded {
        let disk = Session::view(runtime.backend(class), addr, &triple, runtime.deployment())
            .await
            .unwrap();
        let ends: Vec<_> = disk
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter_map(|(_, record)| match record {
                Record::RunEnd(end) => Some((end.run_id, end.reason)),
                _ => None,
            })
            .collect();
        assert_eq!(ends, [(RUN.into(), RunFinishReason::Cancelled)]);
    }
    assert!(runner.provider.inner.calls().is_empty());
}
