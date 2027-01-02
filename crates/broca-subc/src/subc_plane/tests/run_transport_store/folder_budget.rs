use super::*;

struct CountedScope {
    folder: String,
    descriptions: AtomicUsize,
}

#[async_trait]
impl ScopeDescriber for CountedScope {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<DescribedScope, String> {
        assert_eq!(scope_ref, "head-transport");
        self.descriptions.fetch_add(1, Ordering::Relaxed);
        Ok(DescribedScope {
            status: ScopeStatus::Live,
            scope_epoch: Some(1),
            owner_synced: true,
            owner_configured: true,
            stamp: Some(
                ScopeStamp::new(
                    owner.clone(),
                    scope_ref,
                    1,
                    subc_protocol::scope::ScopeKind::Head,
                )
                .with_workdir(Some(self.folder.clone()))
                .with_owner_authorized(true),
            ),
        })
    }
}

async fn settle(registry: &LineageRegistry) {
    broca_test_support::wait_until("the measured turn finishes", || {
        std::future::ready(if registry.slot_counts().runs_in_flight == 0 {
            Ok(())
        } else {
            Err("a run is still in flight".into())
        })
    })
    .await;
}

#[tokio::test]
async fn follows_folder_ten_unchanged_starts_describe_once_and_do_not_write_folder_index() {
    let _serial = AFT_SESSION_TESTS.lock().await;
    let steps = (0..=10)
        .map(|turn| {
            let mut answer = step(false);
            let NormalizedEvent::Control(ProviderControl::AssistantMessage { message }) =
                &mut answer[0]
            else {
                unreachable!()
            };
            message.message_id = MessageId(format!("answer-{turn}"));
            answer
        })
        .collect();
    let Session { registry, bind, .. } = session_over(
        "folder-budget",
        steps,
        crate::subc_plane::tests::run_transport_tests::catalog(false, true),
        true,
        |runtime| runtime.with_run_index_for_test(),
    )
    .await;
    std::fs::create_dir_all(&bind.project_root).unwrap();
    let scope = Arc::new(CountedScope {
        folder: bind.project_root.to_str().unwrap().into(),
        descriptions: AtomicUsize::new(0),
    });
    let (connection, _, _peer) = SubcConnection::in_process_for_test(7, 1);
    registry.set_plan_admitter(Arc::new(
        crate::SubcPlanAdmitter::new(Arc::new(connection)).with_scope_describer(scope.clone()),
    ));
    let runtime = registry.store_runtime().unwrap();
    let version = runtime.fixture_index_version();
    let before = version();
    send(&registry, &bind, "initial", None).await;
    settle(&registry).await;
    let baseline = version();
    assert_ne!(before, baseline, "recording the first folder must write");
    assert_eq!(scope.descriptions.load(Ordering::Relaxed), 1);

    for turn in 1..=10 {
        send(&registry, &bind, &format!("turn-{turn}"), None).await;
        settle(&registry).await;
        assert_eq!(scope.descriptions.load(Ordering::Relaxed), turn + 1);
        assert_eq!(version(), baseline, "turn {turn} changed the folder index");
    }
}
