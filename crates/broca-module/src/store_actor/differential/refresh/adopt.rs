use super::*;
use broca_core::FileLeaseStore;
use broca_session_store::keys::{Cipher, DeploymentKey};
use cortexkit_role_llm_runner::adopt::AdoptRequest;

use crate::adopt::AdoptError;
use crate::serve::ServeError;

cipher_tests!(adoption_follows_the_effective_and_accepted_plans_across_restart,);

struct Choice {
    wire: Value,
    manifest: broca_records::record::PlanManifest,
}

impl Choice {
    fn new(text: &str, tool: &str) -> Self {
        let wire = plan(text, &[tool], None, None);
        let identity = broca_fetch_plan::plan_identity(&wire).unwrap();
        let manifest = manifest(&wire, &identity);
        Self { wire, manifest }
    }

    fn identity(&self) -> &str {
        &self.manifest.plan_identity
    }

    fn request(&self, id: &str) -> AdoptRequest {
        serde_json::from_value(json!({"send_id":id,"plan":self.wire})).unwrap()
    }
}

async fn adoption_follows_the_effective_and_accepted_plans_across_restart(cipher: Cipher) {
    let first = Choice::new("first", "read");
    let second = Choice::new("second", "write");
    let third = Choice::new("third", "search");
    let wrong = Choice::new("wrong", "edit");
    let mut module =
        super::super::head::both_in(vec![text_step("a1", "first reply")], cipher).await;
    send_plan(&module, "initial", &first, true).await;
    assert_eq!(module.load().await.head().cipher(), cipher);

    let original = accept(&module, "original", &first).await;
    refresh_plan(&module, 1, &second).await;
    let waiting = check_baseline(&module, (1, &second), (0, &first)).await;
    accept(&module, "waiting-effective", &first).await;
    accept(&module, "waiting-accepted", &second).await;
    drift(&module, "waiting-wrong", &wrong, &second).await;
    assert_eq!(
        check_baseline(&module, (1, &second), (0, &first)).await,
        waiting
    );

    restart(&mut module, cipher, vec![text_step("a2", "second reply")]).await;
    assert_eq!(
        check_baseline(&module, (1, &second), (0, &first)).await,
        waiting
    );
    accept(&module, "reopened-effective", &first).await;
    accept(&module, "reopened-accepted", &second).await;
    drift(&module, "reopened-wrong", &wrong, &second).await;

    send_plan(&module, "apply-one", &second, false).await;
    check_baseline(&module, (1, &second), (1, &second)).await;
    accept(&module, "effective-two", &second).await;
    drift(&module, "no-longer-effective", &first, &second).await;

    refresh_plan(&module, 2, &third).await;
    let both = check_baseline(&module, (2, &third), (1, &second)).await;
    accept(&module, "still-effective", &second).await;
    accept(&module, "latest-accepted", &third).await;
    drift(&module, "first-after-two", &first, &third).await;
    check_repeat(&module, &first, &third, &original).await;
    assert_eq!(
        check_baseline(&module, (2, &third), (1, &second)).await,
        both
    );

    restart(&mut module, cipher, vec![text_step("a3", "third reply")]).await;
    assert_eq!(
        check_baseline(&module, (2, &third), (1, &second)).await,
        both
    );
    accept(&module, "reopened-second-effective", &second).await;
    accept(&module, "reopened-third-accepted", &third).await;
    drift(&module, "reopened-first-after-two", &first, &third).await;
    check_repeat(&module, &first, &third, &original).await;

    send_plan(&module, "apply-two", &third, false).await;
    check_baseline(&module, (2, &third), (2, &third)).await;
    accept(&module, "effective-three", &third).await;
    drift(&module, "former-effective", &second, &third).await;

    restart(&mut module, cipher, Vec::new()).await;
    check_baseline(&module, (2, &third), (2, &third)).await;
    accept(&module, "reopened-effective-three", &third).await;
    drift(&module, "reopened-former-effective", &second, &third).await;
    check_repeat(&module, &first, &third, &original).await;
}

async fn send_plan(module: &Module, run: &str, plan: &Choice, first: bool) {
    let mut req = request(run);
    req.principal = Some(core());
    req.tools = None;
    req.policy_allowed = Default::default();
    let sent = send_titled(
        module,
        run,
        req,
        None,
        Some(SendPlan {
            identity: plan.identity().into(),
            manifest: first.then(|| Arc::new(plan.manifest.clone())),
            model_check: None,
        }),
    )
    .await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    module.closed().await;
}

async fn refresh_plan(module: &Module, generation: u64, next: &Choice) {
    let accepted = module
        .registry
        .route_session_refresh(
            &module.key,
            generation,
            "immediately".into(),
            Box::new(next.manifest.clone()),
            Vec::new(),
            None,
        )
        .await
        .unwrap();
    assert!(
        matches!(
            accepted,
            crate::actor::SessionRefreshOutcome::Accepted {
                applies_from_next_run: true,
                ..
            }
        ),
        "{accepted:?}"
    );
}

async fn check_baseline(
    module: &Module,
    (accepted, latest): (u64, &Choice),
    (applied, effective): (u64, &Choice),
) -> broca_wire::BaselineWire {
    let baseline = module
        .registry
        .baseline(&module.key, Some(&core()), &SendScope::default())
        .await
        .unwrap()
        .baseline
        .unwrap();
    assert_eq!(baseline.accepted_generation, accepted);
    assert_eq!(baseline.applied_generation, applied);
    assert_eq!(
        baseline.pending.as_ref().map(|plan| plan.generation),
        (accepted > applied).then_some(accepted)
    );
    assert_eq!(
        baseline.effective.as_ref().map(|plan| plan.generation),
        (applied > 0).then_some(applied)
    );
    // The baseline lists the prompt prefix's tools, not those from the latest run's plan.
    assert_eq!(baseline.tool_names, ["read"]);
    module.closed().await;
    let stored = module.load().await;
    let plan = stored.operations.plan.as_ref().unwrap();
    assert_eq!(
        plan.accepted.as_ref().and_then(|plan| plan.plan_identity()),
        Some(latest.identity())
    );
    assert_eq!(
        plan.current.as_ref().and_then(|plan| plan.plan_identity()),
        Some(effective.identity())
    );
    baseline
}

async fn restart(
    module: &mut Module,
    cipher: Cipher,
    steps: Vec<Vec<broca_protocol::NormalizedEvent>>,
) {
    module.closed().await;
    assert!(module.registry.stop_and_seal().await);
    let executor: Arc<dyn crate::executor::RunExecutor> =
        Arc::new(crate::store_actor::tests::executor(steps, None));
    let runtime = crate::store_open::StoreRuntime::open(
        &module.dir,
        DeploymentKey::new(1, &[7; 32]).creating(cipher),
        Arc::clone(&executor),
        super::super::IDLE,
    )
    .await
    .unwrap();
    let opener = crate::opener::DefaultOpener::new(
        Arc::new(FileLeaseStore::new(module.dir.join("leases"))),
        executor,
        Arc::new(crate::store_open::StoreSlot::loaded(Arc::new(runtime))),
    )
    .with_idle_ttl(super::super::IDLE);
    module.registry = crate::registry::LineageRegistry::new(Arc::new(opener));
}

async fn adopt(module: &Module, id: &str, plan: &Choice) -> Result<Value, AdoptError> {
    module
        .registry
        .route_adopt(
            &module.key,
            Some(core()),
            SendScope::default(),
            plan.request(id),
            None,
            true,
        )
        .await
        .map(|reply| serde_json::to_value(reply).unwrap())
}

async fn records(module: &Module) -> Vec<Record> {
    module.closed().await;
    module
        .load()
        .await
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        // Taking the writer lease can append this bookkeeping even when adoption writes nothing.
        .filter(|record| !matches!(record, Record::WriterOpened(_)))
        .collect()
}

async fn accept(module: &Module, id: &str, plan: &Choice) -> Value {
    let before = records(module).await;
    let reply = adopt(module, id, plan).await.unwrap();
    assert_eq!(reply["applied_plan_digest"], plan.identity());
    let after = records(module).await;
    let (last, prefix) = after.split_last().expect("adoption adds a receipt");
    assert_eq!(prefix, before);
    let Record::SessionAdopted(receipt) = last else {
        panic!("expected only an adoption receipt, got {last:?}");
    };
    assert_eq!(receipt.send_id, id);
    assert_eq!(receipt.plan_identity, plan.identity());
    assert!(receipt.opening.is_none());
    reply
}

async fn drift(module: &Module, id: &str, plan: &Choice, latest: &Choice) {
    let before = records(module).await;
    let error = adopt(module, id, plan).await.unwrap_err();
    let AdoptError::Serve(ServeError::PlanRefused(broca_fetch_plan::Refusal::PlanDrift {
        frozen,
        sent,
    })) = error
    else {
        panic!("expected a plan drift refusal, got {error:?}");
    };
    assert_eq!(frozen.as_deref(), Some(latest.identity()));
    assert_eq!(sent, plan.identity());
    assert_eq!(records(module).await, before);
}

async fn check_repeat(module: &Module, first: &Choice, changed: &Choice, original: &Value) {
    let before = records(module).await;
    assert_eq!(&adopt(module, "original", first).await.unwrap(), original);
    let reuse = adopt(module, "original", changed).await.unwrap_err();
    assert!(
        matches!(reuse, AdoptError::Serve(ServeError::SendIdReuse { differing }) if differing == "plan")
    );
    assert_eq!(records(module).await, before);
}
