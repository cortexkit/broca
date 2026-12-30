use super::*;
use crate::actor::WarmOutcome;
use broca_session_store::backend::SessionBackend;
use broca_session_store::record::RestoreBoundary;
use broca_wire::WarmRefusalDetail;

cipher_tests!(
    subscription_warm_refuses_a_pre_restore_attempt,
    metered_warm_refuses_a_pre_restore_attempt,
    unreadable_restore_tail_refuses_a_warm_without_sending,
    restore_retires_old_warms_and_bills_but_not_new_ones,
);

fn history(credential_id: &str) -> Converted {
    let mut history = converted("finished-head");
    for record in &mut history.records {
        if let Record::RunStart(start) = record {
            start.auth_selection = Some(json!({"credential_id": credential_id}));
        }
    }
    history
}

async fn explicit<B: SessionBackend + Send + Sync + 'static>(
    actor: &mut StoreActor<B>,
) -> WarmOutcome {
    let (reply, result) = tokio::sync::oneshot::channel();
    actor.warm(None, reply, false).await;
    if actor.warm.is_some() {
        if let Some(build) = actor.media_build.take() {
            actor.media_built(build.await).await;
        }
        let sent = (&mut actor.warm.as_mut().unwrap().task).await;
        actor.finish_warm(sent).await;
    }
    result.await.unwrap()
}

async fn append_boundary<B: SessionBackend + Send + Sync + 'static>(actor: &mut StoreActor<B>) {
    actor
        .session
        .append(
            &[Record::RestoreBoundary(RestoreBoundary {
                at_ms: crate::actor::epoch_ms(),
            })],
            true,
        )
        .await
        .unwrap();
    let operations = actor.session.operations();
    assert!(operations.last_send_run.is_none());
    assert!(operations.run.as_ref().unwrap().step_attempt.is_some());
}

async fn check_explicit_warm(cipher: Cipher, credential_id: &str) {
    let side = super::super::super::side(cipher).await;
    let executor = Arc::new(Warming::default());
    let mut actor = reopened(&side, history(credential_id), cipher, executor.clone()).await;
    let control = explicit(&mut actor).await;
    assert!(matches!(control, WarmOutcome::Warmed(_)), "{control:?}");
    assert_eq!(executor.sent.lock().unwrap().len(), 1);

    append_boundary(&mut actor).await;
    let outcome = explicit(&mut actor).await;
    let WarmOutcome::Refused(refusal) = outcome else {
        panic!("a restore must refuse the earlier request: {outcome:?}");
    };
    assert_eq!(refusal.detail, WarmRefusalDetail::NoStepYet);
    assert_eq!(executor.sent.lock().unwrap().len(), 1);
    side.registry.stop_and_seal().await;
}

async fn subscription_warm_refuses_a_pre_restore_attempt(cipher: Cipher) {
    check_explicit_warm(cipher, "chatgpt:openai:fixture").await;
}

async fn metered_warm_refuses_a_pre_restore_attempt(cipher: Cipher) {
    check_explicit_warm(cipher, "apikey:anthropic").await;
}

async fn unreadable_restore_tail_refuses_a_warm_without_sending(cipher: Cipher) {
    let side = super::super::super::side(cipher).await;
    let executor = Arc::new(Warming::default());
    let (mut actor, backend) = manual::in_memory_with_history(
        &side,
        history("chatgpt:openai:fixture"),
        cipher,
        executor.clone(),
    )
    .await;
    append_boundary(&mut actor).await;

    // Seal the boundary out of the open log so the warm must read the stored ledger for it.
    actor
        .session
        .seal(None, crate::actor::epoch_ms())
        .await
        .unwrap();
    let object = &actor.session.head().ledger_dir.as_ref().unwrap().object;
    let addr = SessionAddr(broca_core::session_addr(&bind()));
    backend.get_object(&addr, object).await.unwrap().unwrap();
    backend.set_object(&addr, object, vec![0]);
    let outcome = explicit(&mut actor).await;
    let WarmOutcome::Refused(refusal) = outcome else {
        panic!("unreadable warm history must be refused: {outcome:?}");
    };
    assert!(
        matches!(&refusal.detail,
        WarmRefusalDetail::WarmPrefixUnavailable { reason, .. } if reason.starts_with("warm_history:")),
        "{refusal:?}"
    );
    assert!(executor.warm_configs.lock().unwrap().is_empty());
    assert!(executor.sent.lock().unwrap().is_empty());
    side.registry.stop_and_seal().await;
}

async fn run(actor: &mut StoreActor<LocalBackend>, id: &str) {
    let mut start = actor
        .recovery_start(actor.session.operations().run.as_ref().unwrap())
        .unwrap();
    start.run_id = RunId(id.into());
    start.request = super::super::super::super::request(id);
    start.request.model = broca_protocol::ModelHandle::new("anthropic", "claude-opus-4-8");
    start.session_class = Some("head".into());
    actor
        .start_run(start, None, None, StoreRunMode::Fresh)
        .await;
    actor.run_current_to_end().await;
    let latest = actor.session.operations().run.as_ref().unwrap();
    assert_eq!(latest.run_id, id);
    assert!(latest.finished.is_some());
}

async fn assert_idle_tail_stops_at_restore(actor: &StoreActor<LocalBackend>) {
    let tail = actor.idle_warm_records().await.unwrap();
    assert!(
        matches!(tail.last(), Some((_, Record::RestoreBoundary(_)))),
        "{tail:?}"
    );
    assert!(!tail
        .iter()
        .any(|(_, record)| matches!(record, Record::Warmed(_))));
    assert_eq!(actor.idle_warm_due().await.unwrap_err(), "no_cache_send");
}

async fn restore_retires_old_warms_and_bills_but_not_new_ones(cipher: Cipher) {
    use broca_core::provider::Provider as _;
    use broca_core::system_one_fact::UsageExportSegment;
    use broca_provider::{families::AnthropicMessages, wire::AuthHandle, LiveProvider};

    let side = super::super::super::side(cipher).await;
    let now = crate::actor::epoch_ms();
    let attempt = super::super::super::super::warm::attempted_step;
    let mut store = super::super::super::super::executor(
        vec![
            attempt("pending", "before", now),
            attempt("new", "after", now + 1),
        ],
        None,
    );
    let config = warmable();
    store.provider.render_config = Some(serde_json::to_value(&config).unwrap());
    store.provider.attempt_digest = Some(Arc::new(move |opts| {
        let provider = LiveProvider::new(
            AnthropicMessages,
            config.clone(),
            AuthHandle::Bearer("t".into()),
        );
        broca_core::render::request_digest_hex(&provider.render_request(opts))
    }));
    let executor = Arc::new(Warming {
        store: Some(store),
        ..Default::default()
    });
    let mut actor = reopened(&side, converted("finished-head"), cipher, executor.clone()).await;
    assert!(actor.session.operations().billing_owed.is_empty());
    run(&mut actor, "pending").await;
    assert_eq!(actor.session.operations().billing_owed, ["pending"]);
    billing_recovery::late_warm(&mut actor, "r1").await;
    assert!(actor
        .idle_warm_records()
        .await
        .unwrap()
        .iter()
        .any(|(_, record)| matches!(record, Record::Warmed(_))));
    let export = Arc::new(broca_store::SqliteStore::open_in_memory().unwrap());
    let facts = || export.read_export_page(None, 1000).unwrap().facts;
    let belongs_to_new_run = |segment: &UsageExportSegment| match segment {
        UsageExportSegment::Session(segment) => segment.run_id.0 == "new",
        UsageExportSegment::Attempt(attempt) => attempt.run_id.0 == "new",
        UsageExportSegment::SystemOne(_) => false,
    };
    let billing = crate::store_billing::StoreBilling {
        index: export.clone(),
    };
    append_boundary(&mut actor).await;
    assert_idle_tail_stops_at_restore(&actor).await;
    actor.billing = Some(billing.clone());
    actor.bill_recorded_idle_warms().await;
    actor.bill_owed().await;
    assert!(facts().is_empty());
    assert!(!actor.late_warms_owed);

    actor.session.seal(None, now).await.unwrap();
    let mut actor =
        billing_recovery::reopen(actor, &side, cipher, executor.clone(), billing.clone()).await;
    assert_idle_tail_stops_at_restore(&actor).await;
    actor.recover().await;
    assert!(facts().is_empty());

    run(&mut actor, "new").await;
    assert!(actor.session.operations().billing_owed.is_empty());
    let new_facts = facts();
    assert!(!new_facts.is_empty(), "the new run was billed");
    assert!(new_facts
        .iter()
        .all(|fact| belongs_to_new_run(&fact.segment)));
    let cache = actor.session.operations().last_cache_send.as_ref().unwrap();
    assert_eq!(cache.run_id, "new");

    actor.session.seal(None, now + 1).await.unwrap();
    let mut actor = billing_recovery::reopen(actor, &side, cipher, executor.clone(), billing).await;
    actor.recover().await;
    assert_eq!(facts().len(), new_facts.len());
    let request = actor.recorded_warm_request().await.unwrap();
    assert_eq!(request.run_id.0, "new");
    let outcome = explicit(&mut actor).await;
    let WarmOutcome::Warmed(reply) = outcome else {
        panic!("the post-restore request can be warmed: {outcome:?}");
    };
    assert_eq!(reply.request_body_sha256, request.request_body_sha256);
    assert_eq!(executor.sent.lock().unwrap().len(), 1);
    let after_warm = facts();
    assert_eq!(after_warm.len(), new_facts.len() + 1);
    assert!(after_warm
        .iter()
        .all(|fact| belongs_to_new_run(&fact.segment)));
    side.registry.stop_and_seal().await;
}
