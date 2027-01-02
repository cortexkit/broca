use super::*;
use broca_module::retention::RetentionService;
use broca_protocol::spend_budget::{CardPolicy, VerdictRequest};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{SpendLimitQuestion, StepSpendQuestion};
use std::path::PathBuf;

#[path = "exact/cut.rs"]
mod cut;
#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[path = "exact/expiry.rs"]
mod expiry;
#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[path = "exact/key_search.rs"]
mod key_search;

struct PaidRun {
    root: PathBuf,
    service: Service,
    budget: budget_request_samples::AdmissionBudget,
    vault: CapturingVaultDaemon,
    http: ResumeHttpFixture,
    routing: Arc<OpenAiPlatformRouting>,
    now: u64,
}

impl PaidRun {
    async fn new(label: &str, cipher: Cipher, lose_verdicts: Vec<usize>) -> Self {
        Self::holding(label, cipher, lose_verdicts, None).await
    }

    /// The model's first answer waits for `first_answer`.
    async fn holding(
        label: &str,
        cipher: Cipher,
        lose_verdicts: Vec<usize>,
        first_answer: Option<Arc<tokio::sync::Notify>>,
    ) -> Self {
        let root = fresh_vault_root(label);
        let mut service = Service::new(usize::MAX);
        service.cipher = cipher;
        let budget = budget_request_samples::AdmissionBudget::start_linked_losing(
            &root,
            service.describer.clone(),
            lose_verdicts,
        )
        .await;
        let mut row = openai_alias_row(OPENAI_ALIAS, &["openai"]);
        row["charge_basis"] = json!("metered_api");
        row["charge_basis_source"] = json!("override");
        list_rows(&budget.listing, vec![row], "linked-payment");
        let vault = CapturingVaultDaemon::start(&root).await;
        let http = tier_http_fixture(vec![None, None], true, first_answer).await;
        let fixture = Self {
            root,
            service,
            budget,
            vault,
            http,
            routing: Arc::default(),
            now: broca_core::clock::epoch_millis().unwrap(),
        };
        fixture.set_time(0);
        fixture
    }

    fn set_time(&self, elapsed: u64) {
        std::fs::write(
            self.root.join("test-clock"),
            json!({"now_ms":self.now + elapsed}).to_string(),
        )
        .unwrap();
    }

    async fn open(&self) -> (TierServeRig, broca_core::Clock) {
        self.open_with_recovery(true).await
    }

    async fn open_with_recovery(&self, enable_recovery: bool) -> (TierServeRig, broca_core::Clock) {
        let retention = Arc::new(
            RetentionService::new(
                &self.root,
                Arc::new(broca_core::FileLeaseStore::new(self.root.join("leases"))),
            )
            .unwrap(),
        );
        let clock = retention.clock.clone();
        let mut executor = alias_executor(
            &self.root,
            &self.vault,
            self.budget.listing.clone(),
            &self.http.url,
        )
        .await
        .with_routing(Arc::new(
            broca_module_serve::account_routing::RoutingClient::new(
                self.routing.clone(),
                Default::default(),
            ),
        ))
        .with_spend_budget(self.budget.client.clone())
        .with_clock(clock.clone());
        // The script calls an unknown tool. Resolve it without a default module so the
        // result is immediate and no scoped tool-provider route is needed in this rig.
        let tool_connection = broca_subc::SubcConnection::connect(&self.vault.connection_file)
            .await
            .unwrap();
        executor.plane = Arc::new(SubcToolPlane::new(tool_connection, ""));
        let serve = TierServeRig::start_bound_with_service(
            &self.root,
            None,
            executor,
            None,
            None,
            Some(self.service.stamp()),
            enable_recovery.then_some(retention),
            Some(self.service.clone()),
        )
        .await;
        serve
            .registry
            .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        (serve, clock)
    }

    async fn send(serve: &mut TierServeRig) -> String {
        let reply = serve.call("session.send", json!({
            "prompt":"read only the summary", "send_id":"pays", "on_restart":"resume",
            "plan":selection_plan(Some(json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast"}))),
            "generation":{"max_output_tokens":100},
        })).await;
        tier_run(&reply)
    }

    fn model_calls(&self) -> usize {
        self.http.requests.lock().unwrap().len()
    }

    async fn release(&self, run: &str, hold: &str) {
        broca_test_support::wait_until("linked run returns its hold", || async {
            let releases = self.budget.releases();
            if releases.is_empty() {
                return Err("no release on the spending socket yet".into());
            }
            assert_eq!(releases.len(), 1);
            assert_eq!(releases[0].hold_id, hold);
            assert_eq!(releases[0].ended_run_id.as_deref(), Some(run));
            Ok(())
        })
        .await;
    }
}

async fn pause(
    serve: &mut TierServeRig,
    run: &str,
    reason: broca_protocol::PauseReason,
) -> StepSpendQuestion {
    let serve = tokio::sync::Mutex::new(serve);
    broca_test_support::wait_until("the spending question and pause are durable", || async {
        let mut serve = serve.lock().await;
        let status = tier_reply(&serve.call("run.status", json!({"run_id": run})).await);
        if status["result"]["state"] != "paused" {
            return Err(status.to_string());
        }
        let records = serve.records().await;
        let question = records.iter().rev().find_map(|record| match record {
            Record::StepSpendQuestion(question) if question.run_id() == run => Some(question.as_ref().clone()),
            _ => None,
        });
        if matches!(records.last(), Some(Record::Pause(pause)) if pause.run_id == run && pause.reason == reason) {
            let question = question.expect("a linked spending pause retains its exact question");
            if let Some(Record::Pause(pause)) = records.last() {
                if reason == broca_protocol::PauseReason::SpendLimit {
                    let limit = pause.spend_limit.as_deref().unwrap();
                    assert_eq!(limit.question, SpendLimitQuestion::BudgetOwner);
                    assert_eq!(limit.request_id, question.wire_request_id());
                }
            }
            Ok(question)
        } else {
            Err(broca_test_support::record_kinds(records.iter()))
        }
    }).await
}

async fn drive_until<T>(
    serve: &mut TierServeRig,
    run: &str,
    description: &str,
    mut ready: impl FnMut() -> Result<T, String>,
) -> T {
    // As on the normal request path, service scope describes on the same connection.
    let serve = tokio::sync::Mutex::new(serve);
    broca_test_support::wait_until(description, || {
        let ready = ready();
        let serve = &serve;
        async move {
            serve
                .lock()
                .await
                .call("run.status", json!({"run_id": run}))
                .await;
            ready
        }
    })
    .await
}

fn assert_paid_to_parent(request: &VerdictRequest) {
    assert_eq!(request.agent_id.as_deref(), Some("summary-owner"));
    assert_eq!(request.project_id.as_deref(), Some("summary-project"));
    assert_eq!(request.card, Some(CardPolicy::Never));
}

#[tokio::test]
async fn linked_two_steps_ask_the_payer_for_each_question_on_one_hold() {
    if !run_catalog_drift_child("linked_payer_integration::exact::linked_two_steps_ask_the_payer_for_each_question_on_one_hold")
        || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let fixture = PaidRun::new("linked-two", Cipher::None, vec![]).await;
    let (mut serve, _) = fixture.open().await;
    let run = PaidRun::send(&mut serve).await;
    let result = tier_reply(&ended(&mut serve, &run).await);
    assert_eq!(result["result"]["state"], "completed", "{result}");
    assert_eq!(fixture.model_calls(), 2);
    let paid = fixture.budget.verdicts();
    assert_eq!(paid.len(), 2);
    for request in &paid {
        assert_paid_to_parent(request);
        assert_eq!(request.credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
    }
    assert!(broca_records::admission_id::is_of_run(
        &paid[0].request_id,
        &run
    ));
    assert!(paid[0].hold_id.is_none());
    assert!(paid[1].request_id.starts_with("model-step-"));
    fixture
        .release(&run, paid[1].hold_id.as_deref().unwrap())
        .await;
    assert_eq!(
        fixture.service.seen.load(Ordering::SeqCst),
        6,
        "creation, start, two questions and two sends"
    );
    serve.close().await;
    fixture.budget.finish().await;
}

/// A summary that was refused at a full limit goes out again with a sign-in that its plan covers.
/// Such a step is never put to the Spending Tracker, so a full limit can't refuse it, but every
/// request still needs the parent's confirmation.
#[tokio::test]
async fn linked_steps_on_a_covered_sign_in_ask_the_payer_and_not_the_tracker() {
    if !run_catalog_drift_child("linked_payer_integration::exact::linked_steps_on_a_covered_sign_in_ask_the_payer_and_not_the_tracker")
        || !broca_module::billing_owner::bills_linked_chats()
        || !broca_session_loop::paid_extras::enabled() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let fixture = PaidRun::new("linked-covered", Cipher::None, vec![]).await;
    let mut row = openai_alias_row(OPENAI_ALIAS, &["openai"]);
    row["charge_basis"] = json!("subscription_included");
    row["charge_basis_source"] = json!("override");
    list_rows(&fixture.budget.listing, vec![row], "linked-covered");
    let (mut serve, _) = fixture.open().await;
    let run = PaidRun::send(&mut serve).await;
    let result = tier_reply(&ended(&mut serve, &run).await);
    assert_eq!(result["result"]["state"], "completed", "{result}");
    assert_eq!(fixture.model_calls(), 2);
    assert!(fixture.budget.verdicts().is_empty());
    assert!(fixture.budget.releases().is_empty());
    assert_eq!(
        fixture.service.seen.load(Ordering::SeqCst),
        6,
        "creation, start, and for each step its check and its send"
    );
    serve.close().await;
    fixture.budget.finish_without_known_hold().await;
}

#[tokio::test]
async fn linked_spending_wait_repeats_each_lost_question_with_its_original_terms() {
    if !run_catalog_drift_child("linked_payer_integration::exact::linked_spending_wait_repeats_each_lost_question_with_its_original_terms")
        || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let fixture = PaidRun::new("linked-away", Cipher::None, vec![1, 3]).await;
    let (mut serve, clock) = fixture.open().await;
    let run = PaidRun::send(&mut serve).await;
    let first = pause(&mut serve, &run, broca_protocol::PauseReason::SpendCheck).await;
    assert_eq!(first.step_id(), 1);
    assert_eq!(fixture.model_calls(), 0);
    fixture.set_time(1_000);
    clock.refresh().unwrap();
    let second = drive_until(&mut serve, &run, "step two reached the Tracker", || {
        let requests = fixture.budget.verdicts();
        requests
            .get(2)
            .cloned()
            .ok_or_else(|| format!("{} requests", requests.len()))
    })
    .await;
    let saved = pause(&mut serve, &run, broca_protocol::PauseReason::SpendCheck).await;
    assert_eq!(saved.step_id(), 2);
    assert_eq!(saved.wire_request_id(), second.request_id);
    assert_eq!(fixture.model_calls(), 1);
    fixture.set_time(3_000);
    clock.refresh().unwrap();
    let result = tier_reply(&ended(&mut serve, &run).await);
    assert_eq!(result["result"]["state"], "completed", "{result}");
    assert_eq!(fixture.model_calls(), 2);
    let paid = fixture.budget.verdicts();
    assert_eq!(
        paid.len(),
        5,
        "placement twice, extension, lookup, extension repeat"
    );
    assert_eq!(json!(paid[0]), json!(paid[1]));
    assert_eq!(json!(paid[2]), json!(paid[4]));
    assert_eq!(paid[3].request_id, paid[0].request_id);
    assert_eq!(paid[3].est_cost_nanos, 0);
    assert!(paid[3].credential_id.is_none());
    for request in &paid {
        assert_paid_to_parent(request);
    }
    fixture
        .release(&run, paid[2].hold_id.as_deref().unwrap())
        .await;
    serve.close().await;
    fixture.budget.finish().await;
}

#[tokio::test]
async fn linked_lookup_and_repeat_cannot_share_a_payer_permit() {
    if !run_catalog_drift_child(
        "linked_payer_integration::exact::linked_lookup_and_repeat_cannot_share_a_payer_permit",
    ) || !broca_module::billing_owner::bills_linked_chats()
    {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let fixture = PaidRun::new("linked-two-permits", Cipher::None, vec![2]).await;
    let (mut serve, clock) = fixture.open().await;
    let run = PaidRun::send(&mut serve).await;
    let saved = pause(&mut serve, &run, broca_protocol::PauseReason::SpendCheck).await;
    assert_eq!(saved.step_id(), 2);
    assert_eq!(fixture.model_calls(), 1);
    let seen = fixture.service.seen.load(Ordering::SeqCst);
    // The wake's start check and hold lookup get the original payer, but the extension does not.
    fixture
        .service
        .change_after
        .store(seen + 2, Ordering::SeqCst);
    fixture.set_time(1_000);
    clock.refresh().unwrap();
    let result = tier_reply(&ended(&mut serve, &run).await);
    assert_eq!(
        result["result"]["error"]["provider_code"], "billing_owner_changed",
        "{result}"
    );
    assert_eq!(fixture.model_calls(), 1);
    let paid = fixture.budget.verdicts();
    assert_eq!(
        paid.len(),
        3,
        "the placement, the lost extension and the wake's lookup"
    );
    assert_eq!(paid[2].request_id, paid[0].request_id);
    assert_eq!(paid[2].est_cost_nanos, 0);
    assert_eq!(fixture.service.seen.load(Ordering::SeqCst), seen + 3);
    fixture
        .release(&run, saved.terms().hold_id().unwrap())
        .await;
    serve.close().await;
    fixture.budget.finish().await;
}

#[tokio::test]
async fn linked_payer_change_while_tracker_is_away_releases_to_its_issuer_once() {
    if !run_catalog_drift_child("linked_payer_integration::exact::linked_payer_change_while_tracker_is_away_releases_to_its_issuer_once")
        || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let fixture = PaidRun::new("linked-away-release", Cipher::None, vec![2]).await;
    let (mut serve, clock) = fixture.open().await;
    let run = PaidRun::send(&mut serve).await;
    let saved = pause(&mut serve, &run, broca_protocol::PauseReason::SpendCheck).await;
    assert_eq!(saved.step_id(), 2);
    fixture.budget.running.store(false, Ordering::SeqCst);
    fixture.service.change_after.store(
        fixture.service.seen.load(Ordering::SeqCst),
        Ordering::SeqCst,
    );
    fixture.set_time(1_000);
    clock.refresh().unwrap();
    let result = tier_reply(&ended(&mut serve, &run).await);
    assert_eq!(
        result["result"]["error"]["provider_code"], "billing_owner_changed",
        "{result}"
    );
    assert_eq!(fixture.model_calls(), 1);
    assert_eq!(fixture.budget.verdicts().len(), 2);
    assert!(fixture.budget.releases().is_empty());
    broca_test_support::wait_until(
        "the finished chat has no writer before the Tracker returns",
        || async {
            let state = serve.registry.slot_state(&serve.session);
            if state.is_none() {
                Ok(())
            } else {
                Err(format!("writer slot is {state:?}"))
            }
        },
    )
    .await;
    fixture.budget.running.store(true, Ordering::SeqCst);
    fixture
        .release(&run, saved.terms().hold_id().unwrap())
        .await;
    serve.close().await;
    fixture.budget.finish().await;
}

#[tokio::test]
async fn linked_payer_change_during_a_tool_turn_prevents_the_next_spending_question() {
    if !run_catalog_drift_child("linked_payer_integration::exact::linked_payer_change_during_a_tool_turn_prevents_the_next_spending_question")
        || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let fixture = PaidRun::new("linked-tool-change", Cipher::None, vec![]).await;
    fixture.service.change_after.store(4, Ordering::SeqCst);
    let (mut serve, _) = fixture.open().await;
    let run = PaidRun::send(&mut serve).await;
    let result = tier_reply(&ended(&mut serve, &run).await);
    assert_eq!(
        result["result"]["error"]["provider_code"], "billing_owner_changed",
        "{result}"
    );
    assert_eq!(fixture.model_calls(), 1);
    assert_eq!(fixture.budget.verdicts().len(), 1);
    assert_eq!(fixture.service.seen.load(Ordering::SeqCst), 5);
    fixture.release(&run, budget_request_samples::HOLD).await;
    serve.close().await;
    fixture.budget.finish().await;
}

#[tokio::test]
async fn linked_pending_payer_wins_when_the_tracker_deadline_also_expires() {
    if !run_catalog_drift_child("linked_payer_integration::exact::linked_pending_payer_wins_when_the_tracker_deadline_also_expires")
        || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    let fixture = PaidRun::new("linked-pending-away", Cipher::None, vec![1]).await;
    let (mut serve, clock) = fixture.open().await;
    let run = PaidRun::send(&mut serve).await;
    let saved = pause(&mut serve, &run, broca_protocol::PauseReason::SpendCheck).await;
    assert_eq!(saved.step_id(), 1);
    fixture.budget.running.store(false, Ordering::SeqCst);
    fixture.service.stamp.lock().unwrap().parent_state = Some(ParentState::Pending);
    let seen = fixture.service.seen.load(Ordering::SeqCst);
    fixture.set_time(1_000);
    clock.refresh().unwrap();
    // The second observation proves the pending streak has started at the current clock time.
    drive_until(
        &mut serve,
        &run,
        "the payer wait starts its backoff",
        || {
            (fixture.service.seen.load(Ordering::SeqCst) > seen + 1)
                .then_some(())
                .ok_or_else(|| "no repeat yet".to_owned())
        },
    )
    .await;
    fixture.set_time(61_000);
    clock.refresh().unwrap();
    let result = tier_reply(&ended(&mut serve, &run).await);
    assert_eq!(
        result["result"]["error"]["provider_code"], "scope_parent_pending",
        "{result}"
    );
    assert_eq!(fixture.model_calls(), 0);
    assert_eq!(fixture.budget.verdicts().len(), 1);
    serve.close().await;
    // The opening reply was lost, so the runner has no hold to return. By contrast,
    // an outage after step one leaves a known hold that the runner owes its issuer.
    fixture.budget.finish_without_known_hold().await;
}

#[tokio::test]
async fn linked_spend_limit_survives_reopen_and_never_asks_for_a_changed_payer() {
    if !run_catalog_drift_child("linked_payer_integration::exact::linked_spend_limit_survives_reopen_and_never_asks_for_a_changed_payer")
        || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for changed in [false, true] {
            let fixture = PaidRun::new("linked-limit", cipher, vec![]).await;
            fixture.budget.refuse_steps.store(true, Ordering::SeqCst);
            let (mut serve, _) = fixture.open().await;
            let run = PaidRun::send(&mut serve).await;
            let saved = pause(&mut serve, &run, broca_protocol::PauseReason::SpendLimit).await;
            assert_eq!(saved.step_id(), 2);
            assert_eq!(fixture.model_calls(), 1);
            assert_eq!(fixture.budget.verdicts().len(), 2);
            serve.close().await;

            fixture.budget.refuse_steps.store(false, Ordering::SeqCst);
            if changed {
                let mut stamp = fixture.service.stamp.lock().unwrap();
                stamp.scope_epoch += 1;
                stamp.project_id = Some("new-project".into());
            }
            let (mut serve, _) = fixture.open().await;
            // A read-only bind need not open the writer. Eagerly reopen the registered
            // chat as startup does so its saved spending-limit timer can fire.
            let (opened, failed) = serve
                .registry
                .open_registered_sessions(vec![serve.session.clone()], 1)
                .await;
            assert!(failed.is_empty(), "{failed:?}");
            assert_eq!(opened, 1);
            let result = tier_reply(&ended(&mut serve, &run).await);
            let paid = fixture.budget.verdicts();
            assert_eq!(paid[1].request_id, saved.wire_request_id());
            if changed {
                assert_eq!(
                    result["result"]["error"]["provider_code"], "billing_owner_changed",
                    "{result}"
                );
                assert_eq!(paid.len(), 2, "a locked payer cannot even look up the hold");
                assert_eq!(fixture.model_calls(), 1);
            } else {
                assert_eq!(result["result"]["state"], "completed", "{result}");
                assert_eq!(
                    paid.len(),
                    4,
                    "look up the known hold, then repeat the exact extension"
                );
                assert_eq!(json!(paid[1]), json!(paid[3]));
                assert_eq!(fixture.model_calls(), 2);
            }
            fixture
                .release(&run, saved.terms().hold_id().unwrap())
                .await;
            serve.close().await;
            fixture.budget.finish().await;
        }
    }
}

/// A person said no to a card of the Fonso that pays. The summary's turn ends then, instead of waiting
/// for a limit that isn't the reason, and it gives its hold back.
#[tokio::test]
async fn linked_turn_ends_after_a_person_declined_its_step() {
    if !run_catalog_drift_child(
        "linked_payer_integration::exact::linked_turn_ends_after_a_person_declined_its_step",
    ) || !broca_module::billing_owner::bills_linked_chats()
    {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let fixture = PaidRun::new("linked-declined", cipher, vec![]).await;
        fixture.budget.refuse_steps.store(true, Ordering::SeqCst);
        fixture.budget.declined.store(true, Ordering::SeqCst);
        let (mut serve, _) = fixture.open().await;
        let run = PaidRun::send(&mut serve).await;
        let result = tier_reply(&ended(&mut serve, &run).await);
        let error = &result["result"]["error"];
        assert_eq!(result["result"]["state"], "error", "{result}");
        assert_eq!(error["provider_code"], "spend_limit_reached", "{result}");
        assert_eq!(error["detail"]["limit"]["reason"], "declined", "{result}");
        assert_eq!(fixture.model_calls(), 1);
        let paid = fixture.budget.verdicts();
        assert_eq!(
            paid.len(),
            2,
            "nobody is asked again after the no: {paid:?}"
        );
        for request in &paid {
            assert_paid_to_parent(request);
        }
        let hold = paid[1].hold_id.clone().expect("the step names its hold");
        fixture.release(&run, &hold).await;
        serve.close().await;
        fixture.budget.finish().await;
    }
}
