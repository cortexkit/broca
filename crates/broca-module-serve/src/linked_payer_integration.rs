//! Follow the session's payer through the real serve, actor and executor, to both peers.

use super::*;
use broca_session_store::record::Record;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use subc_protocol::scope::{ParentState, ScopeKind, ScopeParent, ScopeStamp};
use subc_protocol::{Flags, Frame, FrameType, Principal, Priority};

#[path = "linked_payer_integration/ended_link.rs"]
mod ended_link;
#[cfg(feature = "test-clock")]
#[path = "linked_payer_integration/exact.rs"]
mod exact;
#[cfg(feature = "test-clock")]
#[path = "linked_payer_integration/wait.rs"]
mod wait;

#[derive(Clone)]
pub(super) struct Service {
    pub(super) describer: Arc<broca_subc::ModuleScopeDescriber>,
    stamp: Arc<Mutex<ScopeStamp>>,
    seen: Arc<AtomicUsize>,
    change_after: Arc<AtomicUsize>,
    pending_once_at: Option<usize>,
    describe: Arc<Mutex<Describe>>,
    pub(super) cipher: broca_session_store::keys::Cipher,
}

#[derive(Clone, Copy, Default)]
enum Describe {
    #[default]
    Stamp,
    Missing,
    Unanswered,
}

impl Service {
    fn new(change_after: usize) -> Self {
        let owner = Principal::Reserved {
            module_id: "prefrontal".into(),
        };
        let mut stamp = ScopeStamp::new(owner.clone(), "summary-payer", 1, ScopeKind::Head)
            .with_owner_authorized(true)
            .with_billed_to_parent(true)
            .with_parent_state(Some(ParentState::Linked));
        stamp.attributes.on_behalf_of_agent = Some("summary-owner".into());
        stamp.project_id = Some("summary-project".into());
        stamp.parent = Some(ScopeParent::new(owner, "summary-parent", 1));
        Self {
            describer: Arc::new(broca_subc::ModuleScopeDescriber::new()),
            stamp: Arc::new(Mutex::new(stamp)),
            seen: Arc::default(),
            change_after: Arc::new(AtomicUsize::new(change_after)),
            pending_once_at: None,
            describe: Arc::default(),
            cipher: broca_session_store::keys::Cipher::XChaCha20Poly1305,
        }
    }

    fn stamp(&self) -> ScopeStamp {
        self.stamp.lock().unwrap().clone()
    }

    pub(super) fn answer(&self, frame: Frame) -> Option<Frame> {
        let request: serde_json::Value = serde_json::from_slice(&frame.body).unwrap();
        let mut stamp = self.stamp();
        assert_eq!(request["op"], "scope.describe");
        assert_eq!(request["owner"], json!(stamp.owner));
        assert_eq!(request["ref"], json!(stamp.scope_ref));
        let n = self.seen.fetch_add(1, Ordering::SeqCst) + 1;
        if n > self.change_after.load(Ordering::SeqCst) {
            stamp.scope_epoch = 2;
            stamp.project_id = Some("not-the-payer".into());
        }
        if self.pending_once_at == Some(n) {
            stamp.parent_state = Some(ParentState::Pending);
        }
        let answer = match *self.describe.lock().unwrap() {
            Describe::Stamp => json!({
                "op":"scope.describe", "status":"live", "scope_epoch":stamp.scope_epoch,
                "daemon_incarnation":"synthetic-daemon", "scope":stamp,
                "owner_synced":true, "owner_configured":true,
            }),
            Describe::Missing => json!({
                "op":"scope.describe", "status":"not_live",
                "daemon_incarnation":"synthetic-daemon",
                "owner_synced":true, "owner_configured":true,
            }),
            Describe::Unanswered => return None,
        };
        Some(
            Frame::build(
                FrameType::Response,
                Flags::new(false, Priority::Interactive, false),
                0,
                0,
                frame.header.corr,
                serde_json::to_vec(&answer).unwrap(),
            )
            .unwrap(),
        )
    }
}

/// A metered step asks the spending service before the final payer check. A changed project in
/// that final answer cannot cause a request, a retry, an account change, or a new spending question.
#[tokio::test]
async fn billing_owner_paid_step_and_withheld_handoff_use_the_live_payer() {
    if !run_catalog_drift_child(
        "linked_payer_integration::billing_owner_paid_step_and_withheld_handoff_use_the_live_payer",
    ) || !broca_module::billing_owner::bills_linked_chats()
    {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    // The third check is the gate before the first question; the fourth is the model handoff.
    for (label, changed, pending) in [
        ("linked-allowed", false, None),
        ("linked-withheld", true, None),
        ("linked-pending-step", false, Some(3)),
    ] {
        let root = fresh_vault_root(label);
        let mut service = Service::new(if changed { 3 } else { usize::MAX });
        service.pending_once_at = pending;
        let budget = budget_request_samples::AdmissionBudget::start_linked(
            &root,
            1,
            service.describer.clone(),
        )
        .await;
        let mut row = openai_alias_row(OPENAI_ALIAS, &["openai"]);
        row["charge_basis"] = json!("metered_api");
        row["charge_basis_source"] = json!("override");
        list_rows(&budget.listing, vec![row], "linked-payment");
        let vault = CapturingVaultDaemon::start(&root).await;
        let http = resume_http_fixture_with_response(|headers| {
            headers
                .lines()
                .next()
                .unwrap()
                .contains("/responses ")
                .then(|| (200, CHATGPT_TIER_REPLY.to_owned()))
        })
        .await;
        let routing = Arc::new(OpenAiPlatformRouting::default());
        let executor = alias_executor(&root, &vault, budget.listing.clone(), &http.url)
            .await
            .with_routing(Arc::new(
                broca_module_serve::account_routing::RoutingClient::new(
                    routing.clone(),
                    Default::default(),
                ),
            ))
            .with_spend_budget(budget.client.clone());
        let mut serve = TierServeRig::start_bound_with_service(
            &root,
            None,
            executor,
            None,
            None,
            Some(service.stamp()),
            None,
            Some(service.clone()),
        )
        .await;
        serve
            .registry
            .set_plan_admitter(Arc::new(HeadSelectionAdmitter));
        let reply = serve.call("session.send", json!({
            "prompt":"read only the summary", "send_id":"pays",
            "plan":selection_plan(Some(json!({"provider":OPENAI_ALIAS, "model":"test-ultrafast"}))),
            "generation":{"max_output_tokens":100},
        })).await;
        let run = tier_run(&reply);
        let result = ended(&mut serve, &run).await;
        let result = tier_reply(&result);
        assert_eq!(
            service.seen.load(Ordering::SeqCst),
            4 + usize::from(pending.is_some()),
            "one creating, start, spending question and model handoff check each"
        );
        let requests = budget.verdicts();
        assert_eq!(requests.len(), 1, "one priced placement for the first step");
        assert!(broca_records::admission_id::is_of_run(
            &requests[0].request_id,
            &run
        ));
        for request in &requests {
            assert_eq!(request.agent_id.as_deref(), Some("summary-owner"));
            assert_eq!(request.project_id.as_deref(), Some("summary-project"));
            assert_eq!(request.credential_id.as_deref(), Some(OPENAI_ALIAS_KEY));
            assert_eq!(
                request.card,
                Some(broca_protocol::spend_budget::CardPolicy::Never)
            );
        }
        assert_eq!(routing.requests.lock().unwrap().len(), 1);
        assert_eq!(http.requests.lock().unwrap().len(), usize::from(!changed));
        let records = serve.records().await;
        let payer = records
            .iter()
            .position(
                |record| matches!(record, Record::BillingBinding(binding) if !binding.changed()),
            )
            .unwrap();
        let start = records
            .iter()
            .position(|record| matches!(record, Record::RunStart(start) if start.run_id == run))
            .unwrap();
        assert!(payer < start);
        if changed {
            assert!(!records
                .iter()
                .any(|record| matches!(record, Record::Attempt(attempt) if attempt.run_id == run)));
            let lock = records
                .iter()
                .position(
                    |record| matches!(record, Record::BillingBinding(binding) if binding.changed()),
                )
                .unwrap();
            let end = records
                .iter()
                .position(|record| matches!(record, Record::RunEnd(end) if end.run_id == run))
                .unwrap();
            assert!(start < lock && lock < end);
            assert_eq!(
                result["result"]["error"]["provider_code"], "billing_owner_changed",
                "{result}"
            );
        } else {
            assert_eq!(result["result"]["state"], "completed", "{result}");
        }
        budget.finish().await;
        serve.close().await;
    }
}

async fn ended(serve: &mut TierServeRig, run: &str) -> Frame {
    let serve = tokio::sync::Mutex::new(serve);
    broca_test_support::wait_until("linked run terminal status", || async {
        let mut serve = serve.lock().await;
        let frame = serve.call("run.status", json!({"run_id":run})).await;
        let status: serde_json::Value = serde_json::from_slice(&frame.body).unwrap();
        if matches!(
            status["result"]["state"].as_str(),
            None | Some("active" | "unknown" | "paused")
        ) {
            Err(status.to_string())
        } else {
            Ok(())
        }
    })
    .await;
    serve
        .into_inner()
        .call("run.result", json!({"run_id":run}))
        .await
}
