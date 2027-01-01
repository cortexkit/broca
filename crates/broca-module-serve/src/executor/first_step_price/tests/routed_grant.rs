use std::sync::Arc;

use super::*;
use crate::executor::{EpisodeHistory, EpisodeJob, PersonaHistory, RunKind};
use broca_core::AuthSelection;
use broca_module_serve::account_routing::{
    choose_account_with_first_step, ChoiceInputs, RoutingClient, RoutingReply, RoutingTransport,
};
use broca_module_serve::CredentialId;
use broca_protocol::spend_budget::VerdictRequest;
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, HoldRelease, Question, RunBudget};
use broca_session_store::record::{BillingBinding, Record};
use tokio::time::{Duration, Instant};

const COLD: &str = "new-key";

struct Router;

#[async_trait::async_trait]
impl RoutingTransport for Router {
    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        let expires = 4_102_444_800_000_u64;
        Ok(Ok(serde_json::to_vec(&json!({"result": {
            "admission": {"id": body["params"]["admission_id"], "state": "reserved"},
            "account": {"provider": "stub", "account_id": COLD, "credential_id": COLD, "method": "apikey"},
            "pin": {"id": "pin", "generation": 1, "mode": "admit", "admission_valid_until_ms": expires,
                "lease_valid_until_ms": expires, "affinity_expires_at_ms": expires},
            "reason": {"code": "headroom", "decision_id": "choice", "policy_version": "test", "quota_age_band": "fresh"},
            "budget_hold": {"hold_id": "hold", "owner": "tracker", "first_step_nanos": 99, "expires_at_ms": expires}
        }})).unwrap()))
    }
}

async fn routed(req: &RunRequest, estimate: FirstStepEstimate) -> AccountChoice {
    let rows = [COLD, CREDENTIAL].map(|id| {
        json!({
            "id": id, "type": "apikey", "categories": ["stub"], "serves": ["stub"],
            "state": "active", "record_version": 1, "operations": ["read"],
            "auth_method": "apikey", "provider_ids": ["stub"]
        })
    });
    let listing = serde_json::from_value(
        json!({"credentials": rows, "grants": 1, "grant_tuples": [], "view": "current"}),
    )
    .unwrap();
    let routing = RoutingClient::new(Arc::new(Router), Default::default());
    choose_account_with_first_step(
        &routing,
        ChoiceInputs {
            account_route: None,
            decision_id: None,
            service_tier: None,
            pool: None,
            credential_id: None,
            catalog_serves: &|id| id == "stub",
            conversation_key: None,
            inherited_conversation_key: None,
            static_credential: &CredentialId::parse("apikey:stub").unwrap(),
            caller_named_account: false,
            model: "m",
            session: &req.session,
            send_id: None,
            run_id: &req.run_id.0,
            initial_input_bytes: 4,
            hold_cap: Default::default(),
            head_turn: false,
            warm_credential: None,
        },
        async { Some(Arc::new(listing)) },
        Instant::now() + Duration::from_secs(3),
        None,
        &mut None,
        (Some(estimate), false),
    )
    .await
    .unwrap()
}

struct NoCalls;

#[async_trait::async_trait]
impl BudgetOwner for NoCalls {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }
    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        None
    }
    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        _: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        panic!("grant bookkeeping does not ask the Tracker")
    }
    async fn release(&self, _: HoldRelease<'_>) -> bool {
        panic!("no release is expected")
    }
}

async fn priced_choice(req: &RunRequest) -> AccountChoice {
    routed(
        req,
        FirstStepEstimate {
            input_tokens: 100,
            cached: None,
            names_run: false,
        },
    )
    .await
}

fn remembers_grant(
    req: &RunRequest,
    operations: &Operations,
    choice: &AccountChoice,
    fresh: bool,
    selected_credential: &str,
) -> bool {
    let budget = RunBudget::new(Arc::new(NoCalls), req.session.clone());
    let selection = serde_json::from_value(json!({"credential_id": selected_credential})).unwrap();
    let job = EpisodeJob {
        payer: &Default::default(),
        model_list: &Default::default(),
        req,
        kind: RunKind::FreshOrResume,
        auth: &None,
        conversation_key: &None,
        queued_service_tier: &None,
        media_profile: &None,
        compaction_media_limits: false,
        clock: None,
        continue_offer: None,
        routing_serves_continuation: false,
        probe_sign_in: false,
        spend_budget: Some(&budget),
        recheck_spend_admission: false,
        saved_admission: None,
        moved_here: false,
        send_disabled_tools: false,
        selected_turn: false,
        queued: false,
    };
    let history = EpisodeHistory {
        first_step: Some(History {
            conversation: &Conversation::new(false),
            operations,
            control: &RunControl::default(),
            last_accepted: Some(&accepted()),
        }),
        prior_run: None,
        prior_folded_run: None,
        last_config: None,
        head_seq: 0,
        persona: PersonaHistory {
            first_user: None,
            first_user_sealed: false,
            human_prompts: 0,
        },
    };
    remember_grant(&job, &history, fresh, choice, Some(&selection));
    budget.has_hold()
}

#[tokio::test]
async fn first_step_pricing_does_not_apply_a_routed_grant_to_a_linked_payer() {
    let req = request();
    let choice = priced_choice(&req).await;
    for linked in [false, true] {
        let mut operations = Operations::default();
        if linked {
            operations
                .apply(&Record::BillingBinding(
                    BillingBinding::initial(true, Some("parent".into()), None, 0).unwrap(),
                ))
                .unwrap();
        }
        assert_eq!(
            remembers_grant(&req, &operations, &choice, true, COLD),
            !linked
        );
    }
}

#[tokio::test]
async fn first_step_pricing_does_not_remember_a_grant_on_resume_without_saved_admission() {
    let req = request();
    let choice = priced_choice(&req).await;
    let operations = Operations::default();
    assert!(remembers_grant(&req, &operations, &choice, true, COLD));
    assert!(!remembers_grant(&req, &operations, &choice, false, COLD));
}

#[tokio::test]
async fn first_step_pricing_does_not_remember_a_grant_for_another_key() {
    let req = request();
    let choice = priced_choice(&req).await;
    let operations = Operations::default();
    assert!(remembers_grant(&req, &operations, &choice, true, COLD));
    assert!(!remembers_grant(
        &req,
        &operations,
        &choice,
        true,
        CREDENTIAL
    ));
}

#[tokio::test]
async fn first_step_pricing_keeps_the_cache_hint_on_the_measured_key_when_routing_chooses_another()
{
    let req = request();
    let accepted = accepted();
    let history = History {
        conversation: &Conversation::new(false),
        operations: &answered(),
        control: &RunControl::default(),
        last_accepted: Some(&accepted),
    };
    let choice = routed(&req, history.estimate(&req, None)).await;
    let AccountChoice::Routed {
        credential_id,
        budget_hold: Some(hold),
        ..
    } = choice
    else {
        panic!("a priced Routing choice")
    };
    assert_eq!(credential_id, COLD);
    let grant = hold
        .first_step_grant(history.previous_credential())
        .unwrap();
    assert_eq!(grant.cache_credential.as_deref(), Some(CREDENTIAL));
    assert_ne!(
        grant.cache_credential.as_deref(),
        Some(credential_id.as_str())
    );
}
