use std::sync::Arc;

use super::*;
use crate::run::spend_limit::ApprovalTestRig;
use crate::spend_limit::approval_test_owner::{Tracker, HOLD, ISSUER};
use broca_protocol::ModelHandle;
use serde_json::json;

fn grant() -> FirstStepGrant {
    FirstStepGrant {
        hold_id: HOLD.into(),
        issuer: ISSUER.into(),
        first_step_nanos: 900,
        request_input_tokens: 10_000,
        service_tier: "standard".into(),
        cache_credential: None,
    }
}

async fn priced() -> (ApprovalTestRig, AuthSelection) {
    let mut rig = ApprovalTestRig::without_replies().await;
    let mut auth = json!({
        "credential_id": "pool-key", "resolved_credential_id": "vault-row-one",
        "auth_method": "oauth", "account_ref": "provider-account-one"
    });
    let selection = serde_json::from_value(auth.clone()).unwrap();
    grant().store_in(&mut auth);
    rig.writer
        .operations
        .run
        .as_mut()
        .unwrap()
        .start
        .as_mut()
        .unwrap()
        .auth_selection = Some(auth);
    (rig, selection)
}

async fn check(rig: &ApprovalTestRig, budget: &RunBudget, selection: &AuthSelection) -> Price {
    price(
        &rig.writer,
        &rig.seams(),
        &rig.admission,
        budget,
        selection,
        &rig.opts,
    )
    .await
    .unwrap()
}

fn confirmed() -> RunBudget {
    let budget = Arc::new(Tracker::default()).budget();
    budget.exact_hold_answer(ISSUER, Some(HOLD.into()), None);
    budget
}

#[tokio::test]
async fn first_step_grant_does_not_cover_another_model() {
    let (mut rig, selection) = priced().await;
    let budget = confirmed();
    assert!(matches!(
        check(&rig, &budget, &selection).await,
        Price::Covered
    ));
    rig.admission.model = ModelHandle::new("stub", "other-model");
    assert!(matches!(
        check(&rig, &budget, &selection).await,
        Price::Full
    ));
}

#[tokio::test]
async fn first_step_grant_does_not_cover_another_vault_id_for_the_same_key() {
    let (rig, mut selection) = priced().await;
    let budget = confirmed();
    assert!(matches!(
        check(&rig, &budget, &selection).await,
        Price::Covered
    ));
    selection.resolved_credential_id = Some("vault-row-two".into());
    assert!(matches!(
        check(&rig, &budget, &selection).await,
        Price::Full
    ));
}

#[tokio::test]
async fn first_step_grant_does_not_cover_another_account_for_the_same_key() {
    let (rig, mut selection) = priced().await;
    let budget = confirmed();
    assert!(matches!(
        check(&rig, &budget, &selection).await,
        Price::Covered
    ));
    selection.account_ref = Some("provider-account-two".into());
    assert!(matches!(
        check(&rig, &budget, &selection).await,
        Price::Full
    ));
}

#[tokio::test]
async fn first_step_grant_needs_a_hold_confirmed_by_lookup() {
    let (rig, selection) = priced().await;
    let tracker = Arc::new(Tracker {
        reply_hold: None,
        ..Tracker::default()
    });
    let budget = tracker.budget();
    assert!(matches!(
        check(&rig, &budget, &selection).await,
        Price::Full
    ));
    assert_eq!(
        tracker.asks.lock().unwrap().as_slice(),
        [
            json!({"request_id":rig.admission.run_id, "kind":"model", "est_cost_nanos":0, "card":"never"})
        ]
    );
}

#[tokio::test]
async fn first_step_grant_is_not_confirmed_by_another_hold() {
    let rig = ApprovalTestRig::without_replies().await;
    let tracker = Arc::new(Tracker::default());
    let budget = tracker.budget();
    budget.exact_hold_answer(ISSUER, Some("another-hold".into()), None);
    assert!(!confirm_hold(&rig.seams(), &budget, &rig.admission, &grant(), false).await);
    assert!(tracker.asks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn first_step_grant_is_not_confirmed_by_the_same_id_from_another_issuer() {
    let rig = ApprovalTestRig::without_replies().await;
    let tracker = Arc::new(Tracker::default());
    let budget = tracker.budget();
    budget.exact_hold_answer("another-tracker", Some(HOLD.into()), None);
    assert!(!confirm_hold(&rig.seams(), &budget, &rig.admission, &grant(), false).await);
    assert!(tracker.asks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn first_step_grant_never_asks_another_running_issuer_to_confirm_it() {
    let rig = ApprovalTestRig::without_replies().await;
    let tracker = Arc::new(Tracker {
        issuer: "another-tracker",
        ..Tracker::default()
    });
    let budget = tracker.budget();
    assert!(!confirm_hold(&rig.seams(), &budget, &rig.admission, &grant(), false).await);
    assert!(tracker.asks.lock().unwrap().is_empty());
}

#[tokio::test]
async fn first_step_grant_is_not_an_unused_hold_after_the_provider_call_starts() {
    let (mut rig, _) = priced().await;
    let run = rig.writer.operations.run.as_mut().unwrap();
    assert!(FirstStepGrant::unused_hold(run).is_some());
    run.provider_call_started = true;
    assert!(FirstStepGrant::unused_hold(run).is_none());
}

fn set_granted_level(rig: &mut ApprovalTestRig, level: &str) {
    let start = rig
        .writer
        .operations
        .run
        .as_mut()
        .unwrap()
        .start
        .as_mut()
        .unwrap();
    start.auth_selection.as_mut().unwrap()["first_step_grant"]["service_tier"] = level.into();
}

#[tokio::test]
async fn first_step_grant_recognizes_anthropic_fast_without_a_service_tier_body_field() {
    let (mut rig, selection) = priced().await;
    set_granted_level(&mut rig, "fast");
    rig.admission.render_config =
        Arc::new(json!({"speed": "fast", "service_tier_applied": "fast"}));
    assert!(matches!(
        check(&rig, &confirmed(), &selection).await,
        Price::Covered
    ));
}

#[tokio::test]
async fn first_step_grant_charges_the_full_price_after_either_direction_of_a_level_change() {
    let (mut rig, selection) = priced().await;
    let budget = confirmed();
    for (paid, requested) in [("fast", "standard"), ("standard", "fast")] {
        set_granted_level(&mut rig, paid);
        rig.admission.render_config = Arc::new(json!({"service_tier_applied": requested}));
        assert!(matches!(
            check(&rig, &budget, &selection).await,
            Price::Full
        ));
    }
}

#[tokio::test]
async fn first_step_grant_without_a_level_can_be_returned_but_cannot_cover_a_step() {
    let (mut rig, selection) = priced().await;
    let run = rig.writer.operations.run.as_mut().unwrap();
    run.start.as_mut().unwrap().auth_selection.as_mut().unwrap()["first_step_grant"]
        .as_object_mut()
        .unwrap()
        .remove("service_tier");
    assert_eq!(FirstStepGrant::unused_hold(run), Some((HOLD, ISSUER)));
    assert!(matches!(
        check(&rig, &confirmed(), &selection).await,
        Price::Full
    ));
}
