use std::sync::Arc;

use super::super::{first, NewQuestion, ResultOfCheck};
use super::Target;
use crate::run::spend_limit::ApprovalTestRig;
use crate::spend_limit::approval_test_owner::{Tracker, HOLD, ISSUER};
use crate::spend_limit::FirstStepGrant;
use broca_session_store::record::{AuthRefrozen, Record, StepStart};
use serde_json::{json, Value};

async fn questions(recovered: bool) -> (String, Vec<Value>) {
    let tracker = Arc::new(Tracker::default());
    let budget = tracker.budget().from_recovery(recovered);
    if !recovered {
        budget.exact_hold_answer(ISSUER, Some(HOLD.into()), None);
    }
    let mut rig = ApprovalTestRig::without_replies().await;
    let run_id = rig.admission.run_id.clone();
    let checked = first(
        &mut rig.writer,
        &budget,
        NewQuestion {
            credits: false,
            run_id: &run_id,
            step: 1,
            credential: "vault-row",
            estimate: Some(50),
            ordinary_model: true,
            precheck: super::super::Precheck::Ordinary,
            started: 1000,
            scope: None,
            cancel: &Default::default(),
        },
        None,
    )
    .await
    .unwrap();
    assert!(matches!(checked, ResultOfCheck::Ready));
    let observed = tracker.asks.lock().unwrap().clone();
    (run_id, observed)
}

#[tokio::test]
async fn run_approval_live_step_names_the_run_and_uses_its_plain_id() {
    let (run, asked) = questions(false).await;
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0]["run_id"], run);
    assert_eq!(asked[0]["request_id"], format!("{run}:step-1"));
}

#[tokio::test]
async fn run_approval_grantless_recovery_names_the_run_but_not_the_original_target() {
    let (run, asked) = questions(true).await;
    assert_eq!(asked.len(), 2);
    assert!(asked[0].get("run_id").is_none(), "a lookup is not a step");
    assert_eq!(asked[1]["run_id"], run);
    assert!(asked[1]["request_id"]
        .as_str()
        .unwrap()
        .starts_with("model-step-"));
}

#[tokio::test]
async fn run_approval_recovery_does_not_treat_a_refreeze_after_step_start_as_the_original_target() {
    let rig = ApprovalTestRig::without_replies().await;
    let run_id = rig.admission.run_id.clone();
    let mut auth_selection = json!({"credential_id": "new-vault-row"});
    FirstStepGrant {
        hold_id: HOLD.into(),
        issuer: ISSUER.into(),
        first_step_nanos: 99,
        request_input_tokens: 100,
        service_tier: "standard".into(),
        cache_credential: None,
    }
    .store_in(&mut auth_selection);
    let auth = Record::AuthRefrozen(AuthRefrozen {
        run_id: run_id.clone(),
        ts_ms: None,
        auth_selection,
        replaces: None,
    });
    let start = Record::StepStart(StepStart {
        run_id: run_id.clone(),
        step_id: 1,
        started_at_ms: None,
        answer_check: None,
        mid: None,
        account_ref: None,
        steers: vec![],
    });
    for (records, original) in [
        ([auth.clone(), start.clone()], true),
        ([start, auth], false),
    ] {
        let mut rig = ApprovalTestRig::without_replies().await;
        rig.writer.append(&records, true).await.unwrap();
        let budget = Arc::new(Tracker::default()).budget().from_recovery(true);
        let target = Target::for_step(&rig.writer, &budget, &run_id, 1).await;
        assert_eq!(target.original_target(ISSUER, HOLD), original);
    }
}
