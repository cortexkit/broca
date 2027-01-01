use super::{tests_mid_run_refresh, waits_for_view};
use broca_session_store::{
    fold::operations::Operations,
    record::{ModelFollow, Record, SessionRefresh},
    synthetic::{Runs, Shape},
};
use serde_json::json;

fn pending_refresh(policy: &str, different_model: bool) -> Operations {
    let mut records = Runs::new(&Shape::production(4), 0).start("r1");
    let Record::RunStart(start) = &mut records[0][0] else {
        panic!("the first record must start the run");
    };
    start.run_choices = Some(json!({"config": {"mid_run_apply": true}}));
    start.model_follow = Some(Box::new(ModelFollow { tier: None }));
    let selection = json!({
        "provider": start.model.provider_module_id,
        "model": if different_model { "next-model" } else { start.model.model_id.as_str() },
    });
    let mut operations = Operations::default();
    operations.apply(&records[0][0]).unwrap();
    operations
        .apply(&Record::SessionRefresh(SessionRefresh {
            generation: 1,
            policy: policy.into(),
            run_in_progress: true,
            applies_from_next_run: different_model,
            setup: vec![],
            manifest: None,
            selection: Some(selection),
            refetch: vec![],
            system_note: None,
            accepted_at_ms: Some(12),
            model_timing: None,
        }))
        .unwrap();
    assert_eq!(
        operations
            .plan
            .as_ref()
            .unwrap()
            .pending
            .as_ref()
            .unwrap()
            .policy,
        policy
    );
    assert_eq!(operations.model_wait_blocks_plan(), different_model);
    operations
}

#[test]
fn a_model_wait_blocks_a_refresh_at_the_next_step() {
    let policy = broca_core::plan_notes::NOTES_UNTIL_REBUILD;
    assert!(tests_mid_run_refresh(&pending_refresh(policy, false), 2));
    assert!(!tests_mid_run_refresh(&pending_refresh(policy, true), 2));
}

#[test]
fn a_model_wait_blocks_a_refresh_at_a_view_point() {
    let policy = broca_protocol::session_change::ON_NEXT_VIEW;
    assert!(waits_for_view(&pending_refresh(policy, false)));
    assert!(!waits_for_view(&pending_refresh(policy, true)));
}
