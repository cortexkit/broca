use std::sync::Arc;

use crate::spend_limit::approval_test_owner::{Tracker, HOLD, ISSUER};

#[test]
fn run_approval_only_the_original_recovered_step_is_recovered() {
    let tracker = Arc::new(Tracker::default());
    let budget = tracker.budget().from_recovery(true);
    assert!(budget.recovering_named_step(4));
    assert!(budget.recovering_named_step(4));
    assert!(!budget.recovering_named_step(5));
}

#[test]
fn run_approval_rechecks_the_same_sign_in_on_a_replacement_hold() {
    let budget = Arc::new(Tracker::default()).budget();
    budget.exact_hold_answer(ISSUER, Some(HOLD.into()), None);
    budget.named_step_allowed(2, "key");
    budget.forget_check_on_changed_target(2, "key");
    assert!(budget.is_checked(2));
    budget.exact_hold_answer(ISSUER, Some("next-hold".into()), None);
    budget.forget_check_on_changed_target(2, "key");
    assert!(!budget.is_checked(2));
}

#[test]
fn run_approval_plain_step_id_belongs_to_the_original_target() {
    let budget = Arc::new(Tracker::default()).budget();
    assert!(budget.plain_step_target(2, "key", ISSUER, HOLD, true));
    assert!(!budget.plain_step_target(2, "key", ISSUER, "other-hold", true));
    assert!(!budget.plain_step_target(2, "other-key", ISSUER, HOLD, true));
    assert!(!budget.plain_step_target(2, "key", "other-issuer", HOLD, true));
    assert!(budget.plain_step_target(2, "key", ISSUER, HOLD, true));
}

#[tokio::test]
async fn run_approval_cleanup_names_only_the_ended_run() {
    let tracker = Arc::new(Tracker::default());
    for (run, ended) in [("paused", false), ("finished", true)] {
        let budget = Arc::new(tracker.budget());
        budget.exact_hold_answer(ISSUER, Some(HOLD.into()), None);
        if ended {
            budget.mark_run_ended();
        }
        budget
            .release(run, || async {
                panic!("the hold and issuer are already known")
            })
            .await;
    }
    assert_eq!(
        tracker.releases.lock().unwrap().as_slice(),
        [
            (None, HOLD.into(), Some(ISSUER.into())),
            (Some("finished".into()), HOLD.into(), Some(ISSUER.into())),
        ]
    );
}
