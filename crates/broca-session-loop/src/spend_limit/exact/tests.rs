use std::sync::Arc;

use crate::spend_limit::approval_test_owner::Tracker;

#[tokio::test]
async fn run_approval_advertises_the_run_at_placement_only_to_a_capable_tracker() {
    for placement in [false, true] {
        let budget = Arc::new(Tracker {
            placement,
            ..Tracker::default()
        })
        .budget();
        assert_eq!(
            budget.names_approval_run(budget.exact_deadline()).await,
            placement
        );
    }
}
