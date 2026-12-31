use super::*;
use serde_json::json;

#[test]
fn first_step_grant_requires_an_explicit_price_even_for_a_sized_question() {
    let hold: BudgetHold = serde_json::from_value(json!({
        "hold_id": "hold", "owner": "tracker", "expires_at_ms": 60000
    }))
    .unwrap();
    assert!(RoutedBudgetHold::new(hold.clone(), Some((100, false)))
        .first_step_grant(None)
        .is_none());
    let mut free = hold;
    free.first_step_nanos = Some(0);
    let grant = RoutedBudgetHold::new(free, Some((100, false)))
        .first_step_grant(None)
        .unwrap();
    assert_eq!(grant.first_step_nanos, 0, "an explicit zero is a price");
}
