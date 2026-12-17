//! The adapter's `turn_end_word` fixtures: broca declares the group, and every case's session
//! starts as a head in the session store with a plan the kit can amend or refresh.

use super::*;

#[test]
fn turn_end_word_fixtures_declare_the_group_and_supply_a_plan_without_the_word() {
    let subject = held_call_tests::subject(Arc::new(Shared::default()));
    let declared = subject.capabilities();
    for group in [
        Capability::Plans,
        Capability::PlanView,
        Capability::SessionChange,
        Capability::TurnEndWord,
    ] {
        assert!(declared.contains(&group), "{group:?}");
    }

    for session in [
        "cf-turn-end-word-refused-1",
        "cf-turn-end-word-change-2",
        "cf-turn-end-word-ingress-3",
    ] {
        let fields = subject.send_fields(session, true);
        let plan = fields["plan"]
            .as_object()
            .expect("an admission plan for the kit to amend");
        assert!(!plan.contains_key("turn_end_word"), "{session}");
        // `session.plan_view` serves only heads kept in the session store.
        assert_eq!(fields["session_class"], "head", "{session}");
    }
}
