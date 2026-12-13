use super::*;
use broca_records::record::RefusalFallbackPhase;
use broca_session_store::fold::operations::{AppliedView, Operations, ViewSlot};

fn plan() -> ClientPlan {
    ClientPlan {
        routes: vec![("cyber".into(), vec!["claude-opus-4-8".into()])],
        targets: vec![ClientTarget {
            model: ModelHandle::new("anthropic", "claude-opus-4-8"),
            context_limit: None,
        }],
    }
}

/// A session whose round on Opus 4.8 has steps left, its last step sent on `account` with view
/// `view`, and the view `applied` now in force.
fn operations(account: Option<&str>, view: Option<u64>, applied: Option<u64>) -> Operations {
    let schedule = RefusalFallbackSchedule {
        source: ModelHandle::new("anthropic", "claude-opus-5-5"),
        fallback: ModelHandle::new("anthropic", "claude-opus-4-8"),
        phase: RefusalFallbackPhase::Fallback { remaining: 5 },
        re_refusals: 0,
        updated_at_ms: Some(1),
        category: Some("cyber".into()),
        deferred: false,
        idle_ttl_ms: None,
        idle_since_ms: None,
        kept_prefix_messages: None,
        round_account: account.map(str::to_owned),
        round_view: view,
        kept_prefix_digest: None,
    };
    Operations {
        refusal_schedule: Some(serde_json::to_value(schedule).unwrap()),
        view_applied: applied.map(|version| AppliedView {
            step_id: 3,
            view: ViewSlot {
                version,
                checksum: "c".into(),
            },
        }),
        ..Operations::default()
    }
}

fn decide_on(operations: &Operations, account: Option<&str>) -> Route {
    let clock = Clock {
        now_ms: Some(10),
        ttl_ms: None,
        account: account.map(str::to_owned),
    };
    decide(
        operations,
        &broca_session_store::fold::conversation::Conversation::new(false),
        &[],
        &broca_core::provider::StubProvider::new(Vec::new()),
        plan(),
        true,
        clock,
    )
    .unwrap()
}

/// A round goes on while its steps are sent on the account and with the view its last step had.
#[test]
fn a_round_goes_on_with_the_same_account_and_view() {
    let route = decide_on(&operations(Some("a"), Some(2), Some(2)), Some("a"));
    assert_eq!(route.route, StepRoute::Fallback);
    let route = decide_on(&operations(Some("a"), Some(0), None), Some("a"));
    assert_eq!(route.route, StepRoute::Fallback, "no view before or now");
}

/// A step on another account than the round's last step goes back to the run's own model,
/// and the round it ends counts as used up.
#[test]
fn an_account_move_ends_the_round_before_the_step() {
    let route = decide_on(&operations(Some("a"), Some(2), Some(2)), Some("b"));
    assert_eq!(route.route, StepRoute::Source);
    let ended = route.client.as_ref().unwrap().start.clone().unwrap();
    assert_eq!(ended.phase, RefusalFallbackPhase::Probe { clean: 0 });
}

/// A step with another compaction view applied than the round's last step goes back too.
#[test]
fn a_view_change_ends_the_round_before_the_step() {
    for applied in [Some(3), None] {
        let route = decide_on(&operations(Some("a"), Some(2), applied), Some("a"));
        assert_eq!(route.route, StepRoute::Source, "{applied:?}");
    }
    let route = decide_on(&operations(Some("a"), Some(0), Some(1)), Some("a"));
    assert_eq!(
        route.route,
        StepRoute::Source,
        "a first view after the round began"
    );
}

/// A schedule recorded without the account and view (an older writer, or a reader that
/// dropped them) never ends the round for either.
#[test]
fn a_schedule_without_them_goes_on() {
    let route = decide_on(&operations(None, None, Some(7)), Some("b"));
    assert_eq!(route.route, StepRoute::Fallback);
}
