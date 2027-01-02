use super::*;

const LIMIT: AccountWaitState = AccountWaitState {
    since_ms: 10,
    cause_since_ms: 20,
    reason: AccountWaitReason::AccountLimit,
    next_ms: Some(50),
    pool_reset: None,
};

#[test]
fn send_wait_selection_depends_on_the_going_run_and_the_recorded_order() {
    let hold = SessionHoldState {
        on: true,
        rev: 1,
        reason: Some("some_future_hold".into()),
        changed_at_ms: 30,
        since_ms: Some(30),
        credit_ms: 0,
        credit_since_ms: None,
    };
    for (ordered, waits_for_run, promoted_into, list_can_join, joins_going) in [
        (true, false, None, false, false),
        (true, false, None, true, true),
        (true, true, None, false, true),
        (true, false, Some("current"), false, true),
        (true, false, Some("older"), true, false),
        (false, false, Some("current"), false, true),
        (false, false, None, false, false),
    ] {
        for held in [false, true] {
            let facts = PendingWaits {
                ordered,
                waits_for_run,
                promoted_into,
                services: ServiceWaits::default(),
                account_wait: Some(&LIMIT),
                unsettled: None,
            };
            for going in [true, false, true, false] {
                let context = WaitContext {
                    hold: held.then_some(&hold),
                    going_run: going.then_some("current"),
                };
                assert_eq!(
                    context.needs_order(&facts),
                    going && ordered && !waits_for_run && promoted_into.is_none()
                );
                let wait = context.active_wait(&facts, list_can_join, None);
                if going && joins_going {
                    assert!(wait.is_none());
                } else if held && !waits_for_run {
                    let wait = wait.unwrap().into_awaits(40);
                    assert_eq!(wait.since_ms, 30);
                    assert_eq!(
                        wait.reason,
                        Some(RunReason::Unknown("some_future_hold".into()))
                    );
                    assert_eq!(wait.party, AwaitParty::Person);
                    assert!(wait.person.is_none());
                    assert!(wait.next_ms.is_none());
                    assert!(wait.deadline_ms.is_none());
                } else {
                    assert!(
                        matches!(wait, Some(ActiveWait::Account(state)) if state.since_ms == 10)
                    );
                }
            }
        }
    }
}

#[test]
fn send_wait_clock_only_filters_account_next_and_never_ends_or_unmasks_a_send() {
    let context = WaitContext {
        hold: None,
        going_run: Some("current"),
    };
    let restart = RunAwaits::runner_restart(1, 2);
    let mut facts = PendingWaits {
        ordered: true,
        waits_for_run: false,
        promoted_into: None,
        services: ServiceWaits::default(),
        account_wait: None,
        unsettled: None,
    };
    let wait = |facts: &PendingWaits<'_>, joins, now| {
        context
            .active_wait(facts, joins, Some(&restart))
            .map(|wait| wait.into_awaits(now))
    };
    assert!(!context.needs_order(&facts));
    assert_eq!(wait(&facts, false, 60), Some(restart.clone()));
    facts.account_wait = Some(&LIMIT);
    for (now, next) in [(49, Some(50)), (50, None), (60, None)] {
        let awaits = wait(&facts, false, now).unwrap();
        assert_eq!(awaits.since_ms, 20);
        assert_eq!(awaits.next_ms, next);
        assert!(awaits.deadline_ms.is_none());
    }
    facts
        .services
        .apply(&broca_session_store::record::SendWaiting {
            submission_id: "example".into(),
            first_refused_ms: 30,
            at_ms: 30,
            reason: SendWaitReason::CredentialVaultUnavailable,
            waiting: true,
        });
    assert_eq!(
        wait(&facts, true, 900_000),
        Some(RunAwaits::credential_vault_unavailable(30))
    );
    facts.services.clear_active();
    assert!(matches!(
        context.active_wait(&facts, false, Some(&restart)),
        Some(ActiveWait::Account(_))
    ));
    assert_eq!(
        wait(&facts, true, 60),
        None,
        "no restart once the vault was asked"
    );
}
