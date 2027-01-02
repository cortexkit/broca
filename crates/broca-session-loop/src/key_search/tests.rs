use super::{after_return, classify_limit, AfterReturn, LimitKind, Round, MAX_LIMITED_KEYS};
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::record::{
    KeySearch, KeySearchLimit, KeySearchOutcome, KeySearchStage, StepSpendTerms,
};
use serde_json::json;

#[test]
fn key_search_needs_the_spend_wait_writer_and_never_switches_on_prepaid_refusals() {
    use super::{feature_available, may_use_another_key};
    for (paid, search, spend_wait, expected) in [
        (false, false, false, false),
        (false, true, false, false),
        (false, false, true, false),
        (true, false, true, true),
        (false, true, true, true),
        (true, true, true, true),
    ] {
        assert_eq!(
            may_use_another_key(paid, feature_available(search, spend_wait)),
            expected
        );
    }
}

#[test]
fn key_search_eligibility_accepts_a_no_decision_admission_but_not_pinned_keys() {
    let selection = serde_json::from_value(json!({
        "credential_id":"a", "resolved_credential_id":"a", "auth_method":"apikey",
        "account_decision":{"path":"routed","admission_id":"r","conversation_key":"affinity"},
    }))
    .unwrap();
    let account = serde_json::from_value(json!({"method":"apikey","account":"account"})).unwrap();
    let credential =
        serde_json::from_value(json!({"method":"apikey","credential_id":"a"})).unwrap();
    assert!(super::can_start(Some(None), Some(&selection), "r"));
    for pinned in [None, Some(Some(&account)), Some(Some(&credential))] {
        assert!(!super::can_start(pinned, Some(&selection), "r"));
    }
}

#[test]
fn key_search_ids_distinguish_run_step_round_and_extension() {
    let first = Round {
        run_id: "run",
        step_id: 1,
        number: 1,
    };
    let admission = first.admission_id();
    assert!(broca_records::admission_id::is_of_run(&admission, "run"));
    assert_eq!(first.request_id(None), admission);
    let extension = first.request_id(Some("hold"));
    assert_ne!(extension, admission);
    for next in [
        Round {
            run_id: "run-2",
            ..first
        },
        Round {
            step_id: 2,
            ..first
        },
        Round { number: 2, ..first },
    ] {
        assert_ne!(next.admission_id(), admission);
        assert_ne!(next.request_id(Some("hold")), extension);
    }
    assert_eq!(first.admission_id(), admission);
    assert_eq!(first.request_id(Some("hold")), extension);
}

#[test]
fn key_search_only_excludes_the_key_that_its_own_limit_refused() {
    for (limit, expected) in [
        (json!({"scope":"sign_in","id":"a"}), LimitKind::OwnKey),
        (
            json!({"scope":"sign_in","id":"a","reason":"limit_reached"}),
            LimitKind::OwnKey,
        ),
        (json!({"scope":"sign_in","id":"b"}), LimitKind::Wider),
        (json!({"scope":"project","id":"a"}), LimitKind::Wider),
        (
            json!({"scope":"sign_in","id":"a","reason":"declined"}),
            LimitKind::Declined,
        ),
        (
            json!({"scope":"sign_in","id":"a","reason":"totals_unsynced"}),
            LimitKind::Unanswered,
        ),
        (
            json!({"scope":"sign_in","id":"a","reason":"future"}),
            LimitKind::Wider,
        ),
    ] {
        assert_eq!(classify_limit(&limit.into(), "a"), expected);
    }
}

#[test]
fn key_search_returned_grant_uses_recorded_outcome_or_the_next_round() {
    let mut search = KeySearch {
        run_id: "run".into(),
        step_id: 3,
        round: 17,
        terms: StepSpendTerms::read(Raw::Len(br#"{"kind":"model"}"#)).unwrap(),
        limited: vec![],
        stage: KeySearchStage::Returning,
        question: None,
        grant: None,
        grant_terms: None,
        outcome: None,
    };
    for key in 0..MAX_LIMITED_KEYS {
        let Some(AfterReturn::Ask(round)) = after_return(&search) else {
            panic!("the search stopped after {key} keys");
        };
        assert_eq!((round.run_id, round.step_id, round.number), ("run", 3, 18));
        let key = format!("key-{key}");
        search.limited.push(KeySearchLimit {
            limit: json!({"scope":"sign_in","id":key}).into(),
            credential_id: key,
        });
    }
    assert!(matches!(
        after_return(&search),
        Some(AfterReturn::Over(None))
    ));
    let outcome = KeySearchOutcome {
        limit: Some(json!({"scope":"project","id":"p","future_member":[1]}).into()),
        keys_exhausted: None,
    };
    search.outcome = Some(Box::new(outcome.clone()));
    for _ in [0, 1] {
        assert!(
            matches!(after_return(&search), Some(AfterReturn::Over(Some(old))) if *old == outcome)
        );
        search.limited.truncate(1);
    }
}
