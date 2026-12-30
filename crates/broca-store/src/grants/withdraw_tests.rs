//! A caller takes back a call that waits for the person's consent.

use super::*;

const NOW: i64 = 2000;
const ENDED: &str = "{\"ended\":\"withdrawn\"}";

fn scope(epoch: u64) -> ScopeIdentity {
    ScopeIdentity {
        owner: "reserved:owner".into(),
        scope_ref: "run".into(),
        scope_epoch: epoch,
    }
}

/// Hold a call of `caller` under `call_key`, at the scope's second epoch, on the filed card.
fn hold(store: &GrantsStore, caller: &str, call_key: &str) -> HeldCall {
    let batch_id = format!("{caller}-{call_key}");
    store
        .hold(HoldRequest {
            batch_id: batch_id.clone(),
            project_id: None,
            scope: scope(2),
            batch_scope: crate::system_one::BatchScope::Run {
                agent_id: "agent".into(),
                run_id: "run".into(),
            },
            principal: caller.into(),
            call_key: call_key.into(),
            agent_id: "agent".into(),
            provider: "provider".into(),
            model: "provider/model".into(),
            request: "{}".into(),
            args_digest: "digest".into(),
            frozen_row: "{}".into(),
            trust_id: None,
            dedup_key: "card".into(),
            admitted_at_ms: 1000,
        })
        .unwrap();
    store
        .put_card(&Card {
            project_id: None,
            dedup_key: "card".into(),
            scope: scope(2),
            agent_id: "agent".into(),
            provider: "provider".into(),
            content: "{}".into(),
            card_id: Some("card-1".into()),
            state: CardState::Pending,
        })
        .unwrap();
    store.lookup(&batch_id, NOW).unwrap().unwrap()
}

fn allow(store: &GrantsStore) {
    store
        .apply_answer(
            &scope(2),
            CardAnswer {
                dedup_key: "card".into(),
                card_id: "card-1".into(),
                decision: Decision::Allow24h,
                run_live: true,
                answered_at_ms: None,
            },
            NOW,
        )
        .unwrap();
}

fn withdraw(store: &GrantsStore, caller: &str, call_key: &str, epoch: u64) -> Withdrawal {
    store
        .withdraw(caller, call_key, Some(&scope(epoch)), ENDED, NOW)
        .unwrap()
}

/// The person's "Allow" and the caller's withdrawal reach the same call. Whichever commits first
/// decides, and the other one changes nothing.
#[test]
fn a_withdrawal_and_an_approval_have_one_winner() {
    let store = GrantsStore::open_in_memory().unwrap();
    let call = hold(&store, "reserved:caller", "taken-back");
    allow(&store);
    let Withdrawal::Found { call: ended, .. } =
        withdraw(&store, "reserved:caller", "taken-back", 2)
    else {
        panic!("the caller's own call was not found");
    };
    assert_eq!(ended.state, HeldState::Final);
    let result = ended.final_result.unwrap();
    assert_eq!(result.kind, FinalKind::NotStarted);
    assert_eq!(result.body, ENDED);
    assert!(!store.authorize(&call.batch_id, "card-1", 0, NOW).unwrap());
    assert_eq!(
        store
            .late_results("reserved:caller", 0, 10, NOW)
            .unwrap()
            .len(),
        1
    );

    let store = GrantsStore::open_in_memory().unwrap();
    let call = hold(&store, "reserved:caller", "approved");
    allow(&store);
    assert!(store.authorize(&call.batch_id, "card-1", 0, NOW).unwrap());
    let Withdrawal::Found {
        call: running,
        unwanted_card,
    } = withdraw(&store, "reserved:caller", "approved", 2)
    else {
        panic!("the caller's own call was not found");
    };
    assert_eq!(running.state, HeldState::Authorized);
    assert_eq!(unwanted_card, None);
    assert_eq!(
        store.lookup(&call.batch_id, NOW).unwrap().unwrap().state,
        HeldState::Authorized
    );
}

/// Only the caller that raised the call reaches it, and only from the call's scope at its epoch or
/// a later one.
#[test]
fn a_call_is_withdrawn_only_by_its_caller_from_its_own_scope() {
    let store = GrantsStore::open_in_memory().unwrap();
    let call = hold(&store, "reserved:caller", "key");
    assert_eq!(
        withdraw(&store, "reserved:other", "key", 2),
        Withdrawal::Unknown
    );
    assert_eq!(
        withdraw(&store, "reserved:caller", "other-key", 2),
        Withdrawal::Unknown
    );
    let mut other_run = scope(2);
    other_run.scope_ref = "other-run".into();
    let mut other_owner = scope(2);
    other_owner.owner = "reserved:other".into();
    for asked in [Some(&scope(1)), Some(&other_run), Some(&other_owner), None] {
        assert_eq!(
            store
                .withdraw("reserved:caller", "key", asked, ENDED, NOW)
                .unwrap(),
            Withdrawal::AnotherScope
        );
    }
    assert_eq!(
        store.lookup(&call.batch_id, NOW).unwrap().unwrap().state,
        HeldState::Held
    );
    assert!(matches!(
        withdraw(&store, "reserved:caller", "key", 3),
        Withdrawal::Found { call, .. } if call.state == HeldState::Final
    ));
}

/// The card is unwanted only once the last call that waits on it was taken back, and a repeat of
/// the request finds the call ended.
#[test]
fn the_last_withdrawn_call_leaves_its_card_unwanted() {
    let store = GrantsStore::open_in_memory().unwrap();
    hold(&store, "reserved:caller", "first");
    hold(&store, "reserved:caller", "second");
    for (key, unwanted) in [
        ("first", None),
        ("second", Some("card".to_owned())),
        ("second", None),
    ] {
        let Withdrawal::Found {
            call,
            unwanted_card,
        } = withdraw(&store, "reserved:caller", key, 2)
        else {
            panic!("the caller's own call was not found");
        };
        assert_eq!(call.state, HeldState::Final);
        assert_eq!(unwanted_card, unwanted, "{key}");
    }
}
