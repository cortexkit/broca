use super::{ended, fold, started, FoldError, Operations, Record};
use crate::codec::{Digest, Message as _};
use crate::record::{BillingBinding, PartKind, PartRef, SessionAdopted, SessionOpening};

fn binding(linked: bool, agent: Option<&str>, project: Option<&str>, changed: bool) -> Record {
    Record::BillingBinding(BillingBinding::new_unchecked(
        linked,
        agent.map(str::to_owned),
        project.map(str::to_owned),
        changed,
    ))
}

fn assert_refused(operations: &mut Operations, record: &Record) -> FoldError {
    let before = operations.owner.clone();
    let error = operations.apply(record).unwrap_err();
    assert!(matches!(error, FoldError::BillingBinding(_)), "{error:?}");
    assert_eq!(operations.owner, before);
    error
}

#[test]
fn billing_binding_checked_copy_locks_without_changing_identity_or_encoding() {
    for linked in [false, true] {
        for (agent, project) in [
            (None, None),
            (Some(" agent "), None),
            (None, Some(" project ")),
            (Some(" agent "), Some(" project ")),
        ] {
            let first = BillingBinding::initial(
                linked,
                agent.map(str::to_owned),
                project.map(str::to_owned),
                0,
            )
            .unwrap();
            let lock = first.locked_copy().unwrap();
            assert_eq!(
                Record::BillingBinding(first).encode_body(),
                binding(linked, agent, project, false).encode_body()
            );
            assert_eq!(lock.billed_to_parent(), linked);
            assert_eq!((lock.agent_id(), lock.project_id()), (agent, project));
            assert!(lock.changed());
            assert!(lock.locked_copy().is_err());
            assert_eq!(
                Record::BillingBinding(lock).encode_body(),
                binding(linked, agent, project, true).encode_body()
            );
        }
    }
}

#[test]
fn billing_binding_checked_first_records_reject_blank_ids_and_invalid_run_counts() {
    for linked in [false, true] {
        for blank in ["", " \t\n"] {
            assert!(BillingBinding::initial(linked, Some(blank.into()), None, 0).is_err());
            assert!(BillingBinding::initial(linked, None, Some(blank.into()), 0).is_err());
        }
    }
    assert!(BillingBinding::initial(true, None, None, 1).is_err());
    assert!(BillingBinding::initial(false, Some(" ordinary ".into()), None, 1).is_ok());
    assert!(BillingBinding::legacy_lock(0).is_err());
    let lock = BillingBinding::legacy_lock(1).unwrap();
    assert!(!lock.billed_to_parent());
    assert_eq!((lock.agent_id(), lock.project_id()), (None, None));
    assert!(lock.changed());
    assert_eq!(
        Record::BillingBinding(lock).encode_body(),
        binding(false, None, None, true).encode_body()
    );
}

#[test]
fn billing_binding_checked_records_reserve_room_for_the_lock_bit() {
    use crate::segment::{ledger_body_fits, MAX_BLOCK};

    // The binding fits before locking, but adding the lock bit exceeds the record size limit.
    let agent = "x".repeat(MAX_BLOCK - (64 << 10) - 16 - 5);
    let unlocked = BillingBinding::new_unchecked(false, Some(agent.clone()), None, false);
    assert!(ledger_body_fits(unlocked.encode().len()));
    assert!(unlocked.locked_copy().is_err());
    drop(unlocked);
    assert!(BillingBinding::initial(false, Some(agent), None, 0).is_err());
}

#[test]
fn first_billing_binding_preserves_each_optional_identity_member() {
    assert!(Operations::default().owner.billing_binding().is_none());
    for (linked, agent, project) in [
        (true, Some("  agent / 1  "), Some("project / 2\t")),
        (true, None, None),
        (true, None, Some("project")),
        (true, Some("agent"), None),
        (false, None, None),
    ] {
        let record = binding(linked, agent, project, false);
        let decoded = Record::decode(record.kind(), &record.encode_body()).unwrap();
        let state = fold(&[decoded]).unwrap();
        let binding = state.owner.billing_binding().unwrap();
        assert_eq!(binding.billed_to_parent(), linked);
        assert_eq!(binding.agent_id(), agent);
        assert_eq!(binding.project_id(), project);
        assert!(!binding.changed());
    }
}

#[test]
fn billing_binding_opening_without_a_run_is_not_legacy_use_or_a_reset() {
    let principal = serde_json::json!(broca_protocol::BindPrincipal::Reserved {
        module_id: "synthetic-owner".into(),
    });
    let opening = Record::SessionAdopted(Box::new(SessionAdopted {
        send_id: "apply".into(),
        plan_identity: "plan".into(),
        last_ordinal: None,
        opening: Some(SessionOpening {
            import_generation: None,
            scope: serde_json::json!({"owner": principal, "ref": "fixture", "scope_epoch": 1}),
            principal,
            setup: vec![PartRef {
                kind: PartKind::Plan,
                digest: Digest([1; 32]),
            }],
            manifest: serde_json::json!({"plan_identity": "plan"}),
        }),
        at_ms: None,
        request_plan_digest: None,
        retention_policy: None,
    }));
    let first = binding(true, Some("agent"), Some("project"), false);
    let latch = binding(true, Some("agent"), Some("project"), true);
    let opened = fold(&[opening.clone(), first.clone()]).unwrap();
    assert_eq!(opened.owner.episodes, 0);
    assert!(opened.owner.opened_plan.is_some());
    assert!(opened.owner.billing_binding().unwrap().billed_to_parent());
    let locked = fold(&[first, latch.clone(), opening]).unwrap();
    let Record::BillingBinding(expected) = &latch else {
        unreachable!();
    };
    assert!(locked.owner.opened_plan.is_some());
    assert_eq!(locked.owner.billing_binding(), Some(expected));
}

#[test]
fn billing_binding_legacy_use_counts_each_preceding_run_start() {
    let linked = binding(true, None, None, false);
    let ordinary = binding(false, Some("agent"), Some("project"), false);
    let legacy_lock = binding(false, None, None, true);
    for seeded in [false, true] {
        let start = started("r", seeded);
        let mut used = fold(std::slice::from_ref(&start)).unwrap();
        assert_eq!(used.owner.episodes, 1);
        assert_refused(&mut used, &linked);
        for invalid in [
            binding(true, None, None, true),
            binding(false, Some("agent"), None, true),
            binding(false, None, Some("project"), true),
        ] {
            assert_refused(&mut used, &invalid);
        }
        let locked = fold(&[start.clone(), legacy_lock.clone()]).unwrap();
        let value = locked.owner.billing_binding().unwrap();
        assert!(!value.billed_to_parent());
        assert_eq!((value.agent_id(), value.project_id()), (None, None));
        assert!(value.changed());
        assert!(!fold(&[start, ordinary.clone()])
            .unwrap()
            .owner
            .billing_binding()
            .unwrap()
            .changed());
    }
    assert_refused(&mut Operations::default(), &legacy_lock);
}

#[test]
fn billing_binding_latch_after_later_runs_keeps_identity_and_is_permanent() {
    let first = binding(true, Some("private-agent"), Some("private-project"), false);
    let latch = binding(true, Some("private-agent"), Some("private-project"), true);
    let mut state = fold(&[first.clone(), started("r", false), ended("r")]).unwrap();
    for invalid in [
        first.clone(),
        binding(false, Some("private-agent"), Some("private-project"), true),
        binding(true, None, Some("private-project"), true),
        binding(true, Some("private-agent"), Some("other-project"), true),
        binding(true, Some("private-agent"), Some(" "), true),
    ] {
        let error = format!("{:?}", assert_refused(&mut state, &invalid));
        assert!(!error.contains("private-agent"));
        assert!(!error.contains("private-project"));
        assert!(!error.contains("other-project"));
    }
    state.apply(&latch).unwrap();
    assert_refused(&mut state, &latch);
    assert_refused(&mut state, &first);
    state.apply(&started("later", false)).unwrap();
    state.apply(&ended("later")).unwrap();
    let Record::BillingBinding(expected) = &latch else {
        unreachable!();
    };
    assert_eq!(state.owner.billing_binding(), Some(expected));
    assert_eq!(state.owner.episodes, 2);

    assert_eq!(
        serde_json::to_value(&latch).unwrap(),
        serde_json::json!({"kind":"BillingBinding"})
    );
    let debug = format!("{latch:?} {:?}", state.owner);
    assert!(!debug.contains("private-agent"));
    assert!(!debug.contains("private-project"));
    assert!(crate::idindex::record_ids(&latch).is_empty());
    assert!(latch.activity_ms().is_none());
}
