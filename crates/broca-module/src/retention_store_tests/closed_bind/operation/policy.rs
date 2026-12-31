use super::*;

pub(super) async fn rows(
    rig: &Rig,
    class: StorageClass,
    key: &BindIdentity,
) -> (Vec<BillingBinding>, usize) {
    let view = Session::view(
        rig.runtime.backend(class),
        addr(key),
        &triple(key),
        &deployment(),
    )
    .await
    .unwrap();
    let mut bindings = Vec::new();
    let mut writer_opens = 0;
    for (_, record) in view.open_log_records().await.unwrap() {
        match record {
            Record::BillingBinding(binding) => bindings.push(binding),
            Record::WriterOpened(_) => writer_opens += 1,
            _ => {}
        }
    }
    (bindings, writer_opens)
}

struct Case {
    name: &'static str,
    initial: Option<BillingBinding>,
    payer: PayerObservationKind,
    expected: OwnerPayerReply,
    appended: Option<BillingBinding>,
}

#[tokio::test]
async fn closed_bind_operation_policy_rows_confirm_only_the_decided_records() {
    use OwnerPayerReply::{
        Locked, Matched, ParentEnded, ParentPending, ScopeEnded, Uncertain, Unverified,
    };
    let rig = Rig::new("closed-bind-policy", Duration::from_secs(600)).await;
    let scope = stamped("owner");
    let lock = old(true).locked_copy().unwrap();
    let cases = [
        Case {
            name: "ordinary",
            initial: Some(old(false)),
            payer: ordinary(),
            expected: Matched,
            appended: None,
        },
        Case {
            name: "linked",
            initial: Some(old(true)),
            payer: linked("stored"),
            expected: Matched,
            appended: None,
        },
        Case {
            name: "locked",
            initial: Some(lock.clone()),
            payer: PayerObservationKind::Unverified,
            expected: Locked,
            appended: None,
        },
        Case {
            name: "changed",
            initial: Some(old(true)),
            payer: linked("different"),
            expected: Locked,
            appended: Some(lock),
        },
        Case {
            name: "first",
            initial: None,
            payer: ordinary(),
            expected: Matched,
            appended: Some(
                BillingBinding::initial(
                    false,
                    Some("presented".into()),
                    Some("another-project".into()),
                    1,
                )
                .unwrap(),
            ),
        },
        Case {
            name: "legacy-link",
            initial: None,
            payer: linked("new-link"),
            expected: Locked,
            appended: Some(BillingBinding::legacy_lock(1).unwrap()),
        },
        Case {
            name: "pending",
            initial: Some(old(true)),
            payer: PayerObservationKind::Live {
                epoch: 1,
                payer: ObservedPayer::ParentPending,
            },
            expected: ParentPending,
            appended: None,
        },
        Case {
            name: "ended",
            initial: Some(old(true)),
            payer: PayerObservationKind::Live {
                epoch: 1,
                payer: ObservedPayer::ParentEnded,
            },
            expected: ParentEnded,
            appended: None,
        },
        Case {
            name: "scope-ended",
            initial: Some(old(false)),
            payer: PayerObservationKind::ScopeEnded,
            expected: ScopeEnded,
            appended: None,
        },
        Case {
            name: "uncertain",
            initial: Some(old(false)),
            payer: PayerObservationKind::Uncertain,
            expected: Uncertain,
            appended: None,
        },
        Case {
            name: "unverified",
            initial: Some(old(false)),
            payer: PayerObservationKind::Unverified,
            expected: Unverified,
            appended: None,
        },
    ];
    for case in &cases {
        let key = rig.key(case.name);
        if case.name == "locked" {
            seed(
                &rig,
                CLASS,
                &key,
                &scope,
                Some(old(true)),
                case.initial.clone().map(Record::BillingBinding),
            )
            .await;
        } else {
            seed(&rig, CLASS, &key, &scope, case.initial.clone(), None).await;
        }
    }
    let syncs = sync_counter(&rig, CLASS);
    for Case {
        name,
        payer,
        expected,
        appended,
        ..
    } in cases
    {
        let key = rig.key(name);
        let (mut bindings, old_opens) = rows(&rig, CLASS, &key).await;
        let at = position(&rig, CLASS, &key).await;
        let auth = bind(&rig.registry, &key, &scope).await;
        rig.runtime.closed_payer_test.take_probes();
        let before_sync = syncs.load(Ordering::Relaxed);
        let result = submit(&rig.registry, auth, &scope, payer).await;
        let success = matches!(expected, Matched | Locked);
        let writing = appended.is_some();
        if success {
            let ready = result.unwrap();
            assert_held(&rig.registry, &key);
            publish(&rig.registry, ready, expected).await;
        } else {
            assert_eq!(result.err(), Some(expected), "{name}");
        }
        let probes = rig.runtime.closed_payer_test.take_probes();
        let n = |probe| probes.iter().filter(|&&e| e == probe).count();
        assert_eq!(n(Probe::Gate), usize::from(success), "{name}");
        assert_eq!(n(Probe::Lease), usize::from(success), "{name}");
        for probe in [
            Probe::WriteSlot,
            Probe::TailView,
            Probe::LoadWriter,
            Probe::SnapshotConfirmed,
            Probe::CloseWriter,
        ] {
            assert_eq!(n(probe), usize::from(writing), "{name}: {probe:?}");
        }
        assert_eq!(
            n(Probe::EmptyAppend),
            usize::from(success && !writing),
            "{name}"
        );
        assert_eq!(n(Probe::DirectorySync), 0, "{name}");
        assert_eq!(
            syncs.load(Ordering::Relaxed) - before_sync,
            if writing { 2 } else { usize::from(success) },
            "{name}"
        );
        bindings.extend(appended);
        assert_eq!(
            rows(&rig, CLASS, &key).await,
            (bindings, old_opens + usize::from(writing)),
            "{name}"
        );
        assert_eq!(position(&rig, CLASS, &key).await == at, !writing, "{name}");
        assert_released(&rig.registry, &key);
    }
}

#[tokio::test]
async fn closed_bind_operation_wrong_reference_kind_epoch_and_identity_refuse_even_when_locked() {
    let rig = Rig::new("closed-bind-scope-vetoes", Duration::from_secs(600)).await;
    let key = rig.key("locked");
    let mut scope = stamped("owner");
    scope.scope.scope_epoch = 2;
    seed(
        &rig,
        CLASS,
        &key,
        &scope,
        Some(old(true)),
        Some(Record::BillingBinding(old(true).locked_copy().unwrap())),
    )
    .await;
    let at = position(&rig, CLASS, &key).await;
    for changed in ["reference", "kind", "epoch", "identity"] {
        let auth = bind(&rig.registry, &key, &scope).await;
        let mut presented = scope.clone();
        match changed {
            "reference" => presented.scope.scope_ref = "different".into(),
            "kind" => presented.kind = ScopeKind::Other,
            "epoch" => presented.scope.scope_epoch = 1,
            "identity" => presented.scope.agent_id_frozen = true,
            _ => unreachable!(),
        }
        rig.runtime.closed_payer_test.take_probes();
        assert_eq!(
            submit(
                &rig.registry,
                auth,
                &presented,
                PayerObservationKind::Unverified
            )
            .await
            .err(),
            Some(OwnerPayerReply::Refused),
            "{changed}"
        );
        assert_eq!(
            rig.runtime.closed_payer_test.take_probes(),
            [Probe::OwnedTask, Probe::LeftMark, Probe::Decision]
        );
        assert_eq!(position(&rig, CLASS, &key).await, at);
    }
}
