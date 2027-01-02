use broca_session_store::{head, session::StoredLedger};

use super::*;

enum Expected {
    Immediate(PayerObservationStatus),
    Planned(PayerObservationStatus, Option<BillingBinding>),
    PlanFailure,
}

use Expected::{Immediate, PlanFailure, Planned};

struct Case {
    name: &'static str,
    shown: BindScope,
    queried: SessionScope,
    observed: PayerObservationKind,
    recorded: Option<Value>,
    episodes: u64,
    initial: Option<BillingBinding>,
    head_uncertain: bool,
    expected: Expected,
}

fn case(name: &'static str, observed: PayerObservationKind, expected: Expected) -> Case {
    Case {
        name,
        shown: presented(scope(5)),
        queried: scope(5),
        observed,
        recorded: Some(raw(&scope(5))),
        episodes: 0,
        initial: None,
        head_uncertain: false,
        expected,
    }
}

fn planned_cases() -> Vec<Case> {
    let linked = binding(&a(), 0);
    let linked_lock = linked.locked_copy().unwrap();
    let ordinary_a = payer(false, Some("a"), Some("p"));
    let ordinary_b = payer(false, Some("b"), Some("other-project"));
    let ordinary = binding(&ordinary_a, 0);
    let unnamed = payer(false, None, None);
    vec![
        case(
            "first link",
            live(5, a()),
            Planned(Matched, Some(linked.clone())),
        ),
        Case {
            episodes: 2,
            ..case(
                "first linked observation on legacy history",
                live(5, a()),
                Planned(Locked, Some(BillingBinding::legacy_lock(2).unwrap())),
            )
        },
        Case {
            episodes: 1,
            ..case(
                "first ordinary observation on legacy history",
                live(5, ordinary_a),
                Planned(Matched, Some(ordinary.clone())),
            )
        },
        case(
            "first unnamed ordinary payer",
            live(5, unnamed.clone()),
            Planned(Matched, Some(binding(&unnamed, 0))),
        ),
        Case {
            initial: Some(ordinary.clone()),
            ..case(
                "different ordinary payers",
                live(5, ordinary_b.clone()),
                Planned(Matched, None),
            )
        },
        Case {
            initial: Some(ordinary.clone()),
            ..case(
                "linked after ordinary",
                live(5, a()),
                Planned(Locked, Some(ordinary.locked_copy().unwrap())),
            )
        },
        Case {
            shown: presented(scope(6)),
            initial: Some(linked.clone()),
            ..case("linked renewal", live(6, a()), Planned(Matched, None))
        },
        Case {
            initial: Some(linked.clone()),
            ..case(
                "different linked agent",
                live(5, b()),
                Planned(Locked, Some(linked_lock.clone())),
            )
        },
        Case {
            initial: Some(linked.clone()),
            ..case(
                "different linked project",
                live(5, payer(true, Some("a"), Some("other-project"))),
                Planned(Locked, Some(linked_lock.clone())),
            )
        },
        Case {
            initial: Some(linked.clone()),
            ..case(
                "ordinary after linked",
                live(5, ordinary_b),
                Planned(Locked, Some(linked_lock.clone())),
            )
        },
        Case {
            initial: Some(linked_lock),
            ..case(
                "former payer after lock",
                live(5, a()),
                Planned(Locked, None),
            )
        },
        Case {
            head_uncertain: true,
            initial: Some(linked),
            ..case(
                "lock supplied by the head floor",
                PayerObservationKind::Unverified,
                Planned(Locked, None),
            )
        },
        case(
            "invalid first binding",
            invalid_first_binding(),
            PlanFailure,
        ),
    ]
}

fn invalid_first_binding() -> PayerObservationKind {
    // The production stamp converter classifies blank IDs as non-comparable. A synthetic
    // comparable answer with a blank ID reaches the store's first-binding validation.
    live(5, payer(true, Some(" "), Some("p")))
}

fn scope_cases(stored: Option<BillingBinding>) -> Vec<Case> {
    let mut cases = vec![
        Case {
            recorded: None,
            episodes: 1,
            ..case("missing scope", live(5, a()), Immediate(Refused))
        },
        Case {
            recorded: Some(json!(["unreadable"])),
            episodes: 1,
            ..case("unreadable scope", live(5, a()), Immediate(Refused))
        },
        Case {
            shown: BindScope {
                kind: ScopeKind::Other,
                ..presented(scope(5))
            },
            ..case("wrong kind", live(5, a()), Immediate(Refused))
        },
        Case {
            shown: presented(scope(4)),
            queried: scope(4),
            ..case("regressed epoch", live(4, a()), Immediate(Refused))
        },
        case(
            "observation newer than stamp",
            live(6, a()),
            Immediate(Refused),
        ),
        Case {
            queried: scope(6),
            ..case(
                "observation older than queried epoch",
                live(5, a()),
                Immediate(Refused),
            )
        },
    ];
    type ScopeChange = (&'static str, fn(&mut SessionScope));
    let changes: [ScopeChange; 7] = [
        ("wrong reference", |s| s.scope_ref = "foreign-ref".into()),
        ("different sender", |s| {
            s.sender = Some(principal("other-sender"))
        }),
        ("different agent", |s| {
            s.agent_id = Some("other-agent".into())
        }),
        ("different agent freeze", |s| s.agent_id_frozen = true),
        ("different scope owner", |s| {
            s.owner = principal("other-scope-owner")
        }),
        ("flow", |s| s.flow_id = Some("flow".into())),
        ("run", |s| s.run_id = Some("run".into())),
    ];
    for (name, change) in changes {
        let mut foreign = scope(5);
        change(&mut foreign);
        for (shown, queried) in [
            (scope(5), foreign.clone()),
            (foreign.clone(), foreign.clone()),
        ] {
            cases.push(Case {
                shown: presented(shown),
                queried,
                ..case(name, live(5, a()), Immediate(Refused))
            });
        }
    }
    for row in &mut cases {
        row.initial.clone_from(&stored);
    }
    cases
}

/// The same binds of a chat that no parent ever paid for, with a stamp that names no such parent:
/// an older epoch, another scope, and another agent. What a send may do there isn't a question of
/// its payer.
fn ordinary_scope_cases(stored: Option<BillingBinding>) -> Vec<Case> {
    let ordinary = || payer(false, Some("a"), Some("p"));
    let mut cases = vec![
        Case {
            shown: presented(scope(4)),
            queried: scope(4),
            ..case(
                "ordinary, regressed epoch",
                live(4, ordinary()),
                Immediate(NothingToCompare),
            )
        },
        Case {
            shown: BindScope {
                kind: ScopeKind::Other,
                ..presented(scope(5))
            },
            ..case(
                "ordinary, wrong kind",
                live(5, ordinary()),
                Immediate(Refused),
            )
        },
    ];
    type ScopeChange = (&'static str, fn(&mut SessionScope), PayerObservationStatus);
    let changes: [ScopeChange; 4] = [
        (
            "ordinary, wrong reference",
            |s| s.scope_ref = "foreign-ref".into(),
            NothingToCompare,
        ),
        (
            "ordinary, different agent",
            |s| s.agent_id = Some("other-agent".into()),
            NothingToCompare,
        ),
        (
            "ordinary, flow",
            |s| s.flow_id = Some("flow".into()),
            Refused,
        ),
        ("ordinary, run", |s| s.run_id = Some("run".into()), Refused),
    ];
    for (name, change, status) in changes {
        let mut foreign = scope(5);
        change(&mut foreign);
        cases.push(Case {
            shown: presented(foreign.clone()),
            queried: foreign,
            ..case(name, live(5, ordinary()), Immediate(status))
        });
    }
    for row in &mut cases {
        row.initial.clone_from(&stored);
    }
    cases
}

fn copy_kind(kind: &PayerObservationKind) -> PayerObservationKind {
    use ObservedPayer::{Linked, Ordinary};
    use OrdinaryPayer::{BlankId, Comparable};
    match kind {
        PayerObservationKind::Live { epoch, payer } => PayerObservationKind::Live {
            epoch: *epoch,
            payer: match payer {
                Linked(payer) => Linked(payer.clone()),
                Ordinary(Comparable(payer)) => Ordinary(Comparable(payer.clone())),
                Ordinary(BlankId) => Ordinary(BlankId),
                Ordinary(OrdinaryPayer::ParentPending) => Ordinary(OrdinaryPayer::ParentPending),
                Ordinary(OrdinaryPayer::ParentEnded) => Ordinary(OrdinaryPayer::ParentEnded),
                ObservedPayer::ParentPending => ObservedPayer::ParentPending,
                ObservedPayer::ParentEnded => ObservedPayer::ParentEnded,
            },
        },
        PayerObservationKind::ScopeEnded => PayerObservationKind::ScopeEnded,
        PayerObservationKind::Uncertain => PayerObservationKind::Uncertain,
        PayerObservationKind::Unverified => PayerObservationKind::Unverified,
    }
}

async fn run_case<B: SessionBackend>(store: B, cipher: Cipher, row: Case) {
    let Case {
        name,
        shown,
        queried,
        observed,
        recorded,
        episodes,
        initial,
        head_uncertain,
        expected,
    } = row;
    let deployment = key(cipher);
    let mut session = create(&store, cipher).await;
    if episodes == 0 {
        let scope = serde_json::from_value(recorded.clone().unwrap()).unwrap();
        open_with_plan(&mut session, &scope).await;
    }
    if let Some(binding) = initial.as_ref() {
        if binding.changed() {
            let prior = BillingBinding::initial(
                binding.billed_to_parent(),
                binding.agent_id().map(str::to_owned),
                binding.project_id().map(str::to_owned),
                0,
            )
            .unwrap();
            put_binding(&mut session, &prior).await;
        }
        put_binding(&mut session, binding).await;
    }
    for episode in 0..episodes {
        let run = format!("prior-{episode}");
        session
            .append(&[start(&run, recorded.clone(), false), end(&run)], true)
            .await
            .unwrap();
    }
    session.close().await.unwrap();

    let original = if head_uncertain {
        // Mark only the persisted head. The log still contains the original unlocked binding.
        let (bytes, version) = store.read_head(&addr()).await.unwrap().unwrap();
        let (mut current, data_key) = head::open(&bytes, &deployment).unwrap();
        current.billing_uncertain = Some(true);
        store
            .write_head(
                &addr(),
                &head::seal(&current, &data_key),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();
        Some(initial.unwrap().locked_copy().unwrap())
    } else {
        initial
    };

    let projected =
        StoredLedger::project_at(&store, addr(), &triple(), &deployment, None, |_| None, &[])
            .await
            .unwrap()
            .unwrap();
    let owner = &projected.operations().owner;
    let stored_scope = owner
        .scope
        .clone()
        .and_then(|value| serde_json::from_value(value).ok());
    assert_eq!(owner.episodes, episodes, "{name}");
    assert_eq!(owner.billing_binding(), original.as_ref(), "{name}");

    let accepted = accept(queried.clone(), copy_kind(&observed));
    let closed = ClosedPayerObservation::before_planning(
        PayerObservation::from_service(queried, Instant::now() + WINDOW, observed),
        Some(u64::MAX),
    )
    .expect("the table uses live stamps");
    let plan = closed.plan(
        &shown,
        stored_scope.as_ref(),
        owner.billing_binding(),
        owner.episodes,
    );
    let (status, record, append) = match (plan, expected) {
        (Ok(PayerObservationDecision::Immediate(actual)), Immediate(status)) => {
            assert_eq!(actual, status, "{name}");
            (status, None, vec![])
        }
        (Ok(PayerObservationDecision::Planned { status, binding }), Planned(want, record)) => {
            assert_eq!(status, want, "{name}");
            assert_eq!(binding, record, "{name}");
            (want, record, vec![Call::Append(true), Call::Snapshot])
        }
        (Err(_), PlanFailure) => (LocalFailure, None, vec![Call::Append(true)]),
        _ => panic!("unexpected plan category: {name}"),
    };
    drop(projected);

    let mut session = Session::load(&store, addr(), &triple(), &deployment)
        .await
        .unwrap();
    assert_eq!(
        session.operations.owner.billing_binding(),
        original.as_ref(),
        "{name}"
    );
    let (before, open_log) = (session.next_seq(), session.open_log());
    let (actual, mut calls) = observe(&mut session, &shown, accepted, false).await;
    assert_eq!(actual, status, "{name}");
    if record.is_some() {
        assert_eq!(calls.remove(1), Call::Note(before), "{name}");
    } else {
        assert_eq!(session.open_log(), open_log, "{name}");
    }
    assert_eq!(calls, append, "{name}");
    assert_eq!(
        session.operations.owner.billing_binding(),
        record.as_ref().or(original.as_ref()),
        "{name}"
    );
    let records = Writer::open_log_records(&session)
        .await
        .unwrap()
        .into_iter()
        .filter(|(seq, _)| *seq >= before)
        .collect::<Vec<_>>();
    match (records.as_slice(), record.as_ref()) {
        ([(seq, Record::BillingBinding(actual))], Some(expected)) => {
            assert_eq!((*seq, actual), (before, expected), "{name}");
        }
        ([], None) => {}
        _ => panic!("unexpected appended records: {name}"),
    }
    session.close().await.unwrap();
}

#[tokio::test]
async fn shared_payer_policy_table_matches_the_open_writer_and_closed_projection() {
    for cipher in Cipher::ALL {
        let linked = binding(&a(), 0);
        let locked = linked.locked_copy().unwrap();
        let mut cases = planned_cases();
        cases.extend(scope_cases(Some(linked.clone())));
        cases.extend(scope_cases(Some(locked.clone())));
        cases.extend(ordinary_scope_cases(None));
        cases.extend(ordinary_scope_cases(Some(binding(
            &payer(false, Some("a"), Some("p")),
            0,
        ))));
        for stored in [
            None,
            Some(binding(&payer(false, None, None), 0)),
            Some(linked),
            Some(locked),
        ] {
            for (observed, issue) in incomparable(5) {
                let linked = stored
                    .as_ref()
                    .is_some_and(BillingBinding::billed_to_parent);
                let ordinary = matches!(
                    observed,
                    PayerObservationKind::Live {
                        payer: ObservedPayer::Ordinary(_),
                        ..
                    }
                );
                let expected = if stored.as_ref().is_some_and(BillingBinding::changed) {
                    Planned(Locked, None)
                } else if ordinary && !linked {
                    Immediate(NothingToCompare)
                } else {
                    Immediate(issue)
                };
                cases.push(Case {
                    initial: stored.clone(),
                    ..case("non-comparable payer", observed, expected)
                });
            }
        }
        for row in cases {
            if row.head_uncertain {
                let root = Root::new();
                run_case(root.store(), cipher, row).await;
            } else {
                run_case(MemoryBackend::default(), cipher, row).await;
            }
        }
    }
}

#[tokio::test]
async fn open_plan_failure_does_not_sync_the_log() {
    let store = MemoryBackend::default();
    let mut session = create(&store, Cipher::None).await;
    open_with_plan(&mut session, &scope(5)).await;
    let (log, durable_end) = session.open_log();
    let event = Record::Event(Event {
        name: "unsynced fixture".into(),
        run_id: None,
        body: None,
    });
    session.append(&[event], false).await.unwrap();
    let (_, visible_end) = session.open_log();
    assert!(visible_end > durable_end);
    let reply = observe(
        &mut session,
        &presented(scope(5)),
        accept(scope(5), invalid_first_binding()),
        false,
    )
    .await;
    assert_eq!(reply, (LocalFailure, vec![Call::Append(true)]));
    assert_eq!(session.open_log(), (log, visible_end));
    assert_eq!(
        store.power_loss().log_end(&addr(), &log).await.unwrap(),
        durable_end
    );
}

#[tokio::test(start_paused = true)]
async fn closed_constructor_rejects_an_expired_stamp_before_comparing_a_lock() {
    let locked = binding(&a(), 0).locked_copy().unwrap();
    let deadline = Instant::now() + WINDOW;
    let observation =
        || PayerObservation::from_service(scope(5), deadline, PayerObservationKind::Unverified);
    let as_live = || PayerObservation::from_service(scope(5), deadline, live(5, a()));
    assert!(ClosedPayerObservation::before_planning(observation(), Some(0)).is_none());
    assert!(ClosedPayerObservation::before_planning(as_live(), Some(0)).is_none());

    let checked = ClosedPayerObservation::before_planning(observation(), Some(u64::MAX)).unwrap();
    assert_eq!(checked.deadline(), deadline);
    assert!(matches!(
        checked.plan(&presented(scope(5)), Some(&scope(5)), Some(&locked), 0),
        Ok(PayerObservationDecision::Planned {
            status: Locked,
            binding: None
        })
    ));
    tokio::time::advance(WINDOW).await;
    assert!(!checked.is_live());
    assert!(ClosedPayerObservation::before_planning(observation(), None).is_none());
}
