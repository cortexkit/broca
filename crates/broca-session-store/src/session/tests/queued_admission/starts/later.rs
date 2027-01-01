use super::*;
use crate::record::{ConfigRefrozen, Resumed, SpendLimitQuestion};

cipher_tests!(
    queued_later_pause_keeps_its_identity,
    queued_later_pause_requires_the_latest_unchanged_request,
    queued_later_pause_distinguishes_a_resume_from_a_move,
    queued_later_pause_sees_move_after_carried_marked_start,
    queued_later_pause_survives_seal_and_reopen,
    queued_later_pause_refuses_missing_previous_pause,
    queued_later_pause_refuses_unreadable_previous_pause,
);

async fn marked<'a>(
    store: &'a LocalBackend,
    key: &DeploymentKey,
    cipher: Cipher,
    saved: &JsonValue,
) -> Session<&'a LocalBackend> {
    let mut session = Session::create(store, addr(), triple(), key, false)
        .await
        .unwrap();
    save_replacement(&mut session, saved).await;
    let part = setup(store, key, cipher, &render()).await;
    session
        .append(
            &[
                Record::RunStart(start(saved, &part, Some(NEXT))),
                Record::Pause(pause(NEXT, saved)),
            ],
            true,
        )
        .await
        .unwrap();
    session
}

async fn reopen<'a>(
    session: Session<&LocalBackend>,
    store: &'a LocalBackend,
    key: &DeploymentKey,
) -> Session<&'a LocalBackend> {
    session.close().await.unwrap();
    Session::load(store, addr(), &triple(), key).await.unwrap()
}

async fn newest(session: &Session<&LocalBackend>) -> (u64, std::sync::Arc<Pause>) {
    session.newest_pause(RUN).await.unwrap().unwrap()
}

fn independent(saved: &JsonValue, question: SpendLimitQuestion) -> Pause {
    let mut pause = pause("independent-question", saved);
    pause.routing_admission = None;
    pause.spend_limit.as_mut().unwrap().question = question;
    pause
}

fn queued_later_pause_keeps_its_identity(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let saved = question(NEXT);
        let mut session = marked(&store, &key, cipher, &saved).await;
        for cold in [false, true] {
            if cold {
                session = reopen(session, &store, &key).await;
            }
            let before = newest(&session).await;
            for id in [RUN, SECOND, GUESS] {
                let wrong = pause(id, &question(id));
                refused(&mut session, &root, id, &[Record::Pause(wrong)]).await;
            }
            let mut wrong = pause(NEXT, &question(SECOND));
            refused(
                &mut session,
                &root,
                "request id and evidence differ",
                &[Record::Pause(wrong.clone())],
            )
            .await;
            wrong.routing_admission = None;
            refused(
                &mut session,
                &root,
                "marker does not suffice without evidence",
                &[Record::Pause(wrong)],
            )
            .await;
            assert_eq!(newest(&session).await, before);
        }

        session
            .append(&[end(RunFinishReason::Cancelled)], true)
            .await
            .unwrap();
        refused(
            &mut session,
            &root,
            "finished marked run is not open",
            &[Record::Pause(pause(NEXT, &saved))],
        )
        .await;

        let other = Root::new();
        let store = LocalBackend::new(&other.0);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let part = setup(&store, &key, cipher, &render()).await;
        session
            .append(&[Record::RunStart(start(&saved, &part, None))], true)
            .await
            .unwrap();
        for cold in [false, true] {
            if cold {
                session = reopen(session, &store, &key).await;
            }
            let mut second = pause(NEXT, &saved);
            let with_evidence = second.clone();
            second.routing_admission = None;
            let before = AppendSnapshot::read(&session, &other).await;
            for second in [with_evidence, second] {
                assert!(matches!(
                    session.append(&[Record::Pause(second)], true).await,
                    Err(SessionError::InvalidRoutingAdmission(_))
                ));
                assert_eq!(AppendSnapshot::read(&session, &other).await, before);
                assert!(!session.poisoned());
            }
        }
    });
}

fn refrozen(render_config: JsonValue) -> Record {
    Record::ConfigRefrozen(ConfigRefrozen {
        run_id: RUN.into(),
        ts_ms: None,
        renderer_version: 1,
        render_config,
        context_limit: None,
    })
}

fn changed_offer(saved: &JsonValue) -> JsonValue {
    let mut changed = saved.clone();
    changed["admission"]["params"]["candidates"]["view_digest"] = json!("different-offer");
    changed
}

fn changed_decision(saved: &JsonValue) -> JsonValue {
    let mut changed = changed_offer(saved);
    changed["admission"]["params"]["decision_id"] = json!("different-decision");
    changed
}

async fn identical_only(session: &mut Session<&LocalBackend>, root: &Root, saved: &JsonValue) {
    let mut identical = pause(NEXT, saved);
    identical.ts_ms = Some(88);
    let first = session
        .append(&[Record::Pause(identical.clone())], true)
        .await
        .unwrap();
    let before = newest(session).await;
    assert_eq!(before.0, first);
    assert_eq!(*before.1, identical);

    let mut reordered = saved.clone();
    reordered["admission"]["params"]["candidates"]["accounts"]
        .as_array_mut()
        .unwrap()
        .reverse();
    for (name, changed) in [
        ("changed offer", changed_offer(saved)),
        ("changed candidate order", reordered),
        ("changed route decision", changed_decision(saved)),
    ] {
        refused(session, root, name, &[Record::Pause(pause(NEXT, &changed))]).await;
        assert_eq!(newest(session).await, before);
    }
}

fn queued_later_pause_requires_the_latest_unchanged_request(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let saved = question(NEXT);
        let mut session = marked(&store, &key, cipher, &saved).await;
        identical_only(&mut session, &root, &saved).await;
        session
            .append(
                &[refrozen(render()), Record::Pause(pause(NEXT, &saved))],
                true,
            )
            .await
            .unwrap();
        session = reopen(session, &store, &key).await;
        assert!(session
            .operations
            .run
            .as_ref()
            .unwrap()
            .refrozen_auth
            .is_none());
        identical_only(&mut session, &root, &saved).await;

        let mut non_string_wire_mode = render();
        non_string_wire_mode["wire_mode"] = json!(17);
        refused(
            &mut session,
            &root,
            "later admission with a base model requires a string wire mode",
            &[
                refrozen(non_string_wire_mode),
                Record::Pause(pause(NEXT, &saved)),
            ],
        )
        .await;

        let repeated = Record::Pause(pause(NEXT, &saved));
        session
            .append(&[repeated.clone(), repeated.clone()], true)
            .await
            .unwrap();
        let step = Record::Pause(independent(&saved, SpendLimitQuestion::BudgetOwner));
        let continuation = Record::Pause(independent(
            &saved,
            SpendLimitQuestion::RoutingContinuation {
                wall_attempt_seq: 42,
            },
        ));
        let before = newest(&session).await;
        refused(
            &mut session,
            &root,
            "previous pause in this batch overrides the stored pause",
            &[step.clone(), repeated.clone()],
        )
        .await;
        assert_eq!(newest(&session).await, before);
        for (cold, independent) in [(false, step), (true, continuation)] {
            if cold {
                session = reopen(session, &store, &key).await;
            }
            let seq = session
                .append(std::slice::from_ref(&independent), true)
                .await
                .unwrap();
            let before = newest(&session).await;
            let Record::Pause(independent) = independent else {
                unreachable!()
            };
            assert_eq!(before.0, seq);
            assert_eq!(*before.1, independent);
            refused(
                &mut session,
                &root,
                "the latest pause is not a routing admission",
                std::slice::from_ref(&repeated),
            )
            .await;
            assert_eq!(newest(&session).await, before);
        }
    });
}

fn account(label: &str) -> Record {
    Record::AuthRefrozen(AuthRefrozen {
        replaces: None,
        run_id: RUN.into(),
        ts_ms: None,
        auth_selection: json!({"fixture": label}),
    })
}

fn resumed(previous: u64) -> Record {
    Record::Resumed(Resumed {
        run_id: RUN.into(),
        resumed_from_seq: previous,
        messages: 0,
        model_steps: 0,
        tool_results: 0,
        redone: vec![],
        indeterminate: vec![],
        terminal_batch: None,
    })
}

fn queued_later_pause_distinguishes_a_resume_from_a_move(cipher: Cipher) {
    block_on(async {
        for cold_at_move in [false, true] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let key = deployment(cipher);
            let saved = question(NEXT);
            let mut session = marked(&store, &key, cipher, &saved).await;
            let next = session.next_seq();
            let new_question = Record::Pause(pause(NEXT, &changed_offer(&saved)));
            let new_decision = Record::Pause(pause(NEXT, &changed_decision(&saved)));
            let before = newest(&session).await;
            refused(
                &mut session,
                &root,
                "approval's account and resume in the same batch do not count as a move",
                &[account("approved"), resumed(next - 1), new_decision.clone()],
            )
            .await;
            assert_eq!(newest(&session).await, before);
            session
                .append(&[account("approved"), resumed(next - 1)], true)
                .await
                .unwrap();
            for cold in [false, true] {
                if cold {
                    session = reopen(session, &store, &key).await;
                }
                session
                    .append(std::slice::from_ref(&new_question), true)
                    .await
                    .unwrap();
                let before = newest(&session).await;
                refused(
                    &mut session,
                    &root,
                    "recorded account alone cannot change the route decision",
                    std::slice::from_ref(&new_decision),
                )
                .await;
                assert_eq!(newest(&session).await, before);
            }

            if cold_at_move {
                session.append(&[account("moved")], true).await.unwrap();
                session = reopen(session, &store, &key).await;
                session
                    .append(std::slice::from_ref(&new_decision), true)
                    .await
                    .unwrap();
            } else {
                session
                    .append(&[account("moved"), new_decision.clone()], true)
                    .await
                    .unwrap();
            }
            let before = newest(&session).await;
            assert_eq!(Record::Pause((*before.1).clone()), new_decision);

            session.seal(None, 100).await.unwrap();
            for cold in [false, true] {
                if cold {
                    session = reopen(session, &store, &key).await;
                }
                refused(
                    &mut session,
                    &root,
                    "a sealed move no longer authorizes a changed decision",
                    std::slice::from_ref(&new_decision),
                )
                .await;
                assert_eq!(newest(&session).await, before);
            }
        }
    });
}

fn queued_later_pause_survives_seal_and_reopen(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let saved = question(NEXT);
        let mut session = marked(&store, &key, cipher, &saved).await;
        let before = newest(&session).await;
        let intent = session.next_seq();
        let rejected = [
            account("approved"),
            resumed(intent),
            Record::Pause(pause(NEXT, &changed_decision(&saved))),
        ];
        let snapshot = AppendSnapshot::read(&session, &root).await;
        assert!(matches!(
            session.seal_carrying(None, &carried(&rejected), 101).await,
            Err(SessionError::QueuedAdmissionRefused(_))
        ));
        assert_eq!(AppendSnapshot::read(&session, &root).await, snapshot);
        assert_eq!(newest(&session).await, before);

        let mut later = pause(NEXT, &saved);
        later.ts_ms = Some(102);
        session
            .seal_carrying(None, &carried(&[Record::Pause(later.clone())]), 102)
            .await
            .unwrap();
        let carried = newest(&session).await;
        assert_eq!(carried.0, intent + 1);
        assert_eq!(*carried.1, later);

        for cold in [false, true] {
            session.seal(None, 103).await.unwrap();
            assert!(!session
                .open_log_records()
                .await
                .unwrap()
                .iter()
                .any(|(_, record)| matches!(record, Record::RunStart(_) | Record::Pause(_))));
            let before = newest(&session).await;
            if cold {
                session = reopen(session, &store, &key).await;
            } else {
                assert_eq!(before, carried);
            }
            assert_eq!(newest(&session).await, before);
            assert_eq!(
                session
                    .operations
                    .run
                    .as_ref()
                    .unwrap()
                    .start
                    .as_ref()
                    .unwrap()
                    .queued_placement_id()
                    .unwrap(),
                Some(NEXT)
            );
            for feature in [QUEUED_ADMISSION_FEATURE, ROUTING_ADMISSION_FEATURE] {
                assert!(session.head().features.iter().any(|name| name == feature));
            }
            identical_only(&mut session, &root, &saved).await;
        }
    });
}

fn queued_later_pause_sees_move_after_carried_marked_start(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let saved = question(NEXT);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        save_replacement(&mut session, &saved).await;
        let part = setup(&store, &key, cipher, &render()).await;
        let initial = pause(NEXT, &saved);
        let intent = session.next_seq();
        let batch = [
            Record::RunStart(start(&saved, &part, Some(NEXT))),
            Record::Pause(initial.clone()),
        ];
        session
            .seal_carrying(None, &carried(&batch), 100)
            .await
            .unwrap();
        let newest_initial = newest(&session).await;
        assert_eq!(newest_initial.0, intent + 2);
        assert_eq!(*newest_initial.1, initial);
        session
            .append(&[account("approved"), resumed(newest_initial.0)], true)
            .await
            .unwrap();
        session.append(&[account("moved")], true).await.unwrap();

        let changed = pause(NEXT, &changed_decision(&saved));
        for cold in [false, true] {
            if cold {
                let before = newest(&session).await;
                session = reopen(session, &store, &key).await;
                assert_eq!(newest(&session).await, before);
            }
            let seq = session
                .append(&[Record::Pause(changed.clone())], true)
                .await
                .expect("the move after the carried start is still in the open log");
            assert_eq!(session.kept_run_start(RUN), Some(intent + 1));
            let observed = newest(&session).await;
            assert_eq!(observed.0, seq);
            assert_eq!(*observed.1, changed);
        }

        let before = newest(&session).await;
        session.seal(None, 101).await.unwrap();
        assert!(session.kept_run_tail(RUN, 0).is_empty());
        assert_eq!(newest(&session).await, before);
        refused(
            &mut session,
            &root,
            "the next seal removed the move from the open tail",
            &[Record::Pause(changed)],
        )
        .await;
        session = reopen(session, &store, &key).await;
        assert!(session.kept_run_tail(RUN, 0).is_empty());
        assert_eq!(newest(&session).await, before);
    });
}

fn queued_later_pause_refuses_missing_previous_pause(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let saved = question(NEXT);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        save_replacement(&mut session, &saved).await;
        let part = setup(&store, &key, cipher, &render()).await;
        // Bypass append validation to simulate missing history. A start with queued_placement_id
        // cannot prove which request was saved without its closing pause.
        raw_append(
            &session,
            &[Record::RunStart(start(&saved, &part, Some(NEXT)))],
        )
        .await;
        drop(session);
        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert!(session.newest_pause(RUN).await.unwrap().is_none());
        assert_append_refused(
            &mut session,
            &root,
            &[Record::Pause(pause(NEXT, &saved))],
            "no previous routing pause for the marked run",
        )
        .await;
    });
}

fn queued_later_pause_refuses_unreadable_previous_pause(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let saved = question(NEXT);
        let mut session = marked(&store, &key, cipher, &saved).await;
        session.seal(None, 100).await.unwrap();
        let mut session = reopen(session, &store, &key).await;
        let ledger = &session.head().ledger_dir.as_ref().unwrap().object;
        store
            .delete_object(&addr(), ledger, session.head_version())
            .await
            .unwrap();
        assert!(session.newest_pause(RUN).await.is_err());
        assert_append_refused(
            &mut session,
            &root,
            &[Record::Pause(pause(NEXT, &saved))],
            "could not read the previous routing pause",
        )
        .await;
    });
}

#[test]
fn routing_admission_matches_its_start_not_just_a_shortened_id() {
    let part = PartRef {
        kind: PartKind::RenderConfig,
        digest: crate::setup::digest(b"fixture"),
    };
    let prefix = "x".repeat(111);
    let full_run_id = format!("{prefix}A");
    let id = format!("{prefix}:0123456789abcdef");
    let mut saved = question(&id);
    let mut start = start(&saved, &part, Some(&id));
    start.run_id.clone_from(&full_run_id);
    start.submission_id = Some(format!("sub-{full_run_id}"));
    assert_eq!(start.queued_placement_id().unwrap(), Some(id.as_str()));
    let mut same = pause(&id, &saved);
    same.run_id.clone_from(&full_run_id);
    assert!(matches!(
        same.validated_routing_admission_for_start(&start, &render()),
        Ok(Some(_))
    ));
    assert!(same
        .validated_routing_admission_for_start(&start, &json!({"service_tier_applied":"fast"}))
        .is_err());
    let mut other = same.clone();
    other.run_id = format!("{prefix}B");
    assert!(other
        .validated_routing_admission_for_start(&start, &render())
        .is_err());

    for (field, value) in [
        ("card", json!("never")),
        ("service_tier", json!("priority")),
    ] {
        let mut changed = saved.clone();
        changed["admission"]["params"][field] = value;
        let mut invalid = same.clone();
        evidence(&mut invalid, &changed["admission"]);
        assert!(invalid
            .validated_routing_admission_for_start(&start, &render())
            .is_err());
    }
    for level in ["priority", "flex", "spot"] {
        let mut changed = saved.clone();
        changed["admission"]["params"]["service_tier"] = json!(level);
        let mut exact = same.clone();
        evidence(&mut exact, &changed["admission"]);
        assert!(exact
            .validated_routing_admission_for_start(&start, &render())
            .is_err());
        let mut matching = render();
        matching["service_tier_applied"] = json!(level);
        let checked = exact
            .validated_routing_admission_for_start(&start, &matching)
            .unwrap()
            .unwrap();
        assert_eq!(checked.params_json(), changed["admission"]["params"]);
    }
    start.run_choices.as_mut().unwrap()["record"] = json!({});
    assert!(same
        .validated_routing_admission_for_start(&start, &render())
        .is_err());
    same.routing_admission = None;
    assert!(same
        .validated_routing_admission_for_start(&start, &render())
        .is_err());
    same.spend_limit.as_mut().unwrap().request_id = full_run_id;
    assert!(matches!(
        same.validated_routing_admission_for_start(&start, &render()),
        Ok(None)
    ));
    saved["admission"]["params"]["admission_id"] = json!(same.run_id);
    evidence(&mut same, &saved["admission"]);
    assert!(matches!(
        same.validated_routing_admission_for_start(&start, &render()),
        Ok(Some(_))
    ));
}
