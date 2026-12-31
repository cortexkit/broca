use super::{
    addr, assert_append_refused, block_on, deployment, event, install, json, opted_in,
    question_json, triple, with_question, Cipher, JsonValue, LocalBackend, Pending, Record, Root,
    Session, NEXT, RUN, SECOND, SUBMISSION,
};

const THIRD: &str = "fixture-run:0000000000000003";

cipher_tests!(
    queued_admission_chains_three_questions_in_one_append,
    queued_admission_refuses_stale_replacements_without_touching_another_sender,
    queued_admission_second_id_reuse_is_independent_of_checkpoint,
    queued_admission_accepts_scope_epoch_and_owner_rename,
    queued_admission_refuses_changed_scope,
);

fn assert_current(pending: &Pending, record: &Record) {
    let Record::QueuedAdmission(record) = record else {
        panic!("expected a queued admission");
    };
    assert_eq!(pending.submission_id, record.submission_id);
    assert_eq!(
        pending.account_question.as_deref(),
        Some(record.question.as_ref())
    );
}

fn queued_admission_chains_three_questions_in_one_append(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        let final_question = install(NEXT, Some(SECOND));
        session
            .append(
                &[
                    opted_in(),
                    install(RUN, None),
                    install(SECOND, Some(RUN)),
                    final_question.clone(),
                ],
                true,
            )
            .await
            .unwrap();
        assert_eq!(session.operations.queue.len(), 1);
        assert_current(&session.operations.queue[0], &final_question);
        session.close().await.unwrap();
    });
}

fn send_by(submission_id: &str, module_id: &str) -> Record {
    let Record::QueuedSend(mut send) = opted_in() else {
        unreachable!()
    };
    send.submission_id = submission_id.into();
    send.receipt = Some(json!({"sent_by": {"kind": "reserved", "module_id": module_id}}).into());
    Record::QueuedSend(send)
}

fn queued_admission_refuses_stale_replacements_without_touching_another_sender(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let first = install(RUN, None);
        let mut other = with_question(question_json("other-run"), None);
        let Record::QueuedAdmission(other_record) = &mut other else {
            unreachable!()
        };
        other_record.submission_id = "sub-other-run".into();
        session
            .append(
                &[
                    send_by(SUBMISSION, "first-sender"),
                    send_by("sub-other-run", "second-sender"),
                    first.clone(),
                    other.clone(),
                ],
                true,
            )
            .await
            .unwrap();
        let queue = &session.operations.queue;
        assert_eq!(queue.len(), 2);
        assert_eq!(queue[0].sender.as_deref(), Some("first-sender"));
        assert_eq!(queue[1].sender.as_deref(), Some("second-sender"));
        assert_eq!(queue[0].send_id, queue[1].send_id);
        assert_current(&queue[1], &other);
        let other_entry = queue[1].clone();

        let b = install(SECOND, Some(RUN));
        let stale_c = install(NEXT, Some(RUN));
        let stale = "predecessor is not current";
        assert_append_refused(&mut session, &root, &[b.clone(), stale_c.clone()], stale).await;
        assert_current(&session.operations.queue[0], &first);
        session
            .append(std::slice::from_ref(&b), true)
            .await
            .unwrap();
        session.close().await.unwrap();

        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_append_refused(&mut session, &root, &[stale_c], stale).await;
        assert_current(&session.operations.queue[0], &b);
        assert_eq!(session.operations.queue[1], other_entry);
        let c = install(NEXT, Some(SECOND));
        session
            .append(std::slice::from_ref(&c), true)
            .await
            .unwrap();
        assert_current(&session.operations.queue[0], &c);
        assert_eq!(session.operations.queue[1], other_entry);
        session.close().await.unwrap();
    });
}

fn queued_admission_second_id_reuse_is_independent_of_checkpoint(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let key = deployment(cipher);
        let mut session = Session::create(&store, addr(), triple(), &key, false)
            .await
            .unwrap();
        let b = install(NEXT, Some(SECOND));
        let back_to_a = install(SECOND, Some(NEXT));
        session
            .append(&[opted_in(), install(SECOND, None), b.clone()], true)
            .await
            .unwrap();

        // The minting caller, not the store or checkpoint, is responsible for fresh ids.
        session
            .append(std::slice::from_ref(&back_to_a), true)
            .await
            .unwrap();
        assert_current(&session.operations.queue[0], &back_to_a);
        session
            .append(std::slice::from_ref(&b), true)
            .await
            .unwrap();
        session.seal(None, 90).await.unwrap();
        session.close().await.unwrap();

        let mut session = Session::load(&store, addr(), &triple(), &key)
            .await
            .unwrap();
        assert_current(&session.operations.queue[0], &b);
        session
            .append(std::slice::from_ref(&back_to_a), true)
            .await
            .unwrap();
        assert_current(&session.operations.queue[0], &back_to_a);
        session.close().await.unwrap();
    });
}

fn scoped_question(id: &str, previous_id: Option<&str>, scope: Option<JsonValue>) -> Record {
    let mut value = question_json(id);
    match scope {
        Some(scope) => value["scope"] = scope,
        None => {
            value.as_object_mut().unwrap().remove("scope");
        }
    }
    with_question(value, previous_id)
}

fn queued_admission_accepts_scope_epoch_and_owner_rename(cipher: Cipher) {
    block_on(async {
        let root = Root::new();
        let store = LocalBackend::new(&root.0);
        let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
            .await
            .unwrap();
        let mut scope = question_json(RUN)["scope"].clone();
        scope["owner"] = json!({"kind": "reserved", "module_id": "prefrontal-core"});
        scope["scope_epoch"] = json!(4);
        let first = scoped_question(RUN, None, Some(scope.clone()));
        session.append(&[opted_in(), first], true).await.unwrap();

        let same_epoch = scoped_question(SECOND, Some(RUN), Some(scope.clone()));
        session
            .append(std::slice::from_ref(&same_epoch), true)
            .await
            .unwrap();
        assert_current(&session.operations.queue[0], &same_epoch);

        scope["scope_epoch"] = json!(7);
        let later_epoch = scoped_question(NEXT, Some(SECOND), Some(scope.clone()));
        session
            .append(std::slice::from_ref(&later_epoch), true)
            .await
            .unwrap();
        assert_current(&session.operations.queue[0], &later_epoch);

        scope["owner"]["module_id"] = json!("prefrontal");
        let renamed_owner = scoped_question(THIRD, Some(NEXT), Some(scope));
        session
            .append(std::slice::from_ref(&renamed_owner), true)
            .await
            .unwrap();
        assert_current(&session.operations.queue[0], &renamed_owner);
        session.close().await.unwrap();
    });
}

fn queued_admission_refuses_changed_scope(cipher: Cipher) {
    block_on(async {
        let mut flow = question_json(RUN)["scope"].clone();
        flow["scope_epoch"] = json!(4);
        let mut flow_changes = Vec::new();
        for (field, different) in [
            ("scope_epoch", json!(3)),
            ("owner", json!({"kind": "unverified"})),
            ("ref", json!("other-ref")),
            ("sender", json!({"kind": "direct"})),
            ("flow_id", json!("other-flow")),
            ("agent_id", json!("other-agent")),
            ("agent_id_frozen", json!(true)),
        ] {
            let mut changed = flow.clone();
            changed[field] = different;
            flow_changes.push(Some(changed));
        }
        flow_changes.push(None);

        let mut run = flow.clone();
        run.as_object_mut().unwrap().remove("flow_id");
        run["run_id"] = json!("agent-run");
        let mut changed_run = run.clone();
        changed_run["run_id"] = json!("other-agent-run");

        for (scope, changes) in [
            (Some(flow.clone()), flow_changes),
            (Some(run), vec![Some(changed_run)]),
            (None, vec![Some(flow)]),
        ] {
            let root = Root::new();
            let store = LocalBackend::new(&root.0);
            let mut session = Session::create(&store, addr(), triple(), &deployment(cipher), false)
                .await
                .unwrap();
            let first = scoped_question(RUN, None, scope);
            session
                .append(&[opted_in(), first.clone()], true)
                .await
                .unwrap();
            for scope in changes {
                let changed = scoped_question(SECOND, Some(RUN), scope);
                assert_append_refused(
                    &mut session,
                    &root,
                    &[changed],
                    "scope changed or its epoch regressed",
                )
                .await;
                assert_current(&session.operations.queue[0], &first);
                session
                    .append(&[event("after scope refusal")], true)
                    .await
                    .unwrap();
            }
            session.close().await.unwrap();
        }
    });
}
