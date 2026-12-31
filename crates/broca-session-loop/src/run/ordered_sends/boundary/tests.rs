use super::*;
use broca_protocol::ContentBlock;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::fold::conversation::Conversation;
use broca_session_store::record::{AccountQuestion, DeliveryOrdered, QueuedSend, QueuedSpendRetry};

mod placement_cases;
mod send_records;

fn retry(id: &str) -> Record {
    let mut question: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../../broca-session-store/src/record/account_question/account_question.golden.json"
    )).unwrap();
    question["admission"]["params"]["admission_id"] = id.strip_prefix("sub-").unwrap().into();
    let question = AccountQuestion::read(Raw::Len(question.to_string().as_bytes())).unwrap();
    Record::QueuedSpendRetry(
        QueuedSpendRetry::new(id.into(), question, "saved choice".into(), 1, 10, 5).unwrap(),
    )
}

fn queued(id: &str) -> Record {
    Record::QueuedSend(QueuedSend {
        wait_for_account: None,
        replaces_send_id: None,
        refuse_spend_limit: None,
        submission_id: id.into(),
        send_id: None,
        setup: Vec::new(),
        input: vec![Message::new(
            Role::User,
            vec![ContentBlock::Text {
                text: "please look here".into(),
            }],
        )],
        written_at_ms: None,
        ts_ms: None,
        request: None,
        receipt: None,
        delivery: None,
        media: Vec::new(),
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
    })
}

fn order(id: &str, modes: &[&str], expires: Option<u64>) -> Record {
    Record::DeliveryOrdered(DeliveryOrdered {
        submission_id: id.into(),
        sent_by: None,
        order: json!({"modes": modes, "expires_at_ms": expires,
            "template": {"id":"a", "digest":"0".repeat(64), "slots":{}}}),
    })
}

#[tokio::test]
async fn current_queued_occurrence_replaces_identical_boundary_cache_key() {
    use broca_session_store::backend::{MemoryBackend, SessionAddr};
    use broca_session_store::head::SessionTriple;
    use broca_session_store::keys::DeploymentKey;
    use broca_session_store::record::{PromoteOutcome, Retraction, SendPromoted};
    use broca_session_store::session::{Carry, NewInputMedia, Session};
    use sha2::{Digest as _, Sha256};

    use crate::shared::{ActorWriter, RunLink};

    async fn drive<T>(
        work: impl std::future::Future<Output = T>,
        session: &mut Session<&MemoryBackend>,
        link: &mut RunLink,
    ) -> T {
        tokio::pin!(work);
        loop {
            let request = tokio::select! {
                result = &mut work => return result,
                request = link.next() => request.unwrap(),
            };
            // A held append sends its batch back to the owner before it can finish.
            let mut answer = std::pin::pin!(link.serve(session, request));
            tokio::select! {
                result = &mut work => {
                    answer.await;
                    return result;
                }
                () = &mut answer => {}
            }
        }
    }

    let backend = MemoryBackend::default();
    let mut session = Session::create(
        &backend,
        SessionAddr("0123456789abcdef".into()),
        SessionTriple {
            project_root: "/synthetic".into(),
            harness: "broca".into(),
            session: "boundary".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    let id = "sub-repeat";
    let send = |marked: bool, text: &str| {
        let Record::QueuedSend(mut send) = queued(id) else {
            unreachable!()
        };
        send.refuse_spend_limit = marked.then_some(true);
        let media = serde_json::from_value(json!({
            "kind": "image", "mime": "image/png", "byte_size": text.len(), "width": 8, "height": 8,
            "sha256": format!("{:x}", Sha256::digest(text.as_bytes())),
        }))
        .unwrap();
        send.input = vec![Message::new(
            Role::User,
            vec![
                ContentBlock::Text { text: text.into() },
                ContentBlock::Media(media),
            ],
        )];
        Record::QueuedSend(send)
    };
    let retract = |submission_id: &str| {
        Record::Retraction(Retraction {
            submission_id: submission_id.into(),
            failure: None,
            ended: None,
        })
    };
    let bytes = |record, text: &str| {
        vec![NewInputMedia {
            record,
            message: 0,
            block: 1,
            part: None,
            bytes: text.as_bytes().to_vec(),
        }]
    };
    session
        .append_input_media(
            &[
                send(true, "withdrawn marked input"),
                retract(id),
                order(id, &["steer"], Some(500)),
                send(false, "old"),
            ],
            bytes(3, "old"),
            true,
        )
        .await
        .unwrap();
    assert!(session
        .head()
        .features
        .iter()
        .any(|name| name == broca_records::floor::PREPAID_REFUSAL_FEATURE));
    assert!(!session
        .head()
        .features
        .iter()
        .any(|name| name == broca_records::floor::SELECTED_TURN_FEATURE));
    let pending = session.operations.queue[0].clone();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let mut read = OrderedSendsRead {
        tier: "default".into(),
        entries: Default::default(),
        queue_occurrences: 0,
    };
    let old = drive(
        ordered_sends(&mut writer, &mut read),
        &mut session,
        &mut link,
    )
    .await
    .unwrap()
    .sends
    .remove(id)
    .unwrap();
    let unrelated = [retract("sub-absent")];
    let first = session.append(&unrelated, true).await.unwrap();
    link.note_own(first, &unrelated);
    let unchanged = drive(
        ordered_sends(&mut writer, &mut read),
        &mut session,
        &mut link,
    )
    .await
    .unwrap()
    .sends
    .remove(id)
    .unwrap();
    assert_eq!(writer.next_seq(), session.next_seq());
    assert_eq!(writer.operations().queue_occurrences, 2);
    assert!(Arc::ptr_eq(&old, &unchanged));

    let carry = Carry::default();
    drive(writer.seal_ledger(&carry, 42), &mut session, &mut link)
        .await
        .unwrap();
    let sealed = drive(
        ordered_sends(&mut writer, &mut read),
        &mut session,
        &mut link,
    )
    .await
    .unwrap();
    assert_eq!(writer.operations().queue_occurrences, 2);
    assert!(Arc::ptr_eq(&old, &sealed.sends[id]));
    assert!(sealed.any(|_| true));

    let replacement = [
        retract(id),
        order(id, &["turn_system"], Some(500)),
        send(false, "current"),
    ];
    let (first, replacement) = session
        .append_input_media(&replacement, bytes(2, "current"), true)
        .await
        .unwrap();
    link.note_own(first, &replacement);
    assert_eq!(session.operations.queue[0], pending);
    drive(writer.caught_up(), &mut session, &mut link)
        .await
        .unwrap();
    for now in [100, 500] {
        let (_, actions) = step_deliveries(
            writer.operations(),
            &session.conversation,
            &sealed,
            "run",
            now,
            |_, _| true,
        );
        assert!(
            actions.is_empty(),
            "the old read cannot deliver or expire a new occurrence"
        );
    }
    let next = session.next_seq();
    drive(
        end_unreadable_sends(
            &mut writer,
            &[(id.into(), UnreadableSend::MissingRecords)],
            &sealed,
        ),
        &mut session,
        &mut link,
    )
    .await
    .unwrap();
    assert_eq!(
        session.next_seq(),
        next,
        "the old read cannot retract a new occurrence"
    );
    assert!(!sealed.any(|_| true));
    let current_boundary = drive(
        ordered_sends(&mut writer, &mut read),
        &mut session,
        &mut link,
    )
    .await
    .unwrap();
    let current = &current_boundary.sends[id];
    assert_eq!(writer.operations().queue_occurrences, 3);
    assert_eq!(
        writer.operations().queue_occurrences,
        session.operations.queue_occurrences
    );
    assert_eq!(current.order.modes, [DeliveryMode::TurnSystem]);
    assert_ne!(current.input, old.input);
    let Record::QueuedSend(expected) = send(false, "current") else {
        unreachable!()
    };
    assert_eq!(current.input, expected.input);
    assert_eq!(current.media.len(), 1);
    assert_ne!(current.media, old.media);

    let promote = [Record::SendPromoted(SendPromoted {
        request_id: "promote".into(),
        caller: "direct".into(),
        send_id: id.into(),
        submission_id: Some(id.into()),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some("run".into()),
        at_ms: 10,
    })];
    let first = session.append(&promote, true).await.unwrap();
    link.note_own(first, &promote);
    drive(writer.caught_up(), &mut session, &mut link)
        .await
        .unwrap();
    let (_, actions) = step_deliveries(
        writer.operations(),
        &session.conversation,
        &current_boundary,
        "run",
        100,
        |_, _| true,
    );
    assert!(matches!(actions.as_slice(), [StepSend::Deliver(delivery)]
        if delivery.mode == DeliveryMode::Steer && delivery.input == current.input));
    session.close().await.unwrap();
}

fn insert(
    operations: &mut Operations,
    ordered: &mut BoundarySends,
    id: &str,
    modes: &[&str],
    bound: bool,
) {
    let records = [order(id, modes, None), queued(id)];
    for record in &records {
        operations.apply(record).unwrap();
    }
    if bound {
        operations.apply(&retry(id)).unwrap();
    }
    let send = ordered_send(id, false, bound, &records, "default")
        .unwrap()
        .ok()
        .unwrap();
    ordered.sends.insert(id.into(), Arc::new(send));
}

#[test]
fn spend_retry_step_cut_rechecks_system_templates_without_the_held_steer() {
    let mut operations = Operations::default();
    let mut ordered = BoundarySends::default();
    insert(
        &mut operations,
        &mut ordered,
        "sub-first",
        &["turn_system"],
        true,
    );
    insert(
        &mut operations,
        &mut ordered,
        "sub-middle",
        &["turn_system"],
        false,
    );
    insert(&mut operations, &mut ordered, "sub-last", &["steer"], true);
    let (cut, actions) = step_deliveries(
        &operations,
        &Conversation::new(false),
        &ordered,
        "run",
        2,
        |_, followed| !followed,
    );
    assert_eq!(cut, 0);
    assert!(actions.is_empty());

    let (cut, _) = step_deliveries(
        &operations,
        &Conversation::new(false),
        &ordered,
        "run",
        2,
        |_, _| false,
    );
    assert_eq!(cut, 2);
}

#[test]
fn spend_retry_handback_needs_agreement_when_the_route_is_unknown() {
    let mut operations = Operations::default();
    let mut ordered = BoundarySends::default();
    insert(
        &mut operations,
        &mut ordered,
        "sub-first",
        &["turn_system"],
        true,
    );
    insert(
        &mut operations,
        &mut ordered,
        "sub-follower",
        &["steer"],
        false,
    );
    let chosen = |route| {
        step_steers_under_route(
            &operations,
            &Conversation::new(false),
            &ordered,
            "run",
            2,
            route,
        )
    };
    assert!(chosen(None).is_empty());
    let route = broca_provider::families::openai_chat_frozen_config("m");
    assert!(chosen(Some(&route)).contains("sub-follower"));
}

#[tokio::test]
async fn spend_retry_unreadable_bound_entry_holds_delivery_but_does_not_settle() {
    use broca_session_store::{
        backend::{MemoryBackend, SessionAddr},
        head::SessionTriple,
        keys::DeploymentKey,
        session::Session,
    };
    let mut session = Session::create(
        MemoryBackend::default(),
        SessionAddr("test".into()),
        SessionTriple {
            project_root: "/project".into(),
            harness: "test".into(),
            session: "session".into(),
        },
        &DeploymentKey::new(1, &[7; 32]),
        false,
    )
    .await
    .unwrap();
    session
        .append(
            &[
                queued("sub-bound"),
                retry("sub-bound"),
                queued("sub-unbound"),
                order("sub-follower", &["steer"], None),
                queued("sub-follower"),
            ],
            true,
        )
        .await
        .unwrap();
    // Both checkpoint entries claim to have an order, but neither recorded one. The bound
    // entry must hold the boundary; only the ordinary unreadable send is settled.
    session.operations.queue[0].ordered = true;
    session.operations.queue[1].ordered = true;
    let mut read = OrderedSendsRead {
        tier: "default".into(),
        entries: Default::default(),
        queue_occurrences: 0,
    };
    let orders = Box::pin(ordered_sends(&mut session, &mut read))
        .await
        .unwrap();
    assert_eq!(
        session
            .operations
            .queue
            .iter()
            .map(|pending| pending.submission_id.as_str())
            .collect::<Vec<_>>(),
        ["sub-bound", "sub-follower"]
    );
    let (_, actions) = step_deliveries(
        &session.operations,
        &session.conversation,
        &orders,
        "run",
        2,
        |_, _| false,
    );
    assert!(actions.is_empty());
}
