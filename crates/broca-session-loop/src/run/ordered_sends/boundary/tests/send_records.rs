use super::*;
use crate::parts::MemoryParts;
use crate::shared::{ActorWriter, Request};
use broca_core::{provider::StubProvider, stub_plane::StubToolPlane};
use broca_protocol::content::{AssistantMessage, FinishReason};
use broca_protocol::{BindIdentity, MessageId, RunId, SubmissionRequest};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::DeploymentKey;
use broca_session_store::record::Retraction;
use broca_session_store::session::{Session, SessionError};

mod selected;

const FRONT: &str = "sub-front";
const FOLLOWER: &str = "sub-follower";

async fn session() -> Session<MemoryBackend> {
    Session::create(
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
    .unwrap()
}

fn retract(id: &str) -> Record {
    Record::Retraction(Retraction {
        submission_id: id.into(),
        failure: None,
        ended: None,
    })
}

fn guarded(id: &str, send_id: &str, text: &str) -> Record {
    let Record::QueuedSend(mut send) = queued(id) else {
        unreachable!()
    };
    send.send_id = Some(send_id.into());
    send.input[0].content = vec![ContentBlock::Text { text: text.into() }];
    send.delivery = Some("selected_turn".into());
    send.replaces_send_id = Some("previous".into());
    send.request = Some(
        json!({
            "model": {"provider_module_id": "stub", "model_id": "m"},
            "service_tier_level": null,
        })
        .into(),
    );
    Record::QueuedSend(send)
}

async fn name_selected_turn(session: &mut Session<MemoryBackend>) -> (u64, [Record; 2]) {
    let id = "sub-selection";
    let records = [guarded(id, "selection", "held"), retract(id)];
    let first = session.append(&records, true).await.unwrap();
    (first, records)
}

#[tokio::test]
async fn writer_answer_slices_current_records_after_the_head_changes() {
    let mut session = session().await;
    let records = [
        order(FRONT, &["turn_system"], None),
        queued(FRONT),
        retract(FRONT),
        order(FRONT, &["steer"], None),
        queued(FRONT),
    ];
    session.append(&records[..3], true).await.unwrap();
    session.seal(None, 1).await.unwrap();
    session.append(&records[3..], true).await.unwrap();
    let legacy = session.send_records(FRONT).await.unwrap();
    assert!(!legacy.names_selected_turn);
    assert_eq!(
        legacy
            .records
            .unwrap()
            .iter()
            .map(Record::name)
            .collect::<Vec<_>>(),
        records.iter().map(Record::name).collect::<Vec<_>>()
    );

    let (mut writer, mut link) = ActorWriter::new(&session, None);
    let (first, raised) = name_selected_turn(&mut session).await;
    link.note_own(first, &raised);
    assert!(!writer.names_selected_turn());
    let (answer, ()) = tokio::join!(writer.send_records(FRONT), async {
        let request = link.next().await.unwrap();
        link.serve(&mut session, request).await;
    });
    let answer = answer.unwrap();
    assert!(answer.names_selected_turn);
    assert!(writer.names_selected_turn());
    let current = answer.records.unwrap();
    let [Record::DeliveryOrdered(order), Record::QueuedSend(send)] = &current[..] else {
        panic!("expected only the requeued send and its order: {current:?}");
    };
    assert_eq!(order.order["modes"], json!(["steer"]));
    assert_eq!(send.submission_id, FRONT);
    assert_eq!(writer.next_seq(), session.next_seq());
}

#[derive(Clone, Copy)]
enum Head {
    Legacy,
    Selected,
    SelectedAtLookup,
}

async fn damaged_front(bound: bool) -> Session<MemoryBackend> {
    let mut session = session().await;
    let mut front = vec![order(FRONT, &["steer"], None), queued(FRONT)];
    if bound {
        front.push(retry(FRONT));
    }
    session.append(&front, true).await.unwrap();
    let sealed = session.seal(None, 1).await.unwrap();
    session
        .append(&[order(FOLLOWER, &["steer"], None), queued(FOLLOWER)], true)
        .await
        .unwrap();
    // Break only the front's sealed evidence. The index and the follower's open records work.
    let name = format!("{}/l", broca_session_store::codec::hex(&sealed.change.0));
    assert!(session
        .backend()
        .object_names(session.address())
        .contains(&name));
    session
        .backend()
        .set_object(session.address(), &name, vec![]);
    session
}

async fn run_with_first_lookup_failure(head: Head, shared: bool, bound: bool) {
    let mut session = damaged_front(bound).await;
    if matches!(head, Head::Selected) {
        name_selected_turn(&mut session).await;
    }
    let provider = StubProvider::new(vec![vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("answer".into()),
                content: vec![ContentBlock::Text {
                    text: "done".into(),
                }],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage::default(),
            finish_reason: FinishReason::Stop,
            retries_used: 0,
        }),
    ]]);
    let tools = StubToolPlane::new();
    let bind = BindIdentity::new("/project", "test", "session");
    let seams = Seams {
        ordered: None,
        steer_yields: None,
        provider: &provider,
        tools: &tools,
        bind: bind.clone(),
        out: None,
        cancel: Default::default(),
        stop: Default::default(),
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &|| 2,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: None,
        step_progress: None,
        accepting_drain: None,
        model_call_ready: None,
        shutdown_seal: None,
        pause_for_auth_at_start: None,
        account_continue: None,
    };
    let request: SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "stub", "model_id": "m"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
    }))
    .unwrap();
    let mut request = broca_core::RunRequest::from_submission(
        request,
        RunId("running".into()),
        bind,
        broca_protocol::SubmissionId("sub-run".into()),
    );
    let admission = crate::admit::admission(
        &mut request,
        &broca_core::RunControl::default(),
        &provider,
        &session.operations,
        Some(1),
    )
    .unwrap();
    let mut parts = MemoryParts::default();
    let result = if shared {
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let actor = async {
            let mut first_lookup = true;
            while let Some(request) = link.next().await {
                if let Request::SendRecords { submission_id, .. } = &request {
                    if std::mem::take(&mut first_lookup) {
                        assert_eq!(submission_id, FRONT);
                        if matches!(head, Head::SelectedAtLookup) {
                            let (first, records) = name_selected_turn(&mut session).await;
                            link.note_own(first, &records);
                        }
                    }
                }
                link.serve(&mut session, request).await;
            }
        };
        let result = tokio::select! {
            result = run(&mut writer, &mut parts, admission, &seams) => result,
            () = actor => unreachable!("the run still holds its writer"),
        };
        assert_eq!(writer.names_selected_turn(), !matches!(head, Head::Legacy));
        result
    } else {
        run(&mut session, &mut parts, admission, &seams).await
    };

    let selected = !matches!(head, Head::Legacy);
    if !selected && !bound {
        assert!(
            matches!(result, Err(LoopError::Session(SessionError::Segment(_)))),
            "{result:?}"
        );
    } else {
        assert_eq!(result.unwrap().reason, RunFinishReason::Completed);
        assert_eq!(provider.calls().len(), 1);
    }
    let records = session.open_log_records().await.unwrap();
    let delivered: Vec<_> = records
        .iter()
        .filter_map(|(_, record)| match record {
            Record::Delivery(delivery) => Some(delivery.submission_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(delivered, if selected { &[FOLLOWER][..] } else { &[] });
    assert!(session
        .operations
        .queue
        .iter()
        .any(|entry| entry.submission_id == FRONT));
}

#[tokio::test]
async fn writer_answer_first_index_failure_through_direct_session() {
    run_with_first_lookup_failure(Head::Selected, false, false).await;
    run_with_first_lookup_failure(Head::Legacy, false, false).await;
}

#[tokio::test]
async fn writer_answer_first_index_failure_through_shared_writer() {
    run_with_first_lookup_failure(Head::Selected, true, false).await;
    run_with_first_lookup_failure(Head::SelectedAtLookup, true, false).await;
    run_with_first_lookup_failure(Head::Legacy, true, false).await;
}

#[tokio::test]
async fn writer_answer_legacy_first_index_failure_keeps_spend_retry_cutoff() {
    run_with_first_lookup_failure(Head::Legacy, false, true).await;
    run_with_first_lookup_failure(Head::Legacy, true, true).await;
}

async fn shared_failure_at_boundary(selected: bool, fail_fold: bool) {
    let mut session = session().await;
    session
        .append(
            &[
                order(FRONT, &["steer"], None),
                queued(FRONT),
                retry(FRONT),
                order(FOLLOWER, &["steer"], None),
                queued(FOLLOWER),
            ],
            true,
        )
        .await
        .unwrap();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    if selected {
        let (first, records) = name_selected_turn(&mut session).await;
        link.note_own(first, &records);
    }
    let actor = async {
        while let Some(request) = link.next().await {
            if matches!(&request, Request::SendRecords { submission_id, .. } if submission_id == FRONT)
            {
                if fail_fold {
                    // This is a bad catch-up payload, not a bad read of the front's records.
                    link.note_own(session.next_seq(), &[retry("sub-not-queued")]);
                } else {
                    // The owner drops the first lookup's reply after answering CaughtUp.
                    continue;
                }
            }
            link.serve(&mut session, request).await;
        }
    };
    let mut read = OrderedSendsRead {
        tier: "default".into(),
        entries: Default::default(),
        queue_occurrences: 0,
    };
    let result = tokio::select! {
        result = Box::pin(ordered_sends(&mut writer, &mut read)) => result,
        () = actor => unreachable!("the run still holds its writer"),
    };
    assert_eq!(writer.names_selected_turn(), selected);
    if selected && fail_fold {
        assert!(matches!(
            result,
            Err(LoopError::Session(SessionError::Fold(_)))
        ));
    } else if selected {
        assert!(matches!(
            result,
            Err(LoopError::Session(SessionError::OwnerGone))
        ));
    } else {
        let orders = result.unwrap();
        assert!(orders.sends.contains_key(FOLLOWER));
        let (cut, actions) = step_deliveries(
            writer.operations(),
            writer.conversation(),
            &orders,
            "run",
            2,
            |_, _| false,
        );
        assert_eq!(cut, 0);
        assert!(actions.is_empty());
    }
}

#[tokio::test]
async fn writer_answer_dropped_first_reply_is_fatal_only_with_selected_turn() {
    shared_failure_at_boundary(true, false).await;
    shared_failure_at_boundary(false, false).await;
}

#[tokio::test]
async fn writer_answer_failed_catch_up_during_lookup_is_not_a_failed_read() {
    shared_failure_at_boundary(true, true).await;
}
