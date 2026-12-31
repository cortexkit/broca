use super::restore_boundary::{log_bytes, queued, run_start};
use super::{addr, deployment, event, triple};
use crate::backend::{MemoryBackend, SessionBackend as _};
use crate::codec::{put_req, ByteBuf, Message as _, Raw, Value};
use crate::fold::operations::{AccountWaitState, Operations, Pending};
use crate::keys::Cipher;
use crate::record::{
    AccountQuestion, AccountWait, AccountWaitReason, Delivery, PromoteOutcome, QueuedAdmission,
    QueuedSpendRetry, Record, Retraction, SendEnded, SendPromoted, SendWaitReason, SendWaiting,
};
use crate::session::{Carry, Session, SessionError, SPEND_RETRY_FEATURE};
use futures::executor::block_on;

const RUN: &str = "fixture-run";
const ID: &str = "sub-fixture-run";
const CHOICE: &str = " private choice for retry 01234 ~ ";
const QUESTION: &str = include_str!("../../record/account_question/account_question.golden.json");

cipher_tests!(
    spend_retry_debug_and_json_keep_the_choice_private,
    spend_retry_append_checks_all_records_before_publication,
    spend_retry_removals_leave_no_binding_and_preserve_activity_rules,
);

fn question(provider: Option<&str>) -> AccountQuestion {
    let mut json: serde_json::Value = serde_json::from_str(QUESTION).unwrap();
    if let Some(provider) = provider {
        json["provider"] = provider.into();
    }
    AccountQuestion::read(Raw::Len(json.to_string().as_bytes())).unwrap()
}

fn retry(choice: &str, first: u64, next: u64, deadline: u64) -> Record {
    Record::QueuedSpendRetry(
        QueuedSpendRetry::new(
            ID.into(),
            question(None),
            choice.into(),
            first,
            deadline,
            next,
        )
        .unwrap(),
    )
}

pub(super) fn valid_retry() -> Record {
    retry(CHOICE, 40_000, 41_000, 70_000)
}

#[test]
fn staged_queue_counts_survive_filtering_and_wait_prefix_removals() {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        let Record::QueuedSend(mut marked) = queued("marked") else {
            unreachable!()
        };
        marked.refuse_spend_limit = Some(true);
        let Record::QueuedSend(mut opt_in) = opted_in() else {
            unreachable!()
        };
        opt_in.submission_id = "account".into();
        session
            .append(
                &[
                    Record::QueuedSend(marked),
                    queued(ID),
                    valid_retry(),
                    Record::QueuedSend(opt_in),
                    queued("spending"),
                ],
                true,
            )
            .await
            .unwrap();

        for (filter, expected) in [
            (None, (1, 1)),
            (Some("marked"), (0, 1)),
            (Some(ID), (1, 0)),
            (Some("account"), (0, 0)),
        ] {
            let stage = session.operations.stage_queue(filter);
            assert_eq!((stage.spend_retry_count, stage.marked_send_count), expected);
            assert_eq!(
                stage.spend_retry_count,
                stage
                    .queue
                    .iter()
                    .filter(|entry| entry.spend_retry.is_some())
                    .count()
            );
            assert_eq!(
                stage.marked_send_count,
                stage
                    .queue
                    .iter()
                    .filter(|entry| entry.refuse_spend_limit.is_some())
                    .count()
            );
        }

        let remove = |id: &str| {
            Record::Retraction(Retraction {
                submission_id: id.into(),
                failure: None,
                ended: None,
            })
        };
        let Record::AccountWait(mut account) = account_wait() else {
            unreachable!()
        };
        account.submission_id = "account".into();
        let batch = [
            remove("marked"),
            remove(ID),
            Record::AccountWait(account),
            wait("spending", SendWaitReason::SpendCheck, 10_000, true),
        ];
        assert!(session.check_account_waits(&batch).unwrap());
        assert!(session.check_spend_check_waits(&batch).unwrap());
        session.append(&batch, true).await.unwrap();
        assert_eq!(
            (
                session.operations.spend_retry_count,
                session.operations.marked_send_count
            ),
            (0, 0)
        );
        assert!(session.operations.queue[0].account_wait.is_some());
        assert_eq!(session.operations.queue[1].spend_check_wait(), Some(10_000));
    });
}

fn admission(q: AccountQuestion) -> Record {
    Record::QueuedAdmission(QueuedAdmission {
        submission_id: ID.into(),
        previous_id: None,
        question: Box::new(q),
    })
}

fn opted_in() -> Record {
    let Record::QueuedSend(mut send) = queued(ID) else {
        unreachable!()
    };
    send.wait_for_account = Some(true);
    send.send_id = Some("send-fixture".into());
    Record::QueuedSend(send)
}

fn wait(id: &str, reason: SendWaitReason, origin: u64, active: bool) -> Record {
    Record::SendWaiting(SendWaiting {
        submission_id: id.into(),
        reason,
        first_refused_ms: origin,
        waiting: active,
        at_ms: 50_000,
    })
}

fn account_wait() -> Record {
    Record::AccountWait(AccountWait {
        submission_id: ID.into(),
        since_ms: 10,
        cause_since_ms: 10,
        reason: AccountWaitReason::AuthRequired,
        next_ms: None,
        pool_reset: None,
    })
}

fn promote() -> Record {
    Record::SendPromoted(SendPromoted {
        request_id: "promote-1".into(),
        caller: "direct".into(),
        send_id: "send-fixture".into(),
        submission_id: Some(ID.into()),
        outcome: PromoteOutcome::Promoted,
        reason: None,
        run_id: Some(RUN.into()),
        at_ms: 50_000,
    })
}

fn encoded_retry(submission: &str, choice: &str, first: u64, next: u64, deadline: u64) -> Vec<u8> {
    let mut body = Vec::new();
    put_req(&mut body, 1, false, &submission.to_owned());
    put_req(&mut body, 2, false, &question(None));
    put_req(&mut body, 3, false, &choice.to_owned());
    put_req(&mut body, 4, false, &first);
    put_req(&mut body, 5, false, &deadline);
    put_req(&mut body, 6, false, &next);
    body
}

#[test]
fn spend_retry_shape_is_checked_in_constructor_and_private_codec() {
    let mut operations = Operations::default();
    operations.apply(&queued(ID)).unwrap();
    let pending = operations.queue[0].encode();
    let cases = [
        (ID, " ".into(), 5, 6, 9, true),
        (ID, "~".repeat(256), 5, 30_005, 30_005, true),
        (ID, CHOICE.into(), u64::MAX - 2, u64::MAX, u64::MAX, true),
        (ID, String::new(), 5, 6, 9, false),
        (ID, "a".repeat(257), 5, 6, 9, false),
        (ID, "before\nafter".into(), 5, 6, 9, false),
        (ID, "a\x7f".into(), 5, 6, 9, false),
        (ID, "non ASCII: é".into(), 5, 6, 9, false),
        (ID, CHOICE.into(), 5, 4, 9, false),
        (ID, CHOICE.into(), 5, 10, 9, false),
        (ID, CHOICE.into(), 5, 6, 30_006, false),
        ("sub-another-run", CHOICE.into(), 5, 6, 9, false),
    ];
    for (submission, choice, first, next, deadline, valid) in cases {
        let value = QueuedSpendRetry::new(
            submission.into(),
            question(None),
            choice.clone(),
            first,
            deadline,
            next,
        );
        let bytes = encoded_retry(submission, &choice, first, next, deadline);
        assert_eq!(value.is_ok(), valid);
        assert_eq!(Record::decode(121, &bytes).is_ok(), valid);
        let mut checkpoint_entry = pending.clone();
        put_req(&mut checkpoint_entry, 21, true, &ByteBuf(bytes));
        assert_eq!(Pending::decode(&checkpoint_entry).is_ok(), valid);
        if let Ok(value) = value {
            assert_eq!(value.choice(), choice);
            assert_eq!(value.first_wait_ms(), first);
            assert_eq!(value.next_ms(), next);
            assert_eq!(value.deadline_ms(), deadline);
        }
    }
}

#[test]
fn spend_retry_checkpoint_refuses_competing_evidence_and_duplicate_entries() {
    let mut operations = Operations::default();
    operations.apply(&queued(ID)).unwrap();
    let unbound = operations.queue[0].clone();
    operations.apply(&queued(ID)).unwrap();
    assert!(Operations::decode(&operations.encode()).is_ok());
    operations.queue.pop();
    operations.apply(&valid_retry()).unwrap();
    let bound = operations.queue[0].clone();
    let restored = Operations::decode(&operations.encode()).unwrap();
    assert_eq!(restored.bound_send(ID), Some(&bound));
    for entries in [
        vec![bound.clone(), unbound.clone()],
        vec![unbound, bound.clone()],
        vec![bound.clone(), bound.clone()],
    ] {
        operations.queue = entries;
        assert_eq!(
            Operations::decode(&operations.encode()).unwrap_err().at,
            "Operations.queue"
        );
    }
    for change in [
        "vault", "spending", "account", "promoted", "question", "origin",
    ] {
        let mut entry = bound.clone();
        match change {
            "vault" => {
                entry.first_refused_ms = Some(5);
                entry.waits_for_vault = Some(true);
            }
            "spending" => {
                entry.first_spend_check_ms = Some(10_000);
                entry.waits_for_spend_check = Some(true);
            }
            "account" => {
                entry.wait_for_account = Some(true);
                entry.account_wait = Some(Box::new(AccountWaitState {
                    since_ms: 4,
                    cause_since_ms: 4,
                    reason: AccountWaitReason::AuthRequired,
                    next_ms: None,
                    pool_reset: None,
                }));
            }
            "promoted" => entry.promoted_into = Some(RUN.into()),
            "question" => {
                entry.wait_for_account = Some(true);
                entry.account_question = Some(Box::new(question(Some("other"))));
            }
            "origin" => entry.first_spend_check_ms = Some(9_999),
            _ => unreachable!(),
        }
        operations.queue = vec![entry];
        assert_eq!(
            Operations::decode(&operations.encode()).unwrap_err().at,
            "Pending.spend_retry",
            "{change}"
        );
    }
}

fn spend_retry_debug_and_json_keep_the_choice_private(cipher: Cipher) {
    use crate::frame::FrameKey;
    use crate::log::{self, ChainBase, LogEncoder};

    let record = valid_retry();
    let mut operations = Operations::default();
    operations.apply(&queued(ID)).unwrap();
    operations.apply(&record).unwrap();
    let checkpoint = operations.encode();
    let key = FrameKey::for_tests(cipher, 1, &[7; 32]);
    let bind = b"spend-retry-privacy";
    let mut encoder = LogEncoder::new(key.clone(), bind.to_vec(), 1, ChainBase::default());
    let mut bytes = encoder
        .checkpoint(&checkpoint)
        .unwrap()
        .into_written(&mut encoder);
    let appended = encoder.batch(std::slice::from_ref(&record)).unwrap();
    let encoded_debug = format!("{appended:?}");
    bytes.extend(appended.bytes);
    let read = log::read(&bytes, &key, bind, 0, |_| Ok(ChainBase::default())).unwrap();
    assert_eq!(read.records, [(1, record.clone())]);
    assert!(read
        .checkpoint
        .windows(CHOICE.len())
        .any(|window| window == CHOICE.as_bytes()));
    let choice_bytes = format!("{:?}", CHOICE.as_bytes());
    let choice_hex = crate::codec::hex(CHOICE.as_bytes());
    for ordinary in [
        serde_json::to_string(&record).unwrap(),
        format!("{record:?}"),
        format!("{operations:?}"),
        format!("{read:?}"),
        encoded_debug,
        format!("{:?}", Raw::Len(&checkpoint)),
        format!("{:?}", ByteBuf(checkpoint)),
    ] {
        assert!(!ordinary.contains(CHOICE));
        assert!(!ordinary.contains(choice_bytes.trim_matches(['[', ']'])));
        assert!(!ordinary.contains(&choice_hex));
    }
    assert_eq!(record.activity_ms(), None);
}

async fn assert_refused_unchanged(
    session: &mut Session<&MemoryBackend>,
    records: &[Record],
    carry: bool,
) {
    let before_head = session.backend.read_head(&addr()).await.unwrap();
    let before_log = log_bytes(session).await;
    let before_state = session.operations.encode();
    let error = if carry {
        session
            .seal_carrying(
                None,
                &Carry {
                    records,
                    ..Carry::default()
                },
                50_000,
            )
            .await
            .unwrap_err()
    } else {
        session.append(records, true).await.unwrap_err()
    };
    assert!(
        matches!(
            error,
            SessionError::QueuedSpendRetryRefused(_)
                | SessionError::Log(crate::log::LogError::BatchTooLarge(65_536))
        ),
        "{error:?}"
    );
    assert!(session.backend.read_head(&addr()).await.unwrap() == before_head);
    assert!(log_bytes(session).await == before_log);
    assert!(session.operations.encode() == before_state);
    assert!(!session.poisoned());
}

fn spend_retry_append_checks_all_records_before_publication(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        use SendWaitReason::{CredentialVaultUnavailable as Vault, SpendCheck as Spend};
        let changed_choice = retry("another choice", 40_000, 41_000, 70_000);
        let changed_question = Record::QueuedSpendRetry(
            QueuedSpendRetry::new(
                ID.into(),
                question(Some("other")),
                CHOICE.into(),
                40_000,
                70_000,
                41_000,
            )
            .unwrap(),
        );
        let rejected = [
            (queued(ID), vec![valid_retry(), queued(ID)]),
            (queued(ID), vec![valid_retry(), wait(ID, Vault, 0, true)]),
            (
                queued(ID),
                vec![valid_retry(), wait(ID, Spend, 10_000, true)],
            ),
            (
                queued(ID),
                vec![valid_retry(), wait(ID, Spend, 9_999, false)],
            ),
            (
                queued(ID),
                vec![wait(ID, Spend, 9_999, false), valid_retry()],
            ),
            (queued(ID), vec![queued(ID), valid_retry()]),
            (
                queued(ID),
                vec![valid_retry(), admission(question(Some("other")))],
            ),
            (
                opted_in(),
                vec![admission(question(Some("other"))), valid_retry()],
            ),
            (opted_in(), vec![account_wait(), valid_retry()]),
            (opted_in(), vec![valid_retry(), account_wait()]),
            (queued(ID), vec![promote(), valid_retry()]),
            (queued(ID), vec![valid_retry(), promote()]),
            (queued(ID), vec![valid_retry(), changed_choice]),
            (queued(ID), vec![valid_retry(), changed_question]),
            (
                queued(ID),
                vec![valid_retry(), retry(CHOICE, 40_000, 40_999, 70_000)],
            ),
            (
                queued(ID),
                vec![valid_retry(), retry(CHOICE, 40_000, 41_000, 69_999)],
            ),
            (
                queued(ID),
                vec![valid_retry(), retry(CHOICE, 40_001, 41_000, 70_000)],
            ),
        ];
        for (setup, batch) in rejected {
            let backend = MemoryBackend::default();
            let mut session = Session::create(&backend, addr(), triple(), &key, false)
                .await
                .unwrap();
            session.append(&[setup], true).await.unwrap();
            assert_refused_unchanged(&mut session, &batch, false).await;
            assert_refused_unchanged(&mut session, &batch, true).await;
            session.append(&batch[..1], true).await.unwrap();
            assert_refused_unchanged(&mut session, &batch[1..], false).await;
            assert_refused_unchanged(&mut session, &batch[1..], true).await;
        }

        let backend = MemoryBackend::default();
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        assert_refused_unchanged(&mut session, &[valid_retry()], false).await;
        session.append(&[queued(ID)], true).await.unwrap();
        let mut too_many = vec![event("other"); 65_535];
        too_many.push(valid_retry());
        assert_refused_unchanged(&mut session, &too_many, false).await;
        assert_refused_unchanged(&mut session, &too_many, true).await;

        let accepted = [
            (queued(ID), vec![wait(ID, Vault, 0, true), valid_retry()]),
            (
                queued(ID),
                vec![wait(ID, Spend, 10_000, true), valid_retry()],
            ),
            (
                queued(ID),
                vec![valid_retry(), wait(ID, Spend, 10_000, false)],
            ),
            (queued(ID), vec![valid_retry(), valid_retry()]),
            (
                queued(ID),
                vec![valid_retry(), retry(CHOICE, 40_000, 70_000, 70_000)],
            ),
            (opted_in(), vec![valid_retry(), admission(question(None))]),
            (opted_in(), vec![admission(question(None)), valid_retry()]),
        ];
        for (setup, batch) in accepted {
            let mut result = None;
            for split in [false, true] {
                let backend = MemoryBackend::default();
                let mut session = Session::create(&backend, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                session
                    .append(std::slice::from_ref(&setup), true)
                    .await
                    .unwrap();
                if split {
                    for record in &batch {
                        session
                            .append(std::slice::from_ref(record), true)
                            .await
                            .unwrap();
                    }
                } else {
                    session.append(&batch, true).await.unwrap();
                }
                assert!(session.head().names(SPEND_RETRY_FEATURE));
                let entry = session.operations.bound_send(ID).unwrap();
                assert_eq!((entry.vault_wait(), entry.spend_check_wait()), (None, None));
                if let Some(before) = &result {
                    assert_eq!(entry, before);
                } else {
                    result = Some(entry.clone());
                }
            }
        }
    });
}

fn spend_retry_removals_leave_no_binding_and_preserve_activity_rules(cipher: Cipher) {
    block_on(async {
        let key = deployment(cipher);
        let Record::RunStart(mut start) = run_start(RUN) else {
            unreachable!()
        };
        start.submission_id = Some(ID.into());
        let removals = [
            Record::RunStart(start),
            Record::Delivery(Delivery {
                submission_id: ID.into(),
                run_id: RUN.into(),
                mode: "steer".into(),
                input: Vec::new(),
                tool_call_id: None,
                appended_text: None,
                written_at_ms: None,
                tags_v1: None,
                input_listed: None,
                message: None,
            }),
            Record::Retraction(Retraction {
                submission_id: ID.into(),
                failure: None,
                ended: None,
            }),
            Record::SendEnded(SendEnded {
                submission_id: ID.into(),
                reason: None,
            }),
        ];
        for removal in &removals {
            for split in [false, true] {
                let backend = MemoryBackend::default();
                let mut session = Session::create(&backend, addr(), triple(), &key, false)
                    .await
                    .unwrap();
                session.append(&[queued(ID)], true).await.unwrap();
                assert_refused_unchanged(&mut session, &[removal.clone(), valid_retry()], false)
                    .await;
                if split {
                    let activity = session.open_log_activity_ms();
                    let seq = session.append(&[valid_retry()], true).await.unwrap();
                    assert_eq!(session.open_log_activity_ms(), activity);
                    assert!(session
                        .find_id(crate::idindex::IdKind::SubmissionId, ID)
                        .await
                        .unwrap()
                        .contains(&(seq, valid_retry())));
                    session
                        .append(std::slice::from_ref(removal), true)
                        .await
                        .unwrap();
                } else {
                    session
                        .append(&[valid_retry(), removal.clone()], true)
                        .await
                        .unwrap();
                }
                assert!(!session.operations.has_spend_retries());
                assert!(session.operations.queue.is_empty());
                assert_refused_unchanged(&mut session, &[valid_retry()], false).await;
                session.append(&[queued(ID)], true).await.unwrap();
                assert!(session.operations.queue[0].spend_retry.is_none());
            }
        }
    });
}

#[test]
fn spend_retry_oversized_body_is_refused_before_append_or_seal_publication() {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session.append(&[queued(ID)], true).await.unwrap();
        let provider = "p".repeat(crate::frame::MAX_BODY);
        let record = Record::QueuedSpendRetry(
            QueuedSpendRetry::new(
                ID.into(),
                question(Some(&provider)),
                CHOICE.into(),
                40_000,
                70_000,
                41_000,
            )
            .unwrap(),
        );
        assert_refused_unchanged(&mut session, std::slice::from_ref(&record), false).await;
        assert_refused_unchanged(&mut session, &[record], true).await;
    });
}

#[test]
fn spend_retry_removal_can_precede_a_service_wait_on_another_entry() {
    block_on(async {
        let backend = MemoryBackend::default();
        let key = deployment(Cipher::None);
        let mut session = Session::create(&backend, addr(), triple(), &key, false)
            .await
            .unwrap();
        session
            .append(&[queued(ID), valid_retry(), queued("other")], true)
            .await
            .unwrap();
        session
            .append(
                &[
                    Record::Retraction(Retraction {
                        submission_id: ID.into(),
                        failure: None,
                        ended: None,
                    }),
                    wait("other", SendWaitReason::SpendCheck, 10_000, true),
                ],
                true,
            )
            .await
            .unwrap();
        assert!(!session.operations.has_spend_retries());
        assert_eq!(session.operations.queue[0].spend_check_wait(), Some(10_000));
    });
}
