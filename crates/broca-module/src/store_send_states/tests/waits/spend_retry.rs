use super::*;
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::record::{AccountQuestion, QueuedSpendRetry};

fn retry(id: &str, next: u64) -> Record {
    let question = include_str!(
        "../../../../../broca-session-store/src/record/account_question/account_question.golden.json"
    );
    let question = AccountQuestion::read(Raw::Len(question.trim_end().as_bytes())).unwrap();
    Record::QueuedSpendRetry(
        QueuedSpendRetry::new(
            id.into(),
            question,
            "saved route choice".into(),
            FUTURE,
            FUTURE + 10_000,
            next,
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn unsettled_queued_retry_replaces_the_prior_service_wait_in_the_notification_index() {
    const ID: &str = "sub-fixture-run";
    for reason in [
        SendWaitReason::CredentialVaultUnavailable,
        SendWaitReason::SpendCheck,
    ] {
        for split in [false, true] {
            let rig = Rig::new();
            let mut session = rig.create().await;
            let sink = rig.observe(&mut session).await;
            let first = session
                .append(&[send(ID, Some("key"), module("aft"), false, false)], true)
                .await
                .unwrap();
            rig.expect(&sink, &[("aft", "key", first, "pending")]);
            let wait = Record::SendWaiting(SendWaiting {
                submission_id: ID.into(),
                reason,
                first_refused_ms: FUTURE,
                waiting: true,
                at_ms: FUTURE,
            });
            let first = session.next_seq();
            if split {
                session
                    .append(std::slice::from_ref(&wait), true)
                    .await
                    .unwrap();
                rig.expect(&sink, &[("aft", "key", first, "pending")]);
                session.append(&[retry(ID, FUTURE)], true).await.unwrap();
                rig.expect(&sink, &[("aft", "key", first + 1, "pending")]);
            } else {
                session
                    .append(&[wait.clone(), retry(ID, FUTURE)], false)
                    .await
                    .unwrap();
                rig.expect(&sink, &[]);
                session.sync().await.unwrap();
                rig.expect(
                    &sink,
                    &[
                        ("aft", "key", first, "pending"),
                        ("aft", "key", first + 1, "pending"),
                    ],
                );
            }
            let entry = session.operations.bound_send(ID).unwrap();
            assert_eq!(entry.vault_wait(), None);
            assert_eq!(entry.spend_check_wait(), None);
            let facts = crate::store_send_waits::PendingWaits::from(entry);
            let awaits = crate::store_send_waits::WaitContext::from(session.operations.as_ref())
                .active_wait(&facts, false, None)
                .unwrap()
                .into_awaits(FUTURE + 10_000);
            assert_eq!(
                serde_json::to_value(awaits).unwrap(),
                json!({
                    "party": "runner", "reason": "spending_unsettled",
                    "since_ms": FUTURE, "deadline_ms": FUTURE + 10_000,
                })
            );
            assert_eq!(
                entry.first_refused_ms.or(entry.first_spend_check_ms),
                Some(FUTURE)
            );
            assert!(session
                .append(&[retry(ID, FUTURE), wait], true)
                .await
                .is_err());
            session
                .append(&[retry(ID, FUTURE), retry(ID, FUTURE + 1_000)], true)
                .await
                .unwrap();
            rig.expect(&sink, &[]);
        }
    }
}
