use std::sync::atomic::{AtomicU64, Ordering};

use broca_session_store::{record::DeliveryOrdered, session::SessionError};

use super::{super::StartBy, *};

#[tokio::test]
async fn blocked_start_tests_the_order_deadline_after_the_parts_read() {
    const EXPIRES: u64 = 100;
    for with_media in [false, true] {
        for after_read in [EXPIRES - 1, EXPIRES] {
            let mut store = Store::new().await;
            store
                .append(
                    vec![
                        Record::DeliveryOrdered(DeliveryOrdered {
                            submission_id: START_SUBMISSION.into(),
                            order: json!({"modes":["idle_start"], "expires_at_ms": EXPIRES}),
                            sent_by: None,
                        }),
                        queued_start_send(),
                        account_question(START_SUBMISSION),
                    ],
                    true,
                )
                .await;
            let Record::RunEnd(mut close) = end("fixture-run") else {
                unreachable!()
            };
            close.reason = RunFinishReason::Cancelled;
            close.usage = Some(Default::default());
            close.ts_ms = Some(EXPIRES - 1);
            let records = [queued_start_record(&store), Record::RunEnd(close)];
            let clock = Arc::new(AtomicU64::new(EXPIRES - 2));
            let before = store.session.open_log_records().await.unwrap();
            let mut writer = store.appends();
            let bind = super::super::BindIdentity::new("/project", "store-actor", "s1");
            let sample = || clock.load(Ordering::SeqCst);
            let mut allowed = |_| true;
            let check = BlockedCheck({
                let clock = clock.clone();
                move || clock.store(after_read, Ordering::SeqCst)
            });
            writer.start_by = Some(StartBy {
                submission: START_SUBMISSION,
                latest_ms: u64::MAX,
                now_ms: &sample,
                // Isolate the final order check from the account attempt's own expiry check.
                account_allows: Some(&mut allowed),
                bind: &bind,
                queued_start: Some(Arc::new(check)),
                selected: None,
            });
            let result = append_start(&mut writer, &records, with_media).await;
            assert_eq!(sample(), after_read);
            let log = writer.open_log_records().await.unwrap();
            if after_read == EXPIRES {
                assert!(
                    matches!(result, Err(SessionError::StartedTooLate)),
                    "{result:?}"
                );
                assert_eq!(log, before);
                assert!(log
                    .iter()
                    .all(|(_, record)| !matches!(record, Record::RunStart(_))));
                assert_eq!(writer.operations().queue.len(), 1);
                assert_eq!(writer.operations().queue[0].submission_id, START_SUBMISSION);
            } else {
                assert!(result.is_ok(), "{result:?}");
                assert!(writer.operations().queue.is_empty());
                assert!(matches!(log[before.len()].1, Record::RunStart(_)));
                assert!(matches!(&log.last().unwrap().1, Record::RunEnd(end)
                    if end.reason == RunFinishReason::Cancelled));
            }
        }
    }
}
