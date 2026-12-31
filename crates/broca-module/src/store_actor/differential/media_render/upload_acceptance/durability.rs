use std::io;

use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{
    before_next_log_sync_for_test, fill_disk_for_next_object_for_test,
};

use super::*;

cipher_tests!(upload_acceptance_failed_write_or_barrier);

async fn upload_acceptance_failed_write_or_barrier(cipher: Cipher) {
    for after_append in [false, true] {
        let store = both(three_texts(), false, cipher).await;
        let png = Upload::staged(&store.side, PNG, "image/jpeg");
        let wide = Upload::staged(&store.side, WIDE, "image/gif");
        let cut_reached = Arc::new(AtomicBool::new(false));
        if after_append {
            let reached = cut_reached.clone();
            before_next_log_sync_for_test(
                StorageClass::Ordinary.store_root(&store.side.dir),
                move || {
                    reached.store(true, Ordering::SeqCst);
                    Err(io::Error::other("synthetic acceptance barrier failure"))
                },
            );
        } else {
            fill_disk_for_next_object_for_test();
        }
        let outcome = store
            .side
            .send(
                "failed",
                photo("must not acknowledge", &[&png.id, &wide.id]),
            )
            .await;
        let SendOutcome::Transient(reason) = outcome else {
            panic!("a failed write must be retryable: {outcome:?}");
        };
        if after_append {
            assert_eq!(reason, "broca could not save your message. Try again.");
        } else {
            assert!(reason.starts_with("disk_full: "), "{reason}");
        }
        assert_eq!(
            store.sent().len(),
            1,
            "the failed send must not call the model"
        );
        assert_eq!(cut_reached.load(Ordering::SeqCst), after_append);

        assert!(
            matches!(
                store.side.send("next", text("the following send")).await,
                SendOutcome::Active { .. }
            ),
            "the next send must not reuse the failed holder"
        );
        store.side.idle().await;
        png.remove_staging(&store.side);
        wide.remove_staging(&store.side);
        let store = store.restarted(true, three_texts()).await;
        let rows = records(&store.side).await;
        let failed_start = rows
            .iter()
            .find(|(_, row)| matches!(row, Record::RunStart(start) if start.run_id == "failed"));
        let next_start = rows
            .iter()
            .find(|(_, row)| matches!(row, Record::RunStart(start) if start.run_id == "next"))
            .expect("the following send starts");
        let linked = receipts(&rows);
        assert!(linked.iter().all(|(seq, _, _)| *seq != next_start.0));
        if let Some((seq, _)) = failed_start {
            assert!(
                after_append,
                "a pre-append failure cannot leave an acceptance"
            );
            assert_eq!(
                linked,
                [(
                    *seq,
                    Owner::Start,
                    json!([
                        png.expected_link(&store.side),
                        wide.expected_link(&store.side)
                    ])
                )]
            );
            png.assert_reader_replies(&store.side).await;
            wide.assert_reader_replies(&store.side).await;
        } else {
            assert!(linked.is_empty());
            for upload in [&png, &wide] {
                let result = links::Operation::Commit
                    .call(&store.side.registry, &store.side.key, &upload.id)
                    .await;
                assert!(
                    matches!(result, Err(crate::serve::ServeError::Upload(error)) if error.code == "unknown_upload")
                );
            }
            assert!(!rows.iter().any(|(_, row)| !stored_media(row).is_empty()));
        }
    }
}
