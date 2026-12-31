use super::*;
use crate::store_open::replacement::tests::{
    original::copy,
    repairs::{
        settled::{hold_answer, store_run_setup},
        write_message,
    },
    sealed::{checked_events, local_part, referring, segment_path, source},
    snapshot,
};
use crate::store_open::replacement::{Outcome, Progress};
use broca_protocol::content::{ContentBlock, ToolResult};
use broca_protocol::RunFinishReason;
use broca_records::floor::RESTORE_BOUNDARY_FEATURE;
use broca_records::session_storage::StorageClass;
use broca_session_store::head::Residence;
use broca_session_store::keys::Cipher;
use broca_session_store::record::RestoreBoundary;
use broca_session_store::session::{PageDirection, PartRef, SealedPart, StoredEntry};
use std::collections::BTreeSet;
use std::fs;
use std::sync::Arc;

#[tokio::test]
async fn mixed_backup_settles_without_touching_the_backup_or_installed_chat() {
    let backup = Rig::new();
    let frozen = source(&backup, StorageClass::Durable, &key_b()).await;
    let frozen_id = ChatId::new(&frozen.bind);
    let earlier = local_part(&frozen.part);

    let prior = ChatId::new(&bind(&backup, "already-restored"));
    for chat in ["already-restored", "also-names-the-part"] {
        referring(&backup, chat, earlier.clone(), Residence::Local(())).await;
    }
    let mut writer = Session::load(
        backend(&backup),
        prior.addr.clone(),
        &prior.triple,
        &plain(),
    )
    .await
    .unwrap();
    // The old boundary deliberately uses the same timestamp as this preparation.
    writer
        .append(
            &[Record::RestoreBoundary(RestoreBoundary { at_ms: AT })],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    let completed = ChatId::new(&bind(&backup, "completed"));
    let mut writer = completed.create(&backup, &plain()).await;
    write_message(&mut writer, "done", "the completed transcript stays").await;
    writer.close().await.unwrap();

    let pending = ChatId::new(&bind(&backup, "pending"));
    let pending_addr = backup.create(&bind(&backup, "pending"), &key_a()).await;
    let store = backend(&backup);
    let setup = store_run_setup(&store, &key_b()).await;
    let mut writer = Session::load(&store, pending_addr, &pending.triple, &key_a())
        .await
        .unwrap();
    let saved = hold_answer(&mut writer, setup, false).await;
    writer.close().await.unwrap();
    drop(store);

    let installed = Rig::new();
    let mut writer = pending.create(&installed, &key_a()).await;
    write_message(&mut writer, "installed", "separate installed history").await;
    writer.close().await.unwrap();
    let backup_before = snapshot(&backup.root);
    let installed_before = snapshot(&installed.root);

    let part_before = read_part(&backup, &frozen.part).await;
    assert!(part_before.len() > 16);
    let mut chats = [
        frozen_id,
        prior,
        completed,
        pending,
        ChatId::new(&bind(&backup, "also-names-the-part")),
    ];
    chats.sort_by(|left, right| left.addr.cmp(&right.addr));
    let addresses: Vec<_> = chats.iter().map(|chat| chat.addr.clone()).collect();
    let working = copy(&backup);
    let (result, events) = working.run(&addresses, both_keys()).await;
    let prepared = result.unwrap();
    assert_eq!(snapshot(&backup.root), backup_before);
    assert_eq!(snapshot(&installed.root), installed_before);

    let mut expected = checked_events(&addresses);
    expected.extend(part_before.chunks(16).map(|page| Progress::PartPageRead {
        part: frozen.part.clone(),
        first: page.first().unwrap().ordinal,
        last: page.last().unwrap().ordinal,
    }));
    expected.extend(
        addresses
            .into_iter()
            .map(|addr| Progress::Completed { addr }),
    );
    assert_eq!(events, expected);
    assert_eq!(read_part(&working, &frozen.part).await, part_before);
    assert_eq!(
        fs::read(segment_path(&working, &frozen)).unwrap(),
        fs::read(segment_path(&backup, &frozen)).unwrap()
    );

    let mut final_features = BTreeSet::new();
    let key = both_keys();
    for chat in chats {
        let before = chat.view(&backup, &key).await;
        let after = chat.view(&working, &key).await;
        let returned = &prepared.chats[&chat.addr];
        assert!(matches!(returned.outcome, Outcome::Kept { .. }));
        assert_eq!(returned.features, after.head().features);
        assert_eq!(returned.session_id, before.head().session_id);
        assert_eq!(returned.triple, chat.triple);
        assert_eq!(after.head().triple, chat.triple);
        assert!(!std::path::Path::new(&chat.triple.project_root).exists());
        assert_eq!(returned.earlier, before.earlier());
        assert_eq!(after.earlier(), before.earlier());
        final_features.extend(after.head().features.iter().cloned());
        assert!(after
            .head()
            .features
            .iter()
            .any(|name| name == RESTORE_BOUNDARY_FEATURE));

        let old_boundaries = boundaries(&before).await;
        let new_boundaries = boundaries(&after).await;
        assert_eq!(
            old_boundaries.len(),
            usize::from(chat.triple.session == "already-restored")
        );
        assert_eq!(new_boundaries.len(), old_boundaries.len() + 1);
        assert_eq!(&new_boundaries[..old_boundaries.len()], old_boundaries);
        let (seq, at) = new_boundaries[old_boundaries.len()];
        assert!(seq >= before.next_seq());
        assert_eq!(at, AT);
        assert_settled(&before, &after, &saved).await;
    }
    assert_eq!(prepared.required_features, final_features);
    assert!(prepared.unverified_parts.is_empty());
    for class in StorageClass::ALL {
        assert!(!class
            .store_root(&working.root)
            .join("recovery-candidates")
            .exists());
    }

    // Ordinary open still initializes its candidate directories but does not walk the heads.
    let startup = copy(&backup);
    struct NoRuns;
    impl crate::executor::RunExecutor for NoRuns {}
    let reads = broca_session_store::backend::head_file_reads();
    let _runtime = crate::store_open::StoreRuntime::open_without_key(
        &startup.root,
        None,
        Cipher::None,
        Arc::new(NoRuns),
        std::time::Duration::from_secs(60),
    )
    .await
    .unwrap();
    assert_eq!(broca_session_store::backend::head_file_reads(), reads);
    for class in StorageClass::ALL {
        assert!(class
            .store_root(&startup.root)
            .join("recovery-candidates")
            .is_dir());
    }
}

async fn read_part(rig: &Rig, reference: &PartRef) -> Vec<StoredEntry> {
    let part = SealedPart::open(backend(rig), &key_b(), reference)
        .await
        .unwrap();
    assert_eq!(part.reference(), reference);
    part.entries(reference.first, PageDirection::Forward, 48)
        .await
        .unwrap()
}

async fn assert_settled(
    before: &SessionView<LocalBackend>,
    after: &SessionView<LocalBackend>,
    saved: &ToolResult,
) {
    assert_eq!(
        after.operations.harness_freeze,
        before.operations.harness_freeze
    );
    assert_eq!(
        after.operations.retention_policy,
        before.operations.retention_policy
    );
    assert_eq!(
        after.operations.session_usage,
        before.operations.session_usage
    );
    assert!(after
        .operations
        .run
        .as_ref()
        .is_none_or(|run| run.finished.is_some()));
    assert!(after.operations.queue.is_empty());
    assert!(after.operations.billing_owed.is_empty());
    assert!(after.operations.last_send_run.is_none());
    assert!(after.operations.last_cache_send.is_none());
    assert!(after.operations.last_cache_attempt_digest.is_none());

    let old = before.open_log_records().await.unwrap();
    let new = after.open_log_records().await.unwrap();
    assert_eq!(&new[..old.len()], old);
    let appended = &new[old.len()..];
    let old_entries = before.entries(before.first_ordinal(), 64).await.unwrap();
    let entries = after.entries(after.first_ordinal(), 64).await.unwrap();
    if before.head().triple.session == "pending" {
        assert_eq!(before.operations.queue.len(), 1);
        assert!(before
            .operations
            .run
            .as_ref()
            .is_some_and(|run| run.finished.is_none()));
        assert!(before.operations.last_cache_send.is_some());
        assert!(before.operations.session_usage.is_some());
        assert!(appended.iter().any(|(_, record)| matches!(record,
            Record::SendEnded(ended) if ended.submission_id == "pending-send")));
        assert!(appended.iter().any(|(_, record)| matches!(record, Record::RunEnd(end)
            if end.reason == RunFinishReason::Interrupted && end.interrupt_reason.as_deref() == Some("restored_from_backup"))));
        let placed = before.conversation.placed as usize;
        assert_eq!(&entries[..placed], &old_entries[..placed]);
        assert!(entries[placed..].iter().any(|entry| {
            entry.next.iter().chain(std::iter::once(&entry.message)).any(|message| {
                message.content.iter().any(|block| matches!(block, ContentBlock::ToolResult(result) if result == saved))
            })
        }));
        // Preparation only closes out the old turn. No new send, resume, or billing records.
        assert!(
            appended.iter().all(|(_, record)| matches!(
                record,
                Record::WriterOpened(_)
                    | Record::SendEnded(_)
                    | Record::ToolReply(_)
                    | Record::ToolOutcome(_)
                    | Record::EntryFacts(_)
                    | Record::TurnFacts(_)
                    | Record::BatchEnd(_)
                    | Record::RunEnd(_)
                    | Record::RestoreBoundary(_)
            )),
            "appended: {}",
            broca_test_support::record_kinds(appended.iter().map(|(_, record)| record))
        );
    } else {
        assert_eq!(entries, old_entries);
        assert!(appended.iter().all(|(_, record)| matches!(
            record,
            Record::WriterOpened(_) | Record::RestoreBoundary(_)
        )));
    }
}
