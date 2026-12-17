use super::*;
use broca_core::compaction_v2::received::ReceivedView;
use broca_session_loop::compaction::{restore_live, view_record};

#[tokio::test]
async fn apply_view_only_projects_the_cut_tail_after_restart() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(ADDR.into());
    let deployment = deployment().creating(broca_session_store::keys::Cipher::XChaCha20Poly1305);
    let session = Session::create(backend, addr.clone(), triple(), &deployment, false)
        .await
        .unwrap();
    let parts = SharedParts::new(Box::<MemoryParts>::default());
    let (commands, seeded) = spawn(session, parts.clone(), None, None);
    let sent = send_planned(
        &commands,
        "seed",
        untooled("start"),
        "plan-1",
        Some(compacting_manifest(false)),
    )
    .await;
    assert!(matches!(sent, SendOutcome::Active { .. }), "{sent:?}");
    completed(&commands, "seed").await;
    drop(commands);
    let mut session = seeded.await.unwrap();
    let mut edits = history(&mut session, SEALED, 32, ViewCut::Sealed).await;
    session.close().await.unwrap();
    let summaries = Arc::new(crate::store_actor::SealedSummaryCache::default());
    let transcript = backend
        .object_names(&addr)
        .into_iter()
        .find(|name| name.ends_with("/t"))
        .unwrap();
    let segment = backend
        .get_object(&addr, &transcript)
        .await
        .unwrap()
        .unwrap();
    let size = segment.len() as u64;
    use broca_session_store::segment::{SegmentLayout, FOOTER};
    let (index, _) = SegmentLayout::index_span(&segment[(size - FOOTER) as usize..], size).unwrap();
    drop(segment);

    let mut counts = Vec::new();
    let mut next_session = Some(
        Session::load(backend, addr.clone(), &triple(), &deployment)
            .await
            .unwrap(),
    );
    for (versions, reopen) in [
        (
            &[(2, "first cut after restart"), (3, "second cut")][..],
            true,
        ),
        (&[(4, "reopened cut"), (5, "no cut")][..], false),
    ] {
        let session = next_session.take().unwrap();
        let next_seq = session.next_seq();
        let restored = restore_live(&session, &bind()).await.unwrap();
        let mut previous = restored.latest_received().cloned();
        let mut expected = Vec::new();
        let actor = actor(session, parts.clone(), None, None)
            .with_sealed_view_summaries(Arc::clone(&summaries));
        let (commands, served) = serve_until_idle(actor, backend);
        for &(version, phase) in versions {
            let view = View::seal(version, edits.clone());
            let received = ReceivedView::parse(&to_raw_value(&view).unwrap()).unwrap();
            let record = view_record(previous.as_ref(), &received, Some("ck-mc")).unwrap();
            expected.push((record.kind(), record.encode_body()));
            previous = Some(received);
            crate::store_entries::PROJECTED.with(|count| count.set(0));
            backend.trace_object_reads();
            let outcome = apply(&commands, view).await;
            assert!(
                matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
                "{phase}: {outcome:?}"
            );
            let projected = crate::store_entries::PROJECTED.with(|count| count.get());
            if version != 5 {
                assert_eq!(
                    projected, 9,
                    "{phase}: the cut only projects its tail through the range reader"
                );
            } else {
                assert_eq!(
                    projected,
                    SEALED as usize + 8,
                    "{phase}: project every entry"
                );
            }
            let trace = backend.take_object_read_trace();
            let ranges = trace
                .iter()
                .filter(|read| read.name == transcript && read.range.is_some());
            // A reopened actor reads the layout again, but the summary still saves block reads.
            let blocks = ranges.clone().filter(|read| {
                read.range
                    .as_ref()
                    .is_some_and(|range| range.start > 0 && range.end <= index)
            });
            counts.push((ranges.count(), blocks.count()));
            if version == 4 {
                edits.remove(0);
            }
        }
        let session = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, served)
            .await
            .unwrap()
            .unwrap();
        drop(commands);
        let actual: Vec<_> = session
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .filter(|(seq, _)| *seq >= next_seq)
            .map(|(_, record)| (record.kind(), record.encode_body()))
            .collect();
        assert!(
            actual == expected,
            "apply must append only the exact view records"
        );
        session.close().await.unwrap();
        if reopen {
            next_session = Some(
                Session::load(backend, addr.clone(), &triple(), &deployment)
                    .await
                    .unwrap(),
            );
        }
    }

    // The cold cut must still read the sealed blocks to summarize them. The warm cuts need
    // only their named entries and short tail; the no-cut view still projects every entry.
    assert!(
        counts.iter().all(|(ranges, _)| (1..128).contains(ranges)),
        "first cut, second cut, reopened cut, and no-cut range reads: {counts:?}"
    );
    assert!(
        counts[1..3]
            .iter()
            .all(|(_, warm)| warm * 2 < counts[0].1 && warm * 2 < counts[3].1),
        "first cut, second cut, reopened cut, and no-cut (range reads, block reads): {counts:?}"
    );
}
