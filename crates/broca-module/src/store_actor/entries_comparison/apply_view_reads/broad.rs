use super::*;

#[tokio::test]
async fn apply_view_batches_full_sealed_scans_for_a_sealed_cut_and_no_cut() {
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
    let mut next_session = Some(session);
    for (versions, reopen) in [
        (&[(2, "first cut"), (3, "second cut")][..], true),
        (&[(4, "reopened cut"), (5, "no cut")][..], false),
    ] {
        let session = next_session.take().unwrap();
        let actor = actor(session, parts.clone(), None, None)
            .with_sealed_view_summaries(Arc::clone(&summaries));
        let (commands, served) = serve_until_idle(actor, backend);
        for &(version, phase) in versions {
            crate::store_entries::PROJECTED.with(|count| count.set(0));
            backend.trace_object_reads();
            let outcome = apply(&commands, View::seal(version, edits.clone())).await;
            assert!(
                matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
                "{phase}: {outcome:?}"
            );
            let projected = crate::store_entries::PROJECTED.with(|count| count.get());
            if matches!(version, 3 | 4) {
                assert_eq!(
                    projected, 9,
                    "the cut only projects its tail through the range reader"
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
        session.close().await.unwrap();
        if reopen {
            next_session = Some(
                Session::load(backend, addr.clone(), &triple(), &deployment)
                    .await
                    .unwrap(),
            );
        }
    }

    // Even the text alone spans more than a thousand blocks. The cold cut and no-cut view
    // need them all, in batches; the warm cut only needs its named entries and short tail.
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
