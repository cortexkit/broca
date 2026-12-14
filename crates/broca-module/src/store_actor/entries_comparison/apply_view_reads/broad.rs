use super::*;

#[tokio::test]
async fn apply_view_batches_full_sealed_scans_for_a_sealed_cut_and_no_cut() {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let addr = SessionAddr(ADDR.into());
    let session = Session::create(
        backend,
        addr.clone(),
        triple(),
        &deployment().creating(broca_session_store::keys::Cipher::XChaCha20Poly1305),
        false,
    )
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
    let mut edits = history(&mut session, SEALED, NAMED, ViewCut::Sealed).await;
    let (commands, served) = spawn(session, parts, None, None);
    let transcript = backend
        .object_names(&addr)
        .into_iter()
        .find(|name| name.ends_with("/t"))
        .unwrap();

    let mut counts = Vec::new();
    for (version, shape) in [(2, "sealed cut"), (3, "no cut")] {
        crate::store_entries::PROJECTED.with(|count| count.set(0));
        backend.trace_object_reads();
        let (reply, answer) = oneshot::channel();
        commands
            .send(LineageCmd::Store {
                command: StoreCommand::ApplyView(Box::new(ApplyViewCommand {
                    view: to_raw_value(&View::seal(version, edits.clone())).unwrap(),
                    caller: Some("ck-mc".into()),
                })),
                reply,
            })
            .unwrap();
        let outcome = answer.await.unwrap();
        assert!(
            matches!(&outcome, StoreOutcome::ViewApplied(answer) if answer == r#"{"answer":"accepted"}"#),
            "{shape}: {outcome:?}"
        );
        assert_eq!(
            crate::store_entries::PROJECTED.with(|count| count.get()),
            SEALED as usize + 8,
            "{shape}: project every entry"
        );
        counts.push(
            backend
                .take_object_read_trace()
                .iter()
                .filter(|read| read.name == transcript && read.range.is_some())
                .count(),
        );
        if version == 2 {
            edits.remove(0);
        }
    }
    drop(commands);
    served.await.unwrap();

    // At 16 KiB per block, even the text alone spans more than a thousand blocks. Both
    // checks must still read all of them, but neither should make a backend call per block.
    assert!(
        counts.iter().all(|count| (1..128).contains(count)),
        "sealed cut and no cut range reads: {counts:?}"
    );
}
