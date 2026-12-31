use broca_records::session_storage::StorageClass;
use broca_session_store::{
    backend::SessionAddr,
    session::{NewInputMedia, Session},
};

use super::*;

cipher_tests!(upload_acceptance_keeps_unlinked_delivery_outputs);

async fn upload_acceptance_keeps_unlinked_delivery_outputs(cipher: Cipher) {
    use super::super::crash_cuts::{boundaries, snapshot};

    let store = Rendered::new(true, three_texts(), true, cipher).await;
    assert!(matches!(
        store.side.send("busy", text("wait here")).await,
        SendOutcome::Active { .. }
    ));
    broca_test_support::wait_until("the first provider call reaches its gate", || async {
        (!store.sent().is_empty())
            .then_some(())
            .ok_or_else(|| "the provider has not been called".into())
    })
    .await;
    let key = &store.side.key;
    let before = records(&store.side).await.last().unwrap().0;
    let (path, _) = boundaries(&store.side.dir, key, cipher).await;
    let end = std::fs::metadata(store.side.dir.join(&path)).unwrap().len();
    let upload = Upload::staged(&store.side, PNG, "image/jpeg");
    let request = || photo("the same attachment", &[&upload.id]);
    let answer = serve_send(
        &store.side,
        "queued",
        Some("key"),
        request(),
        Delivery::Queue,
        None,
    )
    .await;
    assert!(
        matches!(answer, Ok(SendResponse::Pending { .. })),
        "{answer:?}"
    );
    store.side.registry.begin_accepting_drain(u64::MAX);
    broca_test_support::wait_until(
        "the busy run finishes without placing the queue",
        || async {
            store.side.gate.as_ref().unwrap().notify_one();
            (store.side.registry.slot_counts().runs_in_flight == 0)
                .then_some(())
                .ok_or_else(|| "the busy run is still in flight".into())
        },
    )
    .await;
    upload.remove_staging(&store.side);

    let after = records(&store.side).await;
    let mut suffix = after
        .into_iter()
        .filter(|(at, _)| *at > before)
        .map(|(_, record)| record)
        .collect::<Vec<_>>();
    let Some(Record::QueuedSend(queued)) = suffix.first_mut() else {
        panic!("the first new record is queue acceptance");
    };
    let mut receipt = queued.receipt.as_ref().unwrap().parse();
    assert_eq!(
        receipt.as_object_mut().unwrap().remove("uploads"),
        Some(json!([upload.expected_link(&store.side)]))
    );
    let identity = receipt["request_identity_digest"]
        .as_str()
        .expect("a keyed acceptance freezes its digest")
        .to_owned();
    queued.receipt = Some(receipt.into());
    assert_eq!(queued.media.len(), 1);
    let pointer = queued.media.pop().unwrap();
    let linked = snapshot(&store.side.dir);
    let unlinked = snapshot(&store.side.dir);

    // Rebuild only the acceptance suffix in the other snapshot, as an older writer would:
    // the same receipt and media, but no private upload list.
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(unlinked.0.join(path))
        .unwrap();
    file.set_len(end).unwrap();
    drop(file);
    let mut writer = Session::load(
        broca_session_store::backend::LocalBackend::new(
            StorageClass::Ordinary.store_root(&unlinked.0),
        ),
        SessionAddr(broca_core::session_addr(key)),
        &crate::store_open::triple(key),
        &broca_session_store::keys::DeploymentKey::new(1, &[7; 32]).creating(cipher),
    )
    .await
    .unwrap();
    writer
        .append_input_media(
            &suffix,
            vec![NewInputMedia {
                record: 0,
                message: pointer.message,
                block: pointer.block,
                part: pointer.part,
                bytes: upload.bytes.clone(),
            }],
            true,
        )
        .await
        .unwrap();
    writer.close().await.unwrap();

    let mut outputs = Vec::new();
    for (linked, snapshot) in [(true, linked), (false, unlinked)] {
        let sent = Sent::default();
        let registry = registry(&snapshot.0, None, three_texts(), None, &sent, None, cipher).await;
        registry.recover_store_crash_orphans().await.unwrap();
        broca_test_support::wait_until("the queued attachment finishes on reopen", || async {
            let status = registry
                .run_status_reply(key, RunId("queued".into()))
                .await
                .unwrap();
            (json!(&status)["state"] == "completed")
                .then_some(())
                .ok_or_else(|| format!("{status:?}"))
        })
        .await;
        let status = json!(registry
            .run_status_reply(key, RunId("queued".into()))
            .await
            .unwrap());
        assert!(status["usage"].is_object());
        let read = registry
            .read(crate::serve::SessionReadRequest::new(
                key.clone(),
                None,
                None,
            ))
            .await
            .unwrap();
        let mut exported = super::super::super::exported(&registry, key).await.unwrap();
        for row in &mut exported {
            row.entry.mid.clear();
            row.entry.written_at = u64::from(row.entry.written_at != 0);
            row.entry.completed_at = row.entry.completed_at.map(|_| 1);
            for field in ["written_at", "created_at", "completed_at"] {
                if let Some(time) = row.facts.get_mut(field) {
                    *time = json!(!time.is_null());
                }
            }
        }
        let body = sent.lock().unwrap().clone();
        assert_eq!(body.len(), 1);
        assert!(String::from_utf8_lossy(body[0].as_ref().unwrap()).contains(&base64(&upload.bytes)));
        let runtime = registry.store_runtime().unwrap();
        let view = runtime.current_view(key).await.unwrap().unwrap();
        let rows = view.records_from(1).await.unwrap();
        assert_eq!(receipts(&rows).len(), usize::from(linked));
        assert!(rows.iter().any(|(_, row)| matches!(row, Record::RunStart(start)
            if start.run_id == "queued" && start.request_identity_digest.as_deref() == Some(identity.as_str()))));
        outputs.push((
            status,
            super::super::super::comparable_read(&read),
            exported,
            body,
        ));
        assert!(registry.stop_and_seal().await);
    }
    assert_eq!(outputs[0], outputs[1]);
}
