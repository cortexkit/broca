use super::*;
use broca_records::floor::REPLACED_HISTORY_FEATURE;
use broca_session_store::{backend::SessionBackend, codec::Id128, head};

#[tokio::test]
async fn two_replacements_of_the_same_backup_dispatch_distinct_calls() {
    in_each_cipher(|| async {
        let backup = MemoryBackend::default();
        let session = enrollment_session(&backup).await;
        let session_id = session.head().session_id;
        drop(session);
        let mut keys = Vec::new();
        for (marker, id) in [(41, "after-first-restore"), (42, "after-second-restore")] {
            let disk = backup.snapshot();
            let triple = enrollment_triple();
            let deployment = enrollment_key();
            let reopen = || Session::load(&disk, enrollment_addr(), &triple, &deployment);
            let mut session = reopen().await.unwrap();
            let mut parts = MemoryParts::default();
            broca_session_loop::settle_restored(&mut session, &parts, 23)
                .await
                .unwrap();
            session.close().await.unwrap();
            // Settlement leaves the physical history intact. The exchange then renews its
            // public identity before any writer opens the installed copy.
            let addr = enrollment_addr();
            let (bytes, version) = disk.read_head(&addr).await.unwrap().unwrap();
            let (mut installed, key) = head::open(&bytes, &deployment).unwrap();
            installed.history_identity = Some(Id128([marker; 16]));
            installed.history_version += 1;
            installed.features.push(REPLACED_HISTORY_FEATURE.into());
            installed.features.sort_unstable();
            disk.write_head(
                &addr,
                &head::seal(&installed, &key),
                Some(version),
                version + 1,
            )
            .await
            .unwrap();
            let mut session = reopen().await.unwrap();
            let quiet = CompactionSpy::new(&CompactionScript {
                context_limit: ENROLLED_LIMIT,
                rides: Vec::new(),
            });
            let turn = EnrollRun {
                id,
                input: vec![user(id)],
                manifest: None,
                limit: None,
                steps: vec![
                    answer(
                        "a1",
                        vec![call("c1", "read", json!({"path": id}))],
                        FinishReason::ToolCalls,
                    ),
                    text_step("a2", "done"),
                ],
            };
            let requests = enroll_run(&mut session, &mut parts, &quiet, &turn)
                .await
                .unwrap();
            assert_eq!(requests.len(), 2);
            let prefix = session.message_id_prefix();
            drop(session);
            let session = reopen().await.unwrap();
            assert_eq!(session.head().session_id, session_id);
            let recorded = session
                .open_log_records()
                .await
                .unwrap()
                .into_iter()
                .filter_map(|(seq, r)| {
                    if let Record::ToolIntent(i) = r {
                        assert_eq!(i.run_id, id);
                        Some((seq, i.call_key.unwrap()))
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            assert_eq!(recorded.len(), 1);
            let (seq, key) = &recorded[0];
            assert_eq!(
                key,
                &format!(
                    "{}:{prefix}.{seq}",
                    broca_session_store::codec::hex(&session_id.0)
                )
            );
            keys.extend(recorded);
        }
        assert_eq!(
            keys[0].0, keys[1].0,
            "both calls must occupy the same position"
        );
        assert_ne!(
            keys[0].1, keys[1].1,
            "a different command reused the prior call key"
        );
    })
    .await;
}
