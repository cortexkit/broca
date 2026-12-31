use crate::store_actor::tests::bind;
use broca_session_loop::{
    answer_evidence::{Query, Row},
    shared::{ActorWriter, Request},
    writer::RidingRefresh,
    Writer,
};
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::DeploymentKey,
    record::{Record, RefreshApplied, SessionRefresh},
    session::Session,
    synthetic::Shape,
};

mod payer_lane;

#[tokio::test]
async fn answer_check_actor_serves_stop_between_pages_of_the_recovered_decision() {
    use crate::actor::{CancelOutcome, LineageCmd, SendOutcome};
    use crate::executor::StoreRunMode;
    use crate::store_actor::tests;
    use broca_protocol::{RunFinishReason, RunId};
    use broca_records::record::RunCancelAt;
    use broca_session_loop::parts::{MemoryParts, SharedParts};
    use broca_session_store::record::Event;
    use std::sync::Arc;
    use tokio::sync::oneshot;
    use tokio_util::sync::CancellationToken;

    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let mut parts = SharedParts::new(Box::new(MemoryParts::default()));
        let (commands, served, _) = tests::actor_with(
            tests::executor(vec![tests::text_step("m1", "work note")], None),
            parts.clone(),
        )
        .await;
        assert!(matches!(
            tests::send(&commands, "r1", "question").await,
            SendOutcome::Active { .. }
        ));
        tests::idle(&commands).await;
        drop(commands);
        let source = served.await.unwrap();
        let mut records: Vec<_> = source
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .map(|(_, record)| record)
            .collect();
        let end = records
            .iter()
            .position(|record| matches!(record, Record::RunEnd(_)))
            .unwrap();
        records.truncate(end);
        let start = records
            .iter_mut()
            .find_map(|record| match record {
                Record::RunStart(start) => Some(start),
                _ => None,
            })
            .unwrap();
        // The shipping admission rejects the rule. Install it only in the stored fixture to
        // exercise the dormant recovery path through the real actor.
        let manifest = tests::plan_manifest(
            "paging-test",
            serde_json::json!({
                "answer_check": {"tool": "read", "text": "Answer through read."},
            }),
        );
        let rest = broca_session_loop::run::manifest_parts(&manifest, &mut parts, &mut start.setup)
            .unwrap();
        start.run_choices.as_mut().unwrap()["manifest"] = rest.unwrap();
        records.extend(std::iter::repeat_n(
            Record::Event(Event {
                name: "padding".into(),
                run_id: None,
                body: None,
            }),
            256,
        ));

        let mut store = Session::create(
            MemoryBackend::default(),
            SessionAddr(tests::ADDR.into()),
            tests::triple(),
            &tests::deployment(),
            false,
        )
        .await
        .unwrap();
        store.append(&records, true).await.unwrap();
        assert!(store.seal(None, 1_000).await.unwrap().ledger_records >= 256);
        let mut actor = super::super::StoreActor::new(
            bind(),
            store,
            Arc::new(tests::executor(Vec::new(), None)),
            Box::new(parts),
        );
        let run = actor.session.operations().run.as_ref().unwrap();
        let start = actor.recovery_start(run).unwrap();
        actor
            .start_run_under(
                start,
                None,
                None,
                StoreRunMode::Resume,
                CancellationToken::new(),
            )
            .await;

        let mut page = None;
        let second = loop {
            let request = actor
                .run
                .as_mut()
                .unwrap()
                .link
                .next()
                .await
                .expect("the decision reads its records");
            if let Request::AnswerEvidence {
                query: Query::Page { first, last },
                ..
            } = &request
            {
                assert_eq!(last - first + 1, 128);
                if let Some(first_page) = page {
                    assert_eq!(*first, first_page + 128);
                    break request;
                }
                page = Some(*first);
            }
            actor.serve_request(request).await;
        };
        let (reply, result) = oneshot::channel();
        assert!(
            !actor
                .handle(LineageCmd::Cancel {
                    run_id: RunId("r1".into()),
                    at: RunCancelAt::Now,
                    reply
                })
                .await
        );
        assert_eq!(result.await.unwrap(), CancelOutcome::Ack);
        actor.serve_request(second).await;
        while let Some(request) = actor.run.as_mut().unwrap().link.next().await {
            actor.serve_request(request).await;
        }
        let done = (&mut actor.run.as_mut().unwrap().done).await;
        actor.finish_run(done).await;
        assert_eq!(
            actor.session.operations().run.as_ref().unwrap().finished,
            Some(RunFinishReason::Cancelled)
        );
        assert_eq!(
            actor
                .session
                .operations()
                .run
                .as_ref()
                .unwrap()
                .answer_check_step,
            None
        );
    })
    .await
    .expect("the actor serves Stop while the second evidence page is held");
}

#[tokio::test]
async fn answer_check_actor_reads_one_page_at_a_time_before_and_after_sealing() {
    let key = bind();
    let triple = SessionTriple {
        project_root: key.project_root.to_string_lossy().into_owned(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    let mut store = Session::create(
        MemoryBackend::default(),
        SessionAddr("0123456789abcdef".into()),
        triple,
        &DeploymentKey::new(1, &[7; 32]),
        true,
    )
    .await
    .unwrap();
    broca_session_store::synthetic::write(
        &mut store,
        &Shape {
            runs: 1,
            assistant_text_bytes: 10,
            tool_result_bytes: 10,
            ..Shape::production(100)
        },
    )
    .await
    .unwrap();
    let records = store.open_log_records().await.unwrap();
    let first = records
        .iter()
        .find(|(_, record)| matches!(record, Record::RunStart(_)))
        .unwrap()
        .0;
    let last = records.last().unwrap().0;
    assert!(last - first > 256);
    let mut actor = super::super::StoreActor::new(
        key,
        store,
        std::sync::Arc::new(crate::store_actor::tests::executor(Vec::new(), None)),
        Box::new(broca_session_loop::parts::MemoryParts::default()),
    );
    for sealed in [false, true] {
        if sealed {
            let sealed = actor.session.seal(None, 1_000).await.unwrap();
            assert!(sealed.ledger_records >= 256);
        }
        let (writer, mut link) = ActorWriter::new(&actor.session, None);
        for from in [first, first + 128] {
            let through = from + 127;
            let read = writer.answer_evidence(Query::Page {
                first: from,
                last: through,
            });
            let serve = async {
                let request = link.next().await.unwrap();
                actor.serve_request(request).await;
            };
            let (page, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
                tokio::join!(read, serve)
            })
            .await
            .unwrap();
            let Row::Records(page) = page.unwrap() else {
                panic!("expected a page")
            };
            assert_eq!(
                page,
                records
                    .iter()
                    .filter(|(seq, _)| (from..=through).contains(seq))
                    .cloned()
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[tokio::test]
async fn restart_cache_witness_does_not_read_the_log() {
    use broca_session_store::synthetic;
    let key = bind();
    let triple = SessionTriple {
        project_root: key.project_root.to_string_lossy().into_owned(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let mut store = Session::create(backend, addr.clone(), triple.clone(), &deployment, true)
        .await
        .unwrap();
    synthetic::write(&mut store, &Shape::production(12))
        .await
        .unwrap();
    let last = store.attempt_position().last_cut.unwrap();
    drop(store);
    let store = Session::load(backend, addr, &triple, &deployment)
        .await
        .unwrap();
    let reads_before = backend.log_reads();
    let root = broca_test_support::scratch_root().join("restart-cache-witness");
    let actor = super::super::StoreActor::new(
        key,
        store,
        std::sync::Arc::new(crate::store_actor::tests::executor(Vec::new(), None)),
        Box::new(broca_session_loop::parts::MemoryParts::default()),
    )
    .with_restart_cache(
        &root,
        std::sync::Arc::new(crate::store_actor::restart_shapes::RestartShapes::new(
            &root,
        )),
    );
    let (writer, _link) = ActorWriter::new(&actor.session, None);
    let source = writer
        .with_cache_evidence(actor.cache_evidence.clone())
        .cache_evidence_source()
        .unwrap();
    assert!(!source.file.exists(), "a crash left no cache file");
    assert_eq!(source.position.lock().unwrap().last_cut, Some(last));
    assert_eq!(
        backend.log_reads(),
        reads_before,
        "the cut is supplied without a log read"
    );
}

#[tokio::test]
async fn restart_cache_evidence_stays_on_the_physical_session() {
    use broca_session_store::codec::hex;
    use std::sync::Arc;

    let key = bind();
    let triple = crate::store_open::triple(&key);
    let addr = SessionAddr("0123456789abcdef".into());
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let backend = MemoryBackend::default();
    let mut store = Session::create(&backend, addr.clone(), triple.clone(), &deployment, true)
        .await
        .unwrap();
    broca_session_store::synthetic::write(&mut store, &Shape::production(12))
        .await
        .unwrap();
    let physical = hex(&store.head().incarnation.0);
    let lineage = hex(&store.head().session_id.0);
    store.close().await.unwrap();

    let root = broca_test_support::scratch_root().join("restart-cache-physical-session");
    let source_for = |store| {
        super::super::StoreActor::new(
            key.clone(),
            store,
            Arc::new(crate::store_actor::tests::executor(Vec::new(), None)),
            Box::new(broca_session_loop::parts::MemoryParts::default()),
        )
        .with_restart_cache(
            &root,
            Arc::new(crate::store_actor::restart_shapes::RestartShapes::new(
                &root,
            )),
        )
        .cache_evidence
        .unwrap()
    };
    let before = source_for(
        Session::load(backend.snapshot(), addr.clone(), &triple, &deployment)
            .await
            .unwrap(),
    );
    let served =
        crate::store_actor::history_identity_tests::mark_head(&backend, &addr, &deployment).await;
    let store = Session::load(backend, addr, &triple, &deployment)
        .await
        .unwrap();
    assert_eq!(hex(&store.head().served_incarnation().0), served);
    assert_ne!(served, physical);

    let after = source_for(store);
    for source in [&before, &after] {
        assert_eq!(source.incarnation, physical);
        assert_eq!(source.lineage, lineage);
    }
    assert_eq!(after.file, before.file);
    assert!(after
        .position
        .lock()
        .unwrap()
        .eq(&before.position.lock().unwrap()));
}

#[tokio::test]
async fn a_newer_ineligible_refresh_prevents_the_earlier_refresh_from_committing() {
    stale_refresh_cannot_commit(false).await;
}

#[tokio::test]
async fn a_policy_change_invalidates_a_preview_under_on_next_view() {
    stale_refresh_cannot_commit(true).await;
}

async fn stale_refresh_cannot_commit(change_policy: bool) {
    let key = bind();
    let triple = SessionTriple {
        project_root: key.project_root.to_string_lossy().into_owned(),
        harness: key.harness.clone(),
        session: key.session.clone(),
    };
    let addr = SessionAddr("0123456789abcdef".into());
    let deployment = DeploymentKey::new(1, &[7; 32]);
    let create = || {
        Session::create(
            MemoryBackend::default(),
            addr.clone(),
            triple.clone(),
            &deployment,
            true,
        )
    };
    let mut source = create().await.unwrap();
    broca_session_store::synthetic::write(
        &mut source,
        &Shape {
            runs: 1,
            ..Shape::production(12)
        },
    )
    .await
    .unwrap();
    let mut records: Vec<_> = source
        .open_log_records()
        .await
        .unwrap()
        .into_iter()
        .map(|(_, record)| record)
        .collect();
    let boundary = records
        .iter()
        .position(|record| matches!(record, Record::StepStart(start) if start.step_id == 2))
        .unwrap();
    records.truncate(boundary + 1);
    let step = records.pop().unwrap();
    let Record::StepStart(start) = &step else {
        unreachable!()
    };
    for record in &mut records {
        if let Record::RunStart(start) = record {
            start.run_choices = Some(serde_json::json!({"config":{"mid_run_apply":true}}));
        }
    }
    let accept = |generation, policy: &str| {
        Record::SessionRefresh(SessionRefresh {
            generation,
            policy: policy.into(),
            run_in_progress: true,
            applies_from_next_run: false,
            setup: Vec::new(),
            manifest: None,
            selection: None,
            refetch: Vec::new(),
            system_note: None,
            accepted_at_ms: None,
            model_timing: None,
        })
    };
    let policy = if change_policy {
        broca_protocol::session_change::ON_NEXT_VIEW
    } else {
        broca_core::plan_notes::NOTES_UNTIL_REBUILD
    };
    records.push(accept(1, policy));
    let mut session = create().await.unwrap();
    session.append(&records, true).await.unwrap();
    let (mut writer, mut link) = ActorWriter::new(&session, None);
    assert!(broca_session_loop::run::tests_mid_run_refresh(
        writer.operations(),
        2
    ));
    let refresh = RidingRefresh {
        run_id: start.run_id.clone(),
        policy: policy.into(),
        applied: RefreshApplied {
            generation: 1,
            applied_by: "fold".into(),
            manifest_digest: "next".into(),
            composition_digest: None,
            absent_items: Vec::new(),
            reason: None,
            at_step: Some(2),
            removals: Vec::new(),
        },
    };
    let run = tokio::spawn(async move { writer.commit_riding_refresh(refresh).await });
    let request = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, link.next())
        .await
        .unwrap()
        .unwrap();
    let change = if change_policy {
        Record::RefreshPolicy(broca_session_store::record::RefreshPolicy {
            generation: 1,
            policy: broca_core::plan_notes::NOTES_UNTIL_REBUILD.into(),
            send_id: "wait-for-rebuild".into(),
        })
    } else {
        accept(2, "on_prefix_rebuild")
    };
    session.append(&[change], true).await.unwrap();
    let operations = &session.operations;
    assert_eq!(
        broca_session_loop::run::tests_mid_run_refresh(operations, 2),
        change_policy
    );
    assert_eq!(
        operations
            .plan
            .as_ref()
            .unwrap()
            .pending
            .as_ref()
            .unwrap()
            .generation,
        if change_policy { 1 } else { 2 }
    );
    link.serve(&mut session, request).await;
    let decision = run.await.unwrap();
    assert!(
        matches!(decision, Ok(None)),
        "a stale preview must not commit or fail the next model step"
    );
}
