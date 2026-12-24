// A run paused for a sign-in whose model list may no longer be used, on the signed-out rig.

use broca_module_serve::catalog_trust::TestTrust;
use fusiform_protocol::{CatalogTrust, CatalogTrustFormat, CatalogTrustState};

/// The record names a list other than the run's, whose settings came from one without an id.
fn list_record(state: CatalogTrustState, since_ms: i64) -> CatalogTrust {
    CatalogTrust {
        format: CatalogTrustFormat::V1,
        state,
        id: "b5c5d3e41310b47d2bf2e7e3663c8c4f".into(),
        since_ms,
        key_list_seq: 0,
        reason: String::new(),
    }
}

/// How often the vault served the run's credential.
fn credential_reads(rig: &SignedOutRig) -> usize {
    let requests = rig.daemon.requests();
    let reads = methods(&requests).into_iter();
    reads
        .filter(|method| *method == "credential.get_scoped")
        .count()
}

/// The runner looks for the sign-in by itself when it opens the session, and leaves the run
/// paused whatever became of its list. Its sender's retry then ends it, before routing or the
/// vault is asked, and before the resume writes anything. It does so whether the sign-in is back
/// or not. The send still belongs to that run, so the next retry gets its end.
#[tokio::test]
async fn a_retry_after_a_sign_in_pause_ends_a_run_whose_list_may_not_be_used() {
    for (list, cause) in [
        (list_record(CatalogTrustState::Withdrawn, 5), None),
        (
            list_record(CatalogTrustState::Verified, 5),
            Some("model_list_replaced"),
        ),
    ] {
        for back in [false, true] {
            let label = format!("sign-in-list-{}-{back}", cause.is_some());
            let (mut rig, backend) = parked_sign_in(&label, false).await;
            let state = rig.root.join("trust");
            broca_owner_only::create_dir(&state).unwrap();
            let trust = TestTrust::open(&state, list.clone());
            Arc::get_mut(&mut rig.executor).unwrap().catalog_trust = Some(trust.reader.clone());

            let session = recover_sign_in(&rig, backend, missing_sign_in_refusal()).await;
            assert_keeps_sign_in_pause(&session);
            let paused = records(&session).await.len();
            drop(session);

            if back {
                rig.script_a(vec![token(A, false)]);
            }
            // A second look on opening finds the sign-in and still leaves the run to its sender.
            let replies = &rig.routing.replies;
            replies.lock().unwrap().push_back(missing_sign_in_refusal());
            let (commands, task) = rig.actor(rig.reopen(backend).await);
            actor_idle(&commands).await;
            let asked = rig.routing.questions().len();
            let reads = credential_reads(&rig);
            let sent = rig.sent.lock().unwrap().len();
            let retry = send_signed_out(&commands).await;
            assert!(
                matches!(retry, broca_module::actor::SendOutcome::Active { .. }),
                "{retry:?}"
            );
            actor_idle(&commands).await;
            assert_eq!(rig.routing.questions().len(), asked, "{label}");
            assert_eq!(credential_reads(&rig), reads, "{label}");
            let replay = send_signed_out(&commands).await;
            assert!(
                matches!(&replay, broca_module::actor::SendOutcome::Finished { run_id, .. }
                    if run_id.0 == "signed-out-run"),
                "{replay:?}"
            );
            drop(commands);

            let session = task.await.unwrap();
            let mut log = records(&session).await.split_off(paused);
            // Written by every opening of the session, before any resume.
            log.retain(|(_, record)| !matches!(record, Record::WriterOpened(_)));
            let [(_, Record::RunEnd(end))] = &log[..] else {
                panic!("{label}: only the run's end is written: {log:?}");
            };
            assert_eq!(end.reason, RunFinishReason::Error);
            let error = end.error.as_ref().unwrap().parse();
            assert_eq!(error["provider_code"], "catalog_withdrawn", "{error}");
            assert_eq!(error["cause"].as_str(), cause, "{error}");
            assert_eq!(rig.sent.lock().unwrap().len(), sent, "{label}");
        }
    }
}

/// Under a list that may still be used, the retry resumes the run as before.
#[tokio::test]
async fn a_retry_after_a_sign_in_resumes_a_run_whose_list_is_current() {
    let (mut rig, backend) = parked_sign_in("sign-in-list-current", false).await;
    let state = rig.root.join("trust");
    broca_owner_only::create_dir(&state).unwrap();
    let trust = TestTrust::open(&state, list_record(CatalogTrustState::Verified, 0));
    Arc::get_mut(&mut rig.executor).unwrap().catalog_trust = Some(trust.reader.clone());
    rig.script_a(vec![token(A, false)]);
    rig.status_a.store(200, Ordering::SeqCst);
    rig.sent.lock().unwrap().clear();
    let (commands, task) = rig.actor(rig.reopen(backend).await);
    actor_idle(&commands).await;
    send_signed_out(&commands).await;
    actor_idle(&commands).await;
    drop(commands);
    let session = task.await.unwrap();
    let run = session.operations().run.as_ref().unwrap();
    assert_eq!(run.finished, Some(RunFinishReason::Completed));
    assert_eq!(*rig.sent.lock().unwrap(), [A]);
}

/// The run's list is withdrawn while routing is asked for another account. The answer offers one,
/// and the run ends without taking it.
#[tokio::test]
async fn a_list_withdrawn_while_routing_is_asked_ends_the_run_on_its_own_account() {
    for withdrawn in [false, true] {
        let label = format!("sign-in-list-offer-{withdrawn}");
        let (mut rig, backend) = parked_sign_in(&label, false).await;
        let state = rig.root.join("trust");
        broca_owner_only::create_dir(&state).unwrap();
        let trust = Arc::new(TestTrust::open(
            &state,
            list_record(CatalogTrustState::Verified, 0),
        ));
        Arc::get_mut(&mut rig.executor).unwrap().catalog_trust = Some(trust.reader.clone());
        if withdrawn {
            let trust = trust.clone();
            let withdraw = move || {
                trust.answer(Some(list_record(CatalogTrustState::Withdrawn, 5)));
                trust.expire_permission();
            };
            *rig.routing.before_continue.lock().unwrap() = Some(Box::new(withdraw));
        }
        rig.sent.lock().unwrap().clear();
        let session = recover_sign_in(&rig, backend, offer()).await;
        let run = session.operations().run.as_ref().unwrap();
        let log = records(&session).await;
        let moved = log
            .iter()
            .any(|(_, record)| matches!(record, Record::AuthRefrozen(_)));
        assert_eq!(moved, !withdrawn);
        if withdrawn {
            assert_eq!(run.finished, Some(RunFinishReason::Error));
            let error = run.end_error.as_ref().unwrap();
            assert_eq!(error["provider_code"], "catalog_withdrawn", "{error}");
            assert_eq!(error["cause"], Value::Null, "{error}");
            assert!(rig.sent.lock().unwrap().is_empty());
        } else {
            assert_eq!(run.finished, Some(RunFinishReason::Completed));
            assert_eq!(*rig.sent.lock().unwrap(), [B]);
        }
    }
}
