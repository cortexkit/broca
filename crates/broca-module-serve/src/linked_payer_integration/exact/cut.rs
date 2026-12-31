use super::*;
use broca_records::session_storage::StorageClass;
use broca_session_store::backend::{before_next_log_sync_for_test, LocalBackend, SessionAddr};
use broca_session_store::keys::DeploymentKey;
use broca_session_store::session::Session;
use std::io;
use std::path::Path;

fn copy_store(from: &Path, to: &Path) -> io::Result<()> {
    std::fs::create_dir(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        let copy = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_store(&entry.path(), &copy)?;
        } else if entry.file_type()?.is_file() {
            std::fs::copy(entry.path(), copy)?;
        }
    }
    Ok(())
}

fn cut_before_pause(store: PathBuf, address: &SessionAddr, cut: PathBuf) {
    let logs = store.join("logs").join(&address.0);
    before_next_log_sync_for_test(store.clone(), move || {
        // The question has been written, but not yet made durable. Take its end offset;
        // copy at the next barrier, after the question sync and before the pause sync.
        let mut files = std::fs::read_dir(&logs)?;
        let question_log = files.next().expect("there is one active WAL")?.path();
        assert!(files.next().is_none(), "the short run writes one WAL");
        let question_end = std::fs::metadata(&question_log)?.len();
        before_next_log_sync_for_test(store.clone(), move || {
            copy_store(&store, &cut)?;
            let copied_log = cut.join(question_log.strip_prefix(&store).unwrap());
            std::fs::OpenOptions::new()
                .write(true)
                .open(copied_log)?
                .set_len(question_end)
        });
        Ok(())
    });
}

#[tokio::test]
async fn linked_answered_question_cut_before_pause_can_resume_or_stop() {
    if !run_catalog_drift_child("linked_payer_integration::exact::cut::linked_answered_question_cut_before_pause_can_resume_or_stop")
        || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        for stop in [false, true] {
            let fixture = PaidRun::new("linked-cut-before-limit", cipher, vec![]).await;
            let mut arrived = fixture.budget.hold_next_extension();
            fixture.budget.refuse_steps.store(true, Ordering::SeqCst);
            let (mut serve, _) = fixture.open().await;
            let key = serve.session.clone();
            let addr = SessionAddr(broca_core::session_addr(&key));
            let run = PaidRun::send(&mut serve).await;
            let reply = drive_until(&mut serve, &run, "the extension refusal is ready", || {
                arrived.try_recv().map_err(|error| error.to_string())
            })
            .await;
            let store = StorageClass::Ordinary.store_root(&fixture.root);
            let cut = fixture.root.join("cut-before-pause");
            cut_before_pause(store.clone(), &addr, cut.clone());
            reply.send(()).unwrap();
            let saved = pause(&mut serve, &run, broca_protocol::PauseReason::SpendLimit).await;
            serve.close().await;

            // Read the copied prefix with the unchanged store reader, independently of
            // the linked runner's recovery code. A newer pause or end must not be in it.
            let backend = LocalBackend::for_state_root(&cut, &fixture.root);
            let view = Session::view(
                backend,
                addr,
                &broca_module::store_open::triple(&key),
                &DeploymentKey::new(1, &[7; 32]).creating(cipher),
            )
            .await
            .unwrap();
            assert!(matches!(view.open_log_records().await.unwrap().last(),
                Some((_, Record::StepSpendQuestion(question))) if question.as_ref() == &saved));
            drop(view);
            std::fs::rename(&store, fixture.root.join("after-pause")).unwrap();
            std::fs::rename(&cut, &store).unwrap();

            fixture.budget.refuse_steps.store(false, Ordering::SeqCst);
            let mut answer = (!stop).then(|| fixture.budget.hold_next_extension());
            let (mut serve, _) = fixture.open_with_recovery(!stop).await;
            if let Some(answer) = &mut answer {
                let reply = drive_until(
                    &mut serve,
                    &run,
                    "the saved extension is waiting for its answer",
                    || answer.try_recv().map_err(|error| error.to_string()),
                )
                .await;
                let paid = fixture.budget.verdicts();
                assert_eq!(
                    paid.len(),
                    4,
                    "the restart looks up the hold then repeats its extension"
                );
                assert_eq!(paid[3].request_id, saved.wire_request_id());
                assert_eq!(json!(paid[1]), json!(paid[3]));
                assert_eq!(
                    fixture.model_calls(),
                    1,
                    "the restarted step cannot send before the answer"
                );
                reply.send(()).unwrap();
            } else {
                let cancel = tier_reply(&serve.call("run.cancel", json!({"run_id": run})).await);
                assert!(cancel["error"].is_null(), "{cancel}");
            }
            let result = tier_reply(&ended(&mut serve, &run).await);
            if stop {
                assert_eq!(result["result"]["state"], "cancelled", "{result}");
                assert_eq!(
                    fixture.budget.verdicts().len(),
                    2,
                    "Stop does not look up or extend the hold"
                );
                assert_eq!(fixture.model_calls(), 1);
            } else {
                assert_eq!(result["result"]["state"], "completed", "{result}");
                assert_eq!(fixture.model_calls(), 2);
            }
            fixture
                .release(&run, saved.terms().hold_id().unwrap())
                .await;
            serve.close().await;
            fixture.budget.finish().await;
        }
    }
}

/// The process dies while the model's first answer is under way. The turn goes on under its id: the
/// payer is checked again, the same reservation is asked about, and the step is sent once more.
#[tokio::test]
async fn linked_run_cut_during_an_answer_goes_on_with_its_reservation() {
    if !run_catalog_drift_child("linked_payer_integration::exact::cut::linked_run_cut_during_an_answer_goes_on_with_its_reservation")
        || !broca_module::billing_owner::bills_linked_chats() {
        return;
    }
    let _catalog = install_queued_ultrafast_catalog();
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let answer = Arc::new(tokio::sync::Notify::new());
        let fixture =
            PaidRun::holding("linked-cut-in-answer", cipher, vec![], Some(answer.clone())).await;
        let (mut serve, _) = fixture.open().await;
        let run = PaidRun::send(&mut serve).await;
        drive_until(&mut serve, &run, "the first request is sent", || {
            let sent = fixture.model_calls();
            (sent == 1).then_some(()).ok_or(format!("{sent} requests"))
        })
        .await;
        assert_eq!(fixture.budget.verdicts().len(), 1);
        let asked = fixture.service.seen.load(Ordering::SeqCst);

        // The turn waits for the model, so the chat's files stand still.
        let store = StorageClass::Ordinary.store_root(&fixture.root);
        let cut = fixture.root.join("cut-in-answer");
        copy_store(&store, &cut).unwrap();
        serve.close().await;
        answer.notify_one();
        std::fs::rename(&store, fixture.root.join("after-close")).unwrap();
        std::fs::rename(&cut, &store).unwrap();
        assert!(fixture.budget.releases().is_empty());

        let (mut serve, _) = fixture.open().await;
        let (opened, failed) = serve
            .registry
            .open_registered_sessions(vec![serve.session.clone()], 1)
            .await;
        assert!(failed.is_empty(), "{failed:?}");
        assert_eq!(opened, 1);
        let result = tier_reply(&ended(&mut serve, &run).await);
        assert_eq!(result["result"]["state"], "completed", "{result}");
        assert_eq!(fixture.model_calls(), 2);
        assert!(
            fixture.service.seen.load(Ordering::SeqCst) > asked,
            "the payer is checked again before the step is sent again"
        );
        let paid = fixture.budget.verdicts();
        for request in &paid {
            assert_paid_to_parent(request);
            assert!(
                request.hold_id.is_some() || request.request_id == paid[0].request_id,
                "a second reservation for one step: {paid:?}"
            );
        }
        broca_test_support::wait_until("the turn returns its one hold", || async {
            let releases = fixture.budget.releases();
            match releases.as_slice() {
                [release] if release.ended_run_id.as_deref() == Some(run.as_str()) => Ok(()),
                other => Err(format!("{other:?}")),
            }
        })
        .await;
        serve.close().await;
        fixture.budget.finish().await;
    }
}
