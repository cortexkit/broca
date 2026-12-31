use broca_session_store::synthetic::{Runs, Shape};

use super::super::{prepare_return, read_staged_return, LocalBackend, Session, AT};
use super::*;

async fn unfinished(rig: &Rig, key: &DeploymentKey) -> Chat {
    let chat = Chat::create(&rig.live(), "before-restore", key, &[]).await;
    let mut writer = Session::load(
        LocalBackend::new(rig.live()),
        chat.addr.clone(),
        &chat.triple,
        key,
    )
    .await
    .unwrap();
    let mut runs = Runs::new(&Shape::production(6), 0);
    let mut start = runs.start("earlier");
    let [Record::RunStart(example), _, queued] = turn(vec![]) else {
        unreachable!()
    };
    let Record::RunStart(record) = &mut start[0][0] else {
        unreachable!()
    };
    record.setup.clear();
    record.run_choices = example.run_choices;
    for batch in start {
        writer.append(&batch, true).await.unwrap();
    }
    let [step, dispatch, answers]: [Vec<Record>; 3] =
        runs.tool_step("earlier", 1, 2).try_into().unwrap();
    writer.append(&step, true).await.unwrap();
    writer.append(&dispatch, true).await.unwrap();
    // Both calls left the runner, but only the first saved a reply.
    writer.append(&answers[..2], true).await.unwrap();
    writer.append(&[queued], true).await.unwrap();
    writer.close().await.unwrap();
    chat
}

#[tokio::test]
async fn prepare_return_closes_unfinished_work_without_rerunning_it() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let rig = Rig::new(true);
        let key = deployment(cipher);
        let chat = unfinished(&rig, &key).await;
        // Closing the unfinished run must not change the recorded input or outcome of a run
        // that already completed in another chat.
        let completed = super::super::super::delivered("completed");
        let finished_chat = Chat::create(&rig.live(), "finished", &key, &completed).await;
        let original = snapshot(&rig.live());
        restore(&rig, &key).await;
        stage_rig(&rig).await;
        retire_service(&rig, false);

        let lock = acquire(&rig.state).unwrap();
        let staged = read_staged_return(&lock).unwrap().unwrap();
        let source = staged.original().unwrap().0;
        let before = chat.view(source, &key).await;
        assert_eq!(before.operations.queue.len(), 1);
        assert!(before.operations.run.as_ref().unwrap().finished.is_none());
        let prior = before.open_log_records().await.unwrap();
        assert_eq!(
            prior
                .iter()
                .filter(|(_, r)| matches!(r, Record::ToolIntent(_)))
                .count(),
            2
        );
        assert_eq!(
            prior
                .iter()
                .filter(|(_, r)| matches!(r, Record::ToolReply(_)))
                .count(),
            1
        );
        drop(before);
        let sources = snapshot(&rig.state);

        let result = prepare_return(&lock, AT + 1, |_| ready(Ok(settled(&key))), |_| Ok(()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.prepared().unwrap().chats.len(), 2);
        let candidate = result.working_path().unwrap();
        let after = chat.view(candidate, &key).await;
        assert!(after.operations.queue.is_empty() && after.operations.billing_owed.is_empty());
        assert!(after.operations.run.as_ref().unwrap().finished.is_some());
        assert!(after.conversation.open_tool_turn().is_none());
        let records = after.open_log_records().await.unwrap();
        assert_eq!(&records[..prior.len()], prior);
        check_close_out(&records[prior.len()..]);
        drop(after);

        let finished = finished_chat.view(candidate, &key).await;
        let finished_records = finished.open_log_records().await.unwrap();
        let finished_records: Vec<_> = finished_records
            .iter()
            .filter_map(|(_, r)| {
                matches!(
                    r,
                    Record::Input(_) | Record::RunStart(_) | Record::RunEnd(_)
                )
                .then_some(r)
            })
            .collect();
        assert_eq!(finished_records, completed.iter().collect::<Vec<_>>());
        drop(finished);
        result.recheck().unwrap();
        drop(result);
        assert!(attempts(&rig).is_empty());
        assert_eq!(snapshot(source), original);
        assert_eq!(snapshot(&rig.state), sources);
    }
}

fn check_close_out(tail: &[(u64, Record)]) {
    assert!(!tail.iter().any(|(_, r)| matches!(
        r,
        Record::ToolIntent(_)
            | Record::Attempt(_)
            | Record::RunStart(_)
            | Record::Delivery(_)
            | Record::Resumed(_)
    )));
    let replies: Vec<_> = tail
        .iter()
        .filter_map(|(_, r)| match r {
            Record::ToolReply(reply) => Some(&reply.result),
            _ => None,
        })
        .collect();
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0].tool_call_id.0, "call-earlier-1-1");
    assert!(
        replies[0].is_error
            && replies[0]
                .output
                .model_text()
                .starts_with("outcome_unknown:")
    );
    assert_eq!(
        tail.iter()
            .filter(|(_, r)| matches!(r, Record::SendEnded(r) if r.submission_id == "do-not-run"))
            .count(),
        1
    );
    assert_eq!(
        tail.iter()
            .filter(
                |(_, r)| matches!(r, Record::RunEnd(r) if r.reason == RunFinishReason::Interrupted)
            )
            .count(),
        1
    );
}
