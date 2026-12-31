use broca_session_store::session::Appended;

use super::*;

fn vault_reload() -> RunError {
    RunError::VaultReloadRefused("synthetic vault reload".into())
}

#[tokio::test]
async fn account_refusal_current_vault_deadline_ends_once_despite_a_late_answer() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-refusal-vault-deadline");
        let late_refusal = saved.then(|| transient("account_hold", None, None));
        let (inner, mut actor) = fixture
            .actor(
                vec![Some(vault_reload()), Some(vault_reload()), late_refusal],
                &["follower"],
                None,
                false,
            )
            .await;
        let replay = enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        if saved {
            actor.append_own(account_wait(FIRST)).await.unwrap();
        }
        enqueue(&mut actor, "sub-follower", false, None, false).await;
        actor.drain().await;
        if saved {
            attempt_at(&mut actor, &fixture, START).await;
        } else {
            actor.run_to_end().await;
        }
        let deadline = START + FIVE_MIN;
        assert_eq!(actor.vault_wait_deadline(), Some(deadline));
        attempt_at(&mut actor, &fixture, START + FIRST_RETRY).await;
        assert_eq!(actor.vault_wait_deadline(), Some(deadline));
        let records = actor.session.open_log_records().await.unwrap();
        assert_eq!(
            records
                .iter()
                .filter(|(_, r)| matches!(r, Record::SendWaiting(_)))
                .count(),
            1
        );

        fixture.time(START + FIRST_RETRY * 3);
        actor.wake_queued_send().await;
        assert!(actor.run.is_some());
        fixture.time(deadline);
        actor.vault_deadline_passed().await;
        assert!(!actor.is_queued(FIRST));
        actor.run_to_end().await;

        let (starts, ends) = started_and_ended(&actor.session).await;
        assert_eq!(starts, ["follower"]);
        assert_eq!(ends.len(), 1);
        assert_eq!(ends[0].submission_id, FIRST);
        let end = ends[0].ended.as_ref().unwrap();
        assert_eq!(end.at_ms, deadline);
        assert_eq!(end.reason, json!({"kind": "credential_vault_unavailable"}));
        assert_eq!(waits(&actor).await.len(), usize::from(saved));
        assert_eq!(replay.submissions.lock().unwrap().len(), 4);
        assert_no_wait(&mut actor);
    }
}

#[tokio::test]
async fn account_refusal_leaves_the_vault_for_a_non_vault_helper() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-refusal-vault-to-helper");
        let (inner, mut actor) = fixture
            .actor(
                vec![Some(RunError::CredentialsUnavailable)],
                &[],
                None,
                false,
            )
            .await;
        enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        if saved {
            actor.append_own(account_wait(FIRST)).await.unwrap();
        }
        actor
            .append_own(vault_wait(FIRST, START - 1))
            .await
            .unwrap();
        actor.drain().await;
        actor.run_to_end().await;
        let records = actor.session.open_log_records().await.unwrap();
        assert!(matches!(records.last(), Some((_, Record::SendWaiting(wait))) if !wait.waiting));
        assert_eq!(waits(&actor).await.len(), usize::from(saved));
        assert_eq!(actor.queued_send_deadline(), Some(START + FIRST_RETRY));
        assert_eq!(actor.vault_wait_deadline(), None);
        actor.session.close().await.unwrap();

        fixture.time(START + FIVE_MIN);
        let (_, reopened) = fixture.actor(vec![], &[], None, true).await;
        assert!(reopened.is_queued(FIRST));
        assert!(started_and_ended(&reopened.session).await.1.is_empty());
        assert_eq!(reopened.vault_wait_deadline(), None);
    }
}

#[tokio::test]
async fn account_refusal_stores_the_first_account_cause_after_leaving_the_vault() {
    let fixture = Fixture::new("account-refusal-vault-to-account");
    let (inner, mut actor) = fixture
        .actor(
            vec![Some(transient("account_hold", None, None))],
            &[],
            None,
            false,
        )
        .await;
    enable_replay(&mut actor, inner);
    enqueue(&mut actor, FIRST, true, None, false).await;
    actor
        .append_own(vault_wait(FIRST, START - 1))
        .await
        .unwrap();
    let before = actor.session.open_log_records().await.unwrap().len();
    actor.drain().await;
    actor.run_to_end().await;
    let records = actor.session.open_log_records().await.unwrap();
    assert!(matches!(
        &records[before..],
        [(_, Record::SendWaiting(vault)), (_, Record::AccountWait(account))]
            if !vault.waiting && account.reason == AccountWaitReason::RoutingHold
    ));
    assert_eq!(actor.vault_wait_deadline(), None);
    assert_eq!(actor.queued_send_deadline(), Some(START + FIRST_RETRY));
}

#[tokio::test]
async fn account_refusal_reopens_at_the_cut_after_leaving_the_vault() {
    for saved in [false, true] {
        let fixture = Fixture::new("account-refusal-vault-cut");
        let (inner, mut actor) = fixture
            .actor(
                vec![Some(selection(
                    "no_route",
                    ErrorClass::Transient,
                    json!({"reason": "concurrency_full"}),
                    Some(START),
                    None,
                ))],
                &[],
                None,
                false,
            )
            .await;
        enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        if saved {
            actor.append_own(account_wait(FIRST)).await.unwrap();
        }
        let first = START - 1;
        actor.append_own(vault_wait(FIRST, first)).await.unwrap();
        let backend = fixture.backend;
        actor.session.observe_appends(Box::new(move |appended| {
            if let Appended::Records {
                records: [Record::SendWaiting(wait)],
                durable: true,
                ..
            } = appended
            {
                assert!(!wait.waiting);
                backend.crash_after(Some(0));
            }
        }));
        actor.drain().await;
        actor.run_to_end().await;
        // A first account wait needs a second append. An identical one must not append at all.
        assert_eq!(actor.session.poisoned(), !saved);
        let records = actor.session.open_log_records().await.unwrap();
        assert!(matches!(records.last(), Some((_, Record::SendWaiting(wait))) if !wait.waiting));
        drop(actor);
        backend.crash_after(None);

        let mut now = START + FIVE_MIN + 1;
        fixture.time(now);
        let (inner, mut reopened) = fixture
            .actor(vec![Some(vault_reload()); 20], &[], None, true)
            .await;
        let replay = enable_replay(&mut reopened, inner);
        let pending = reopened.queued_opted_in(FIRST).unwrap();
        assert_eq!(pending.first_refused_ms, Some(first));
        assert_eq!(pending.account_wait.is_some(), saved);
        let saved_waits = waits(&reopened).await;
        reopened.drain().await;
        if saved {
            attempt_at(&mut reopened, &fixture, now).await;
        } else {
            assert!(reopened.run.is_some());
            reopened.run_to_end().await;
        }

        let delays = [2_000, 4_000, 8_000, 16_000, 32_000];
        let later: &[u64] = if saved {
            &[64_000, 128_000, 256_000, FIVE_MIN]
        } else {
            &[60_000; 9]
        };
        for delay in delays.into_iter().chain(later.iter().copied()) {
            assert!(reopened.is_queued(FIRST));
            assert_eq!(reopened.vault_wait_deadline(), None);
            now += delay;
            attempt_at(&mut reopened, &fixture, now).await;
        }
        assert_eq!(replay.submissions.lock().unwrap().len(), 6 + later.len());
        assert_eq!(reopened.is_queued(FIRST), saved);
        assert_eq!(waits(&reopened).await, saved_waits);
        assert_eq!(reopened.vault_wait_deadline(), None);
        let (starts, ends) = started_and_ended(&reopened.session).await;
        assert!(starts.is_empty());
        assert_eq!(ends.len(), usize::from(!saved));
        assert!(ends.iter().all(|end| end.ended.is_none()));
        let records = reopened.session.open_log_records().await.unwrap();
        assert_eq!(
            records
                .iter()
                .filter(|(_, r)| matches!(r, Record::SendWaiting(_)))
                .count(),
            2
        );
    }
}
