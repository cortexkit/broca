use std::{sync::atomic::AtomicU64, time::Duration};

use broca_session_store::session::Appended;
use tokio::sync::Notify;

use super::*;

#[tokio::test(start_paused = true)]
async fn account_refusal_timer_append_uses_the_log_after_a_poisoned_actor_exits() {
    let first_check = START + 1_000;
    let new_reset = START + 60_000;
    for (fail, plain) in [(false, false), (true, false), (false, true), (true, true)] {
        let fixture = Fixture::new("account-refusal-timer-write");
        if plain {
            Session::create(
                fixture.backend,
                SessionAddr(actor_tests::ADDR.into()),
                actor_tests::triple(),
                &DeploymentKey::unloaded(None),
                false,
            )
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        }
        let (inner, mut actor) = fixture
            .actor(
                vec![Some(transient("account_hold", Some(new_reset), None))],
                &[],
                None,
                plain,
            )
            .await;
        let held_answer = Arc::new(Notify::new());
        *inner.hold.lock().unwrap() = Some(held_answer.clone());
        let replay = enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        enqueue(&mut actor, "sub-follower", false, None, false).await;
        let Record::AccountWait(mut original) = account_wait(FIRST) else {
            unreachable!()
        };
        original.next_ms = Some(first_check);
        actor
            .append_own(Record::AccountWait(original.clone()))
            .await
            .unwrap();
        let written = Arc::new(Notify::new());
        let note = Arc::clone(&written);
        actor.session.observe_appends(Box::new(move |appended| {
            if matches!(
                appended,
                Appended::Records {
                    records: [Record::AccountWait(_)],
                    durable: true,
                    ..
                }
            ) {
                note.notify_one();
            }
        }));
        let (sender, receiver) = mpsc::unbounded_channel();
        let in_flight = Arc::new(AtomicU64::new(u64::MAX));
        let gauge = Arc::clone(&in_flight);
        let served = tokio::spawn(async move {
            let mut commands = crate::store_actor::Commands::from(receiver);
            let exit = actor
                .serve_until_exit(
                    &mut commands,
                    None,
                    Some(Duration::from_secs(5)),
                    Some(&gauge),
                    None,
                )
                .await;
            (exit, actor)
        });
        fixture.time(first_check - 1);
        broca_test_support::wait_until("recovery reaches the actor's idle loop", || async {
            let active = in_flight.load(Ordering::SeqCst);
            (active == 0)
                .then_some(())
                .ok_or_else(|| format!("run gauge: {active}"))
        })
        .await;
        assert!(replay.submissions.lock().unwrap().is_empty());
        fixture.time(first_check);
        broca_test_support::wait_until("the actor's timer dispatches the send", || async {
            let submissions = replay.submissions.lock().unwrap();
            (submissions.len() == 1)
                .then_some(())
                .ok_or_else(|| format!("{submissions:?}"))
        })
        .await;
        if fail {
            fixture.backend.crash_after(Some(0));
        }
        held_answer.notify_one();

        let old_log = if fail {
            // Cross the retry window without a command or a channel close to drive the actor.
            fixture.time(START + FIVE_MIN * 2);
            tokio::time::advance(Duration::from_secs(6)).await;
            let (exit, mut actor) = broca_test_support::wait_for(
                "the poisoned actor closes at its idle deadline",
                served,
                || "the command sender is still open".into(),
            )
            .await
            .unwrap();
            assert!(matches!(exit, Exit::WriteFailed(_)));
            assert!(actor.session.poisoned());
            assert_no_wait(&mut actor);
            let folded = actor
                .queued_opted_in(FIRST)
                .unwrap()
                .account_wait
                .as_ref()
                .unwrap();
            assert_eq!(folded.reason, AccountWaitReason::RoutingHold);
            assert_eq!(waits(&actor).await, [original.clone()]);
            drop(sender);
            actor
        } else {
            broca_test_support::wait_for(
                "the control records the new wait",
                written.notified(),
                || "the wait should be durable".into(),
            )
            .await;
            // Close only after the wait is durable, without sending a command.
            drop(sender);
            let (exit, mut actor) = served.await.unwrap();
            assert!(matches!(exit, Exit::Closed));
            assert!(!actor.session.poisoned());
            assert_eq!(actor.queued_send_deadline(), Some(new_reset));
            assert_eq!(waits(&actor).await.len(), 2);
            actor
        };
        assert_eq!(
            *replay.submissions.lock().unwrap(),
            [SubmissionId(FIRST.into())]
        );
        let (starts, ends) = started_and_ended(&old_log.session).await;
        assert!(starts.is_empty());
        assert!(ends.is_empty());
        drop(old_log);
        fixture.backend.crash_after(None);

        let (inner, mut reopened) = fixture
            .actor(
                vec![Some(RunError::CredentialsUnavailable)],
                &[],
                None,
                true,
            )
            .await;
        enable_replay(&mut reopened, inner);
        let saved = reopened
            .queued_opted_in(FIRST)
            .unwrap()
            .account_wait
            .as_ref()
            .unwrap();
        assert_eq!(
            saved.next_ms,
            Some(if fail { first_check } else { new_reset })
        );
        assert_eq!(reopened.session.operations().queue.len(), 2);
        reopened.drain().await;
        let next = if fail {
            START + FIVE_MIN * 2
        } else {
            new_reset
        };
        attempt_at(&mut reopened, &fixture, next).await;
        assert_eq!(reopened.queued_send_deadline(), Some(next + FIRST_RETRY));
    }
}

#[tokio::test]
async fn account_refusal_pre_fold_wait_write_failures_back_off_and_retry() {
    for error in [
        transient("account_hold", None, None),
        RunError::VaultReloadRefused("synthetic vault reload".into()),
    ] {
        let vault = matches!(error, RunError::VaultReloadRefused(_));
        let fixture = Fixture::new("account-refusal-feature-fault");
        let (inner, mut actor) = fixture.actor(vec![Some(error); 3], &[], None, false).await;
        let replay = enable_replay(&mut actor, inner);
        enqueue(&mut actor, FIRST, true, None, false).await;
        actor.append_own(account_wait(FIRST)).await.unwrap();
        actor.drain().await;
        let before = actor.session.open_log_records().await.unwrap().len();

        let mut now = START;
        for (attempts, delay) in [(1, FIRST_RETRY), (2, FIRST_RETRY * 2)] {
            assert_eq!(actor.queued_send_deadline(), Some(now));
            fixture.time(now);
            actor.wake_queued_send().await;
            assert!(actor.run.is_some());
            // The backend checks reader support before the append can change the send's wait state.
            fixture.backend.refuse_features(true);
            actor.run_to_end().await;
            fixture.backend.refuse_features(false);
            assert!(!actor.session.poisoned());
            let pending = actor.queued_opted_in(FIRST).unwrap();
            assert_eq!(pending.vault_wait(), None);
            assert_eq!(
                pending.account_wait.as_ref().unwrap().reason,
                AccountWaitReason::ConcurrencyFull
            );
            assert_eq!(
                actor.session.open_log_records().await.unwrap().len(),
                before
            );
            now += delay;
            fixture.time(now - 1);
            actor.drain().await;
            actor.wake_queued_send().await;
            assert!(actor.run.is_none());
            assert_eq!(replay.submissions.lock().unwrap().len(), attempts);
        }

        attempt_at(&mut actor, &fixture, now).await;
        assert_eq!(replay.submissions.lock().unwrap().len(), 3);
        assert_eq!(
            actor.session.open_log_records().await.unwrap().len(),
            before + 1
        );
        let pending = actor.queued_opted_in(FIRST).unwrap();
        assert_eq!(pending.vault_wait(), vault.then_some(now));
        assert_eq!(actor.vault_wait_deadline(), vault.then_some(now + FIVE_MIN));
        assert_eq!(
            pending.account_wait.as_ref().unwrap().reason,
            if vault {
                AccountWaitReason::ConcurrencyFull
            } else {
                AccountWaitReason::RoutingHold
            }
        );
    }
}
