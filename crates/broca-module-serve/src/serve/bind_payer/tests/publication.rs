use super::*;

#[tokio::test]
async fn closed_no_observation_success_requires_a_live_witness_and_window_at_publication() {
    for different in [false, true] {
        for race in ["open", "open-close", "expiry", "unrelated-open"] {
            let rig = Rig::new(&format!("closed-publish-{different}-{race}")).await;
            if different {
                rig.seed(Some(&stored_scope()), &[incumbent(true)], &[])
                    .await;
            }
            let mut ingress = Ingress::new(&rig);
            ingress.declare(TestTiming::default());
            let input = if different {
                Input::other(&rig, different_owner(stamp("changed")))
            } else {
                Input::owner(&rig, stamp("changed"))
            };
            ingress.bind(1, input).await;
            let completion = ingress.joined().await;
            assert!(completion
                .payer
                .closed
                .as_ref()
                .is_some_and(|p| p.payer_status().is_none()));
            assert_eq!(completion.payer.submissions, 0);

            match race {
                "open" | "open-close" => {
                    if !different {
                        drop(rig.create().await);
                    }
                    rig.open().await;
                    if race == "open-close" {
                        rig.retire().await;
                        assert_eq!(rig.registry.slot_state(&rig.key), None);
                    }
                }
                "expiry" => {
                    tokio::time::pause();
                    tokio::time::advance(LONG_WINDOW).await;
                    tokio::time::resume();
                }
                "unrelated-open" => {
                    let mut unrelated = rig.key.clone();
                    unrelated.session.push_str("-other");
                    drop(rig.create_key(&unrelated, &Rig::deployment()).await);
                    guarded(rig.registry.actor_for(&unrelated)).await.unwrap();
                }
                _ => unreachable!(),
            }
            ingress.finish(completion).await;
            let reply = if race == "unrelated-open" {
                Reply::Ack
            } else {
                Reply::Transient
            };
            ingress.check_reply(1, reply).await;
        }
    }
}

#[tokio::test]
async fn a_closed_guarded_match_queues_the_opener_until_publication() {
    let rig = Rig::new("closed-match-queued-open").await;
    rig.seed(Some(&stored_scope()), &[incumbent(true)], &[])
        .await;
    let mut ingress = Ingress::new(&rig);
    ingress.declare(TestTiming::default());
    ingress
        .bind(1, Input::owner(&rig, stamp("incumbent")))
        .await;
    let completion = ingress.joined().await;
    assert_eq!(
        completion.payer.closed.as_ref().unwrap().payer_status(),
        Some(OwnerPayerReply::Matched)
    );
    let open = rig.registry.actor_for(&rig.key);
    tokio::pin!(open);
    assert!(futures::poll!(&mut open).is_pending());
    assert_eq!(rig.registry.slot_state(&rig.key), None);
    ingress.finish(completion).await;
    ingress.check_reply(1, Reply::Ack).await;
    guarded(open).await.unwrap();
    assert_eq!(rig.registry.slot_state(&rig.key), Some("open"));
}

#[derive(Clone, Default)]
struct BoundLog(Arc<std::sync::atomic::AtomicUsize>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for BoundLog {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Stage(bool);
        impl tracing::field::Visit for Stage {
            fn record_debug(&mut self, _: &tracing::field::Field, _: &dyn std::fmt::Debug) {}
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0 |= field.name() == "stage" && value == "bound";
            }
        }
        if event.metadata().target() == "wire.ingress" {
            let mut stage = Stage(false);
            event.record(&mut stage);
            if stage.0 {
                self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
        }
    }
}

#[tokio::test]
async fn stale_closed_matches_leave_the_previous_route_streams_and_bound_log_untouched() {
    use super::super::super::{CancellationToken, SubscriptionSlot};
    use tracing::instrument::WithSubscriber;
    use tracing_subscriber::prelude::*;

    for race in ["alias", "expiry"] {
        let rig = Rig::new(&format!("closed-stream-replacement-{race}")).await;
        rig.seed(Some(&stored_scope()), &[incumbent(true)], &[])
            .await;
        let mut alias = rig.key.clone();
        alias.project_root = alias.project_root.join(".");
        assert_eq!(alias, rig.key);
        assert_ne!(session_addr(&alias), session_addr(&rig.key));
        let mut ingress = Ingress::new(&rig);
        ingress.declare(TestTiming::default());
        ingress
            .bind(1, Input::owner(&rig, stamp("incumbent")))
            .await;
        ingress.check(1, true, 1, Reply::Ack).await;
        let agent_data = CancellationToken::new();
        ingress
            .routes
            .agent_data_cancel
            .insert(7, agent_data.clone());
        let subscription = Arc::new(SubscriptionSlot {
            route: CancellationToken::new(),
            current: Mutex::new(None),
        });
        let stream = subscription.replace();
        ingress.routes.subscribe_cancel.insert(7, subscription);

        ingress
            .bind(2, Input::owner(&rig, stamp("incumbent")))
            .await;
        let completion = ingress.joined().await;
        assert!(completion.payer.closed.is_some());
        if race == "alias" {
            drop(rig.create_key(&alias, &Rig::deployment()).await);
            guarded(rig.registry.actor_for(&alias)).await.unwrap();
            rig.retire_key(&alias).await;
            assert_eq!(rig.registry.slot_state(&alias), None);
        } else {
            tokio::time::pause();
            tokio::time::advance(LONG_WINDOW).await;
            tokio::time::resume();
        }
        let logs = BoundLog::default();
        broca_test_support::keep_log_interest();
        let subscriber = tracing::Dispatch::new(tracing_subscriber::registry().with(logs.clone()));
        ingress
            .finish(completion)
            .with_subscriber(subscriber.clone())
            .await;
        ingress.check_reply(2, Reply::Transient).await;
        assert_eq!(ingress.routes.by_channel[&7].0, 1);
        assert!(!agent_data.is_cancelled() && !stream.is_cancelled());
        assert_eq!(logs.0.load(std::sync::atomic::Ordering::Relaxed), 0);

        // A refusal drops the claim without waiting for the owned task. Acquire the session's
        // cut lock to wait for that task to release it before testing a successful replacement.
        let cut = guarded(rig.registry.lock_move_sessions_with_mode(
            std::slice::from_ref(&rig.key),
            false,
            CutLockMode::Mutate,
        ))
        .await
        .unwrap();
        drop(cut);
        ingress
            .bind(3, Input::owner(&rig, stamp("incumbent")))
            .await;
        let completion = ingress.joined().await;
        ingress.finish(completion).with_subscriber(subscriber).await;
        ingress.check_reply(3, Reply::Ack).await;
        assert!(agent_data.is_cancelled() && stream.is_cancelled());
        assert!(!ingress.routes.agent_data_cancel.contains_key(&7));
        assert!(!ingress.routes.subscribe_cancel.contains_key(&7));
        assert_eq!(logs.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    }
}
