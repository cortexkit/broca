use std::{future::Future, sync::Arc, time::Duration};

use broca_module::{
    late_results_store::{
        spending::{ConfirmedWithdrawal, Target},
        LateResultsStore,
    },
    spend_card::{
        closes_ended_cards,
        delivery::{Controller, SendOutcome, Transport},
        evidence::StoreReconciliation,
    },
    LineageRegistry,
};
use broca_module_serve::account_routing::RoutingClient;
use broca_session_store::record::SpendLimitPause;
use broca_subc::ModuleScopeDescriber;
use tokio_util::sync::CancellationToken;

use super::LiveLoopExecutor;
use crate::spend_budget;

pub(super) struct Services {
    pub(super) budget: Arc<spend_budget::Client>,
    pub(super) routing: Option<Arc<RoutingClient>>,
}

#[async_trait::async_trait]
impl Transport for Services {
    async fn send(&self, withdrawal: &ConfirmedWithdrawal) -> SendOutcome {
        let withdrawal = withdrawal.withdrawal();
        let request_id = withdrawal.request_id();
        let answered = match withdrawal.target() {
            Target::BudgetOwner { module } => self.budget.withdraw(module, request_id).await,
            Target::Routing => match &self.routing {
                Some(routing) => routing.withdraw_ended_admission(request_id).await,
                None => false,
            },
        };
        if answered {
            SendOutcome::Answered
        } else {
            SendOutcome::Unanswered
        }
    }
}

pub(super) async fn withdraw_legacy(executor: &LiveLoopExecutor, pause: &SpendLimitPause) {
    spend_budget::withdraw_pause(
        executor.spend_budget.as_deref(),
        executor.routing.as_deref(),
        // Pauses without an explicit budget issuer belong to the original Spending Tracker.
        "astrocyte",
        pause,
    )
    .await;
}

pub(crate) async fn install(
    registry: &LineageRegistry,
    executor: &LiveLoopExecutor,
    store: &Arc<LateResultsStore>,
    budget: &Arc<spend_budget::Client>,
    ready: &Arc<ModuleScopeDescriber>,
) -> Option<tokio::task::JoinHandle<()>> {
    if !closes_ended_cards() {
        return None;
    }
    install_enabled(
        registry,
        executor,
        store,
        Arc::new(Services {
            budget: budget.clone(),
            routing: executor.routing.clone(),
        }),
        ready,
    )
    .await
}

pub(super) async fn install_enabled(
    registry: &LineageRegistry,
    executor: &LiveLoopExecutor,
    store: &Arc<LateResultsStore>,
    transport: Arc<dyn Transport>,
    ready: &Arc<ModuleScopeDescriber>,
) -> Option<tokio::task::JoinHandle<()>> {
    let stop = registry.stopping_signal();
    let result = match registry.store_runtime() {
        Some(runtime) => {
            let controller = Arc::new(Controller::new(
                store.clone(),
                transport,
                Arc::new(StoreReconciliation::new(&runtime, stop.clone())),
            ));
            capture(|| controller.startup_barrier())
                .await
                .map(|()| controller)
        }
        None => Err("session_store_unavailable"),
    };
    if let Err(&reason) = result.as_ref() {
        tracing::warn!(reason, "ended spending card cleanup was not installed");
    }
    executor.ended_cards.finish(result);
    registry.set_spending_card_startup(executor.ended_cards.clone());
    executor
        .ended_cards
        .controller()
        .map(|controller| {
            tokio::spawn(run_when_registered(ready.clone(), stop, move |stop| async move {
                if let Err(error) = controller.run(stop).await {
                    tracing::warn!(%error, "ended spending card cleanup stopped with a store error");
                }
            }))
        })
}

async fn capture<E, F: Future<Output = Result<(), E>>>(
    mut barrier: impl FnMut() -> F,
) -> Result<(), &'static str> {
    tokio::time::timeout(Duration::from_secs(2), async {
        for delay_ms in [0, 100, 200] {
            if delay_ms != 0 {
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            if barrier().await.is_ok() {
                return Ok(());
            }
        }
        Err("startup_barrier_failed")
    })
    .await
    .unwrap_or(Err("startup_barrier_timed_out"))
}

async fn run_when_registered<F: Future<Output = ()>>(
    ready: Arc<ModuleScopeDescriber>,
    stop: CancellationToken,
    run: impl FnOnce(CancellationToken) -> F,
) {
    tokio::select! {
        biased;
        _ = stop.cancelled() => return,
        _ = ready.wait_registered() => {}
    }
    run(stop).await;
}

#[cfg(test)]
#[tokio::test]
async fn ended_cards_does_not_start_delivery_before_registration() {
    use std::{cell::Cell, future::poll_fn, task::Poll};

    let registration = Arc::new(ModuleScopeDescriber::new());
    let started = Cell::new(false);
    let mut driver = std::pin::pin!(run_when_registered(
        registration.clone(),
        CancellationToken::new(),
        |_| async { started.set(true) },
    ));
    poll_fn(|cx| {
        assert!(driver.as_mut().poll(cx).is_pending());
        assert!(!started.get());
        Poll::Ready(())
    })
    .await;
    let (writer, _reader) = tokio::sync::mpsc::channel(1);
    registration.attach(writer);
    driver.await;
    assert!(started.get());
}

#[cfg(test)]
#[tokio::test]
async fn ended_cards_stop_releases_driver_that_never_registered() {
    use std::{future::poll_fn, task::Poll};

    let registration = Arc::new(ModuleScopeDescriber::new());
    let stop = CancellationToken::new();
    let mut driver = std::pin::pin!(run_when_registered(registration, stop.clone(), |_| async {
        panic!("a stopped, unregistered driver must not send");
    }));
    poll_fn(|cx| {
        assert!(driver.as_mut().poll(cx).is_pending());
        stop.cancel();
        assert!(driver.as_mut().poll(cx).is_ready());
        Poll::Ready(())
    })
    .await;
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn ended_cards_capture_retries_three_times_with_one_total_deadline() {
    use std::{
        cell::Cell,
        future::{pending, ready},
    };

    let attempts = Cell::new(0);
    assert_eq!(
        capture(|| {
            attempts.set(attempts.get() + 1);
            ready(Err(()))
        })
        .await,
        Err("startup_barrier_failed")
    );
    assert_eq!(attempts.get(), 3);

    let start = tokio::time::Instant::now();
    assert_eq!(
        capture(pending::<Result<(), ()>>).await,
        Err("startup_barrier_timed_out")
    );
    assert_eq!(start.elapsed(), Duration::from_secs(2));
}
