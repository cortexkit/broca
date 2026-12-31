use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt};
use tokio::sync::{oneshot, Notify};
use tokio::time::{timeout_at, Instant};

use super::{Controller, Error, Withdrawal};

const PREPARE_LIMIT: usize = 8;
pub(super) const PREPARE_DEADLINE: Duration = Duration::from_millis(300);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PrepareError {
    Unavailable,
    InvalidRow,
}

impl fmt::Display for PrepareError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "spending-card preparation is unavailable",
            Self::InvalidRow => "spending-card preparation found an invalid row",
        })
    }
}

impl std::error::Error for PrepareError {}

/// A durable preparation for one exact withdrawal. Dropping it leaves the row alone.
#[must_use = "confirm only after the exact terminal is known to be durable"]
pub struct Prepared {
    controller: Arc<Controller>,
    identity: Withdrawal,
}

impl Prepared {
    /// Tell the preparing controller that the exact run end or session deletion is durable.
    pub fn confirm(self) {
        self.controller
            .confirmations
            .lock()
            .unwrap()
            .insert(self.identity);
        self.controller.wake.notify_one();
    }
}

#[derive(Default)]
pub(super) struct Prepares {
    state: Mutex<State>,
    available: Notify,
    admitted: Notify,
}

#[derive(Default)]
struct State {
    reserved: HashSet<Withdrawal>,
    queued: Vec<Request>,
    running: bool,
}

struct Request {
    identity: Withdrawal,
    deadline: Instant,
    result: oneshot::Sender<Result<(), PrepareError>>,
}

impl Controller {
    /// Prepare a withdrawal locally without making service calls. The caller must ensure that
    /// only one writer can commit the run end or deletion for this identity. An unavailable result
    /// does not prove that no row was written.
    pub async fn prepare(self: &Arc<Self>, identity: Withdrawal) -> Result<Prepared, PrepareError> {
        #[cfg(not(test))]
        let duration = PREPARE_DEADLINE;
        #[cfg(test)]
        let duration = self.prepare_deadline;
        let deadline = Instant::now() + duration;
        if !self.barrier_passed.load(Ordering::Acquire) {
            return Err(PrepareError::Unavailable);
        }
        timeout_at(deadline, self.prepare_before(&identity, deadline))
            .await
            .map_err(|_| PrepareError::Unavailable)??;
        if Instant::now() >= deadline {
            return Err(PrepareError::Unavailable);
        }
        Ok(Prepared {
            controller: self.clone(),
            identity,
        })
    }

    async fn prepare_before(
        self: &Arc<Self>,
        identity: &Withdrawal,
        deadline: Instant,
    ) -> Result<(), PrepareError> {
        loop {
            // Register before checking availability so that a completion cannot be missed.
            let available = self.prepares.available.notified();
            tokio::pin!(available);
            available.as_mut().enable();
            let admitted = {
                let mut state = self.prepares.state.lock().unwrap();
                if Instant::now() >= deadline {
                    return Err(PrepareError::Unavailable);
                }
                if state.reserved.len() < PREPARE_LIMIT && state.reserved.insert(identity.clone()) {
                    let (result, receive) = oneshot::channel();
                    state.queued.push(Request {
                        identity: identity.clone(),
                        deadline,
                        result,
                    });
                    let start = !std::mem::replace(&mut state.running, true);
                    Some((receive, start))
                } else {
                    None
                }
            };
            if let Some((receive, start)) = admitted {
                if start {
                    let controller = self.clone();
                    tokio::spawn(async move { controller.pump_prepares().await });
                } else {
                    self.prepares.admitted.notify_one();
                }
                return receive.await.unwrap_or(Err(PrepareError::Unavailable));
            }
            available.await;
        }
    }

    async fn pump_prepares(&self) {
        let mut writes = FuturesUnordered::new();
        loop {
            let queued = {
                let mut state = self.prepares.state.lock().unwrap();
                if state.queued.is_empty() && writes.is_empty() {
                    // Admission and going idle use the same lock. The next arrival starts a pump.
                    state.running = false;
                    #[cfg(test)]
                    self.hooks.observe(super::tests::Event::PrepareIdle);
                    return;
                }
                std::mem::take(&mut state.queued)
            };
            for request in queued {
                writes.push(self.write_prepare(request));
            }
            tokio::select! {
                _ = self.prepares.admitted.notified() => (),
                Some((request, result)) = writes.next() => {
                    // Keep the reservation until the store future returns, not until the waiter
                    // leaves. Dropping that future would not stop a dispatched blocking write.
                    self.prepares.state.lock().unwrap().reserved.remove(&request.identity);
                    self.prepares.available.notify_waiters();
                    let _ = request.result.send(result);
                }
            }
        }
    }

    async fn write_prepare(&self, request: Request) -> (Request, Result<(), PrepareError>) {
        let result = if request.result.is_closed() || Instant::now() >= request.deadline {
            Err(PrepareError::Unavailable)
        } else {
            #[cfg(test)]
            self.hooks.observe(super::tests::Event::PrepareStarted(
                request.identity.clone(),
            ));
            let result = self.store.prepare(request.identity.clone()).await;
            #[cfg(test)]
            self.hooks.observe(super::tests::Event::PrepareFinished(
                request.identity.clone(),
            ));
            match result {
                Ok(_) => Ok(()), // An already Ready row can also be confirmed.
                Err(Error::Unavailable) => Err(PrepareError::Unavailable),
                Err(Error::InvalidRow) => Err(PrepareError::InvalidRow),
                Err(Error::Missing | Error::AlreadyCaptured | Error::DriverStarted) => {
                    unreachable!("store operation returned a result for a different operation")
                }
            }
        };
        (request, result)
    }
}
