//! The start of a send's own run, for a new send or a queued one whose turn has come. Between the
//! check that let the send in and the write of the run's start, routing and the vault can take
//! seconds. So the model list is checked again right before that write. When the list was withdrawn
//! or replaced meanwhile, the run is refused and the send is decided again from the beginning
//! (`broca_module::SendListWait`), which takes its settings from the list in use then and gives it
//! no more time for routing and the vault than a send gets once.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use broca_core::run::{CatalogWithdrawn, RunError};
use broca_module::executor::StoreRunError;
use broca_module::{AccountTime, SendListWait};
use broca_module_serve::account_routing::{RoutingClient, UnstartedQuestion, ADMISSION_BUDGET};
use broca_module_serve::catalog_trust::SendList;
use broca_protocol::caller::RunFinishReason;
use broca_session_loop::shared::ActorWriter;
use broca_session_loop::writer::Writer as _;
use broca_subc::VaultError;
use cortexkit_role_llm_runner::errors::causes;
use tokio::time::{timeout, Instant};

use super::{vault_outcome_to_decision, AdmissionList, AuthDecision};

/// The most that one send waits for the vault. A single read has the same limit of its own, so
/// this only bounds the reads of a send that is decided again.
const VAULT_BUDGET: Duration = Duration::from_secs(5);

pub(super) struct SendStart {
    run_id: String,
    wait: SendListWait,
    lists: Arc<SendList>,
    question: Arc<UnstartedQuestion>,
}

impl SendStart {
    pub(super) fn new(run_id: &str, wait: SendListWait, lists: Arc<SendList>) -> Arc<Self> {
        Arc::new(Self {
            run_id: run_id.to_owned(),
            wait,
            lists,
            question: Arc::default(),
        })
    }

    /// Refuses a run whose list isn't the one that its send was decided under, before it asks
    /// anyone for an account.
    pub(super) fn check_list(&self, list: &AdmissionList) -> Result<(), RunError> {
        let id = list.read().ok().and_then(|list| list.trust_id());
        if self.wait.was_decided_under(id) {
            return Ok(());
        }
        self.wait.decide_again();
        Err(decided_again())
    }

    /// Whether the run may start with settings from the list `id`. Waits for a check when the last
    /// one has expired, and never for a new list.
    /// Skips the trust check entirely if the run is no longer wanted.
    pub(super) async fn may_start(&self, id: Option<&str>) -> Result<(), RunError> {
        self.is_wanted()?;
        if self.lists.permits_now(id) == Some(true) {
            return Ok(());
        }
        let check = |left| self.lists.permits(id, left);
        match self.wait.check_before_start(check).await {
            true => Ok(()),
            false => Err(decided_again()),
        }
    }

    /// Refuses the run of a queued send that ended meanwhile, as one that was taken back.
    pub(super) fn is_wanted(&self) -> Result<(), RunError> {
        match self.wait.has_ended() {
            true => Err(ended()),
            false => Ok(()),
        }
    }

    pub(super) fn routing_left(&self) -> Duration {
        ADMISSION_BUDGET.saturating_sub(self.wait.account_time().routing)
    }

    pub(super) fn routing_for_send(&self, routing: &RoutingClient) -> RoutingClient {
        routing.for_unstarted_question(self.question.clone())
    }

    /// Once the send ends it cannot use routing's answer. Keep the question it asked so
    /// the pre-start refusal can take it back even when no answer has arrived.
    pub(super) async fn wait_for_routing<T>(
        &self,
        answer: impl Future<Output = T>,
    ) -> Result<T, RunError> {
        tokio::select! {
            biased;
            () = self.wait.ended() => Err(ended()),
            answer = answer => Ok(answer),
        }
    }

    pub(super) fn routing_answered(&self, began: Instant) {
        self.add_time(began.elapsed(), Duration::ZERO);
    }

    fn abandon_question(&self, routing: &RoutingClient) -> Option<tokio::task::JoinHandle<()>> {
        self.question.abandon(routing, &self.run_id)
    }

    fn add_time(&self, routing: Duration, vault: Duration) {
        self.wait.add_account_time(AccountTime { routing, vault });
    }

    /// Reads the vault with what is left of the send's time for it, and only while the send is
    /// still wanted.
    async fn read_vault<T>(
        &self,
        read: impl Future<Output = Result<T, RunError>>,
    ) -> Result<T, RunError> {
        let began = Instant::now();
        let spent = self.wait.account_time().vault;
        let read = async {
            if spent.is_zero() {
                return read.await;
            }
            timeout(VAULT_BUDGET.saturating_sub(spent), read)
                .await
                .unwrap_or_else(|_| Err(no_vault_answer()))
        };
        let answer = tokio::select! {
            biased;
            () = self.wait.ended() => Err(ended()),
            answer = read => answer,
        };
        self.add_time(Duration::ZERO, began.elapsed());
        answer
    }

    /// The run was refused before its start. Has the send decided again if the refusal came from a
    /// list that may not be used any more, and gives back the run's account, waiting for routing
    /// to hear of it only within the send's time for routing. Returns what the sender is answered
    /// in place of the run's refusal, if anything.
    pub(super) async fn refused(
        &self,
        list: &AdmissionList,
        routing: Option<&RoutingClient>,
    ) -> Option<RunError> {
        let answer = match list.pinned() {
            // Nobody waits for the answer of a send that has ended.
            Some(list) if !self.wait.is_undecided() && !self.wait.has_ended() => {
                self.judge_refusal(list.trust_id()).await
            }
            _ => None,
        };
        let began = Instant::now();
        if let Some(released) = routing.and_then(|routing| self.abandon_question(routing)) {
            let _ = timeout(self.routing_left(), released).await;
            self.add_time(began.elapsed(), Duration::ZERO);
        }
        answer
    }

    pub(super) async fn finish(
        &self,
        list: &AdmissionList,
        routing: Option<&RoutingClient>,
        writer: &ActorWriter,
        selected_turn: bool,
        result: &mut Result<broca_session_loop::Finished, StoreRunError>,
    ) {
        let Err(error) = result else { return };
        if writer
            .operations()
            .run
            .as_ref()
            .is_some_and(|run| run.run_id == self.run_id)
        {
            return;
        }
        // A failed append can leave the writer's view of the session behind the durable log. Only a
        // pre-start refusal establishes that neither a run nor a pause took the question.
        let refused_by_writer = selected_turn
            && matches!(
                error,
                StoreRunError::Loop(broca_session_loop::LoopError::Session(
                    broca_session_store::session::SessionError::StartedTooLate,
                )),
            );
        let routing =
            routing.filter(|_| refused_by_writer || matches!(error, StoreRunError::Admission(_)));
        if let Some(answer) = self.refused(list, routing).await {
            *result = Err(StoreRunError::Admission(answer));
        }
    }

    /// Has the send decided again, unless the list `id` that its run was refused under may still
    /// be used: then the run's refusal is the send's answer. The last check has often expired by
    /// now, because routing and the vault took longer than it lasts, so the list is checked again
    /// if needed.
    ///
    /// A check without an answer says nothing about the list. Once the send may not wait for its
    /// list any longer, it is refused for that, with the returned error: deciding it again could
    /// go on in circles.
    async fn judge_refusal(&self, id: Option<&str>) -> Option<RunError> {
        let permitted = match self.lists.permits_now(id) {
            Some(permitted) => permitted,
            None => {
                let check = |left| self.lists.permits(id, left);
                self.wait.check_again(check).await
            }
        };
        if permitted {
            return None;
        }
        if self.wait.is_out_of_time() && self.lists.permits_now(id).is_none() {
            return Some(RunError::CatalogWithdrawn(CatalogWithdrawn {
                cause: Some(causes::TRUST_RECORD_UNREADABLE.into()),
            }));
        }
        self.wait.decide_again();
        None
    }
}

/// A cancellation or a refused input can end the run in its opening batch. If a pause
/// committed instead, the actor owns its withdrawal, not this send.
pub(super) fn withdraw_unused_admission(
    list: &AdmissionList,
    routing: Option<&RoutingClient>,
    writer: &ActorWriter,
) {
    let (Some(send), Some(routing), Some(run)) =
        (list.send(), routing, writer.operations().run.as_ref())
    else {
        return;
    };
    if run.run_id == send.run_id
        && matches!(
            run.finished,
            Some(RunFinishReason::Cancelled | RunFinishReason::Error)
        )
        && run
            .start
            .as_ref()
            .is_some_and(|start| start.abandoned_routing_admission().is_some())
    {
        let _ = send.abandon_question(routing);
    }
}

/// [`SendStart::read_vault`] for the send that `list` belongs to, if any.
pub(super) async fn read_vault<T>(
    list: &AdmissionList,
    read: impl Future<Output = Result<T, RunError>>,
) -> Result<T, RunError> {
    match list.send() {
        Some(send) => send.read_vault(read).await,
        None => read.await,
    }
}

/// Why the run doesn't start. Its sender never hears this, because the send is decided again.
fn decided_again() -> RunError {
    RunError::Transient("the model list can't be used for this run any more".into())
}

/// Why the run of a send that has ended doesn't start. The caller never gets this error, because
/// the session already holds how the send ended.
fn ended() -> RunError {
    RunError::Transient("the queued send ended before its run started".into())
}

/// The refusal of a vault that didn't answer in time.
fn no_vault_answer() -> RunError {
    let late = VaultError::Transport("no answer within the time left for this send".into());
    match vault_outcome_to_decision(Err(late)) {
        AuthDecision::FailAdmissionTransient(message) => RunError::Transient(message),
        _ => unreachable!("a vault that can't be reached is a passing failure"),
    }
}
