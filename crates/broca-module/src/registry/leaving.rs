//! Leaving a session for good, and deleting what was left.
//!
//! When a chat goes on in another session while its closed messages stay where they are, the
//! session it ran in is left: it never runs, sends or changes again, and its files stay only as
//! a part of the chat's history (`broca_records::move_fence::left`). It is deleted once nobody
//! needs its messages: by its release when no reference names any of them, else by the release
//! of its part.

use broca_core::SessionOwnershipV1;
use broca_protocol::{BindPrincipal, SendScope, SessionScope};
use broca_records::move_fence::left::{self, Left, LeftSession};
use broca_session_store::backend::SessionAddr;
use broca_session_store::codec::hex;
use broca_session_store::record::Record;
use broca_session_store::session::{NoPartRef, PartSession};
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::sealed::{LeaveRequest, ReleasePartRequest};
use cortexkit_role_llm_runner::session_retention::{ReleaseExpect, ReleaseState};

use super::exporting::PackageError;
use super::{moved_away, CutLockMode, LineageKey, LineageRegistry, OpenError};
use crate::actor::ReleaseOutcome;
use crate::harness_move::MoveRefusal;
use crate::serve::ServeError;
use crate::store_open::StoreRuntime;
use crate::store_read::StoredLocalView;

mod restored;
pub(crate) use restored::unused_since_restore;

/// The longest ids a request may carry, in characters.
pub(super) const MAX_MOVE_ID: usize = 128;
pub(super) const MAX_REQUEST_KEY: usize = 256;

/// How often a leave starts again after opening the session to settle what it still owed.
const LEAVE_TRIES: usize = 3;

/// Why an operation that moves a chat's session away or ends it was refused. Nothing was written for it.
#[derive(Debug, Clone)]
pub enum SealedHistoryError {
    InvalidParams {
        /// The member at fault, when it can be told.
        field: Option<String>,
        message: String,
    },
    /// The session isn't frozen by the move that wants to end it.
    NotFrozen,
    /// The caller doesn't own the session.
    NotPermitted,
    /// The part's session wasn't left, or a session here still names the part.
    PartInUse,
    /// An export, a page or a package's release was refused.
    Package(PackageError),
    /// A chat wasn't taken in, for a reason that has its own code.
    Import(Box<crate::store_import::ImportRefusal>),
    /// Something is in the way that passes; the same request may succeed later.
    Transient(String),
    /// A freeze or an abort was refused.
    Move(MoveRefusal),
}

impl SealedHistoryError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidParams { .. } => errors::INVALID_PARAMS,
            Self::NotFrozen => errors::SESSION_NOT_FROZEN,
            Self::NotPermitted => errors::HARNESS_MOVE_NOT_PERMITTED,
            Self::PartInUse => errors::SEALED_PART_IN_USE,
            Self::Package(error) => error.code(),
            Self::Import(refusal) => refusal.code,
            Self::Transient(_) => errors::TRANSIENT,
            Self::Move(refusal) => refusal.code(),
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::InvalidParams { message, .. } | Self::Transient(message) => message.clone(),
            Self::NotFrozen => "the session isn't frozen by this move".into(),
            Self::NotPermitted => "only the session's owner may do this".into(),
            Self::PartInUse => "a session still needs the messages of this part".into(),
            Self::Move(refusal) => refusal.message(),
            Self::Package(error) => error.message(),
            Self::Import(refusal) => refusal.message.clone(),
        }
    }

    /// The refusal's `detail`, when its code has one.
    pub fn detail(&self) -> Option<serde_json::Value> {
        match self {
            Self::InvalidParams {
                field: Some(field), ..
            } => Some(serde_json::json!({ "field": field })),
            Self::Move(refusal) => refusal.detail(),
            Self::Package(error) => error.detail(),
            Self::Import(refusal) => refusal.detail.clone(),
            _ => None,
        }
    }

    fn invalid(field: &str, message: impl Into<String>) -> Self {
        Self::InvalidParams {
            field: Some(field.into()),
            message: message.into(),
        }
    }
}

impl From<PackageError> for SealedHistoryError {
    fn from(error: PackageError) -> Self {
        Self::Package(error)
    }
}

impl From<OpenError> for SealedHistoryError {
    fn from(error: OpenError) -> Self {
        Self::Transient(error.to_string())
    }
}

fn check_text(field: &str, text: &str, max: usize) -> Result<(), SealedHistoryError> {
    if text.is_empty() || text.chars().nth(max).is_some() {
        return Err(SealedHistoryError::invalid(
            field,
            format!("{field} must have 1 to {max} characters"),
        ));
    }
    Ok(())
}

/// Whether a caller on a route with `scope` may stop the session, move it away or end it: it is
/// the module that made the session's first send, or the owner of the scope it runs under, and
/// not a sender in the session. A session without a recorded owner belongs only to a caller
/// without a name: ending a session can't be undone, so nobody else gets the benefit of the doubt.
pub(crate) fn may_move(
    ownership: &SessionOwnershipV1,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
) -> bool {
    let scope = match scope {
        SendScope::Stamped(bind) => Some(&bind.scope),
        _ => None,
    };
    may_move_in(ownership, principal, scope)
}

/// [`may_move`] for a caller whose route has the session scope `scope`, if any.
pub(crate) fn may_move_in(
    ownership: &SessionOwnershipV1,
    principal: Option<&BindPrincipal>,
    scope: Option<&SessionScope>,
) -> bool {
    let sender_route = scope.is_some_and(|scope| scope.flow_id.is_some() || scope.run_id.is_some());
    owns(ownership, principal) && !sender_route
}

fn owns(ownership: &SessionOwnershipV1, principal: Option<&BindPrincipal>) -> bool {
    principal == ownership.first_principal.as_ref()
        || ownership
            .scope
            .as_ref()
            .is_some_and(|scope| principal == Some(&scope.owner))
}

/// The refusal of a release by `principal`, unless it made the session's first send, as `first`:
/// as for any session, nobody else releases it.
pub(super) fn not_first_sender(
    first: Option<BindPrincipal>,
    principal: Option<&BindPrincipal>,
) -> Option<ReleaseOutcome> {
    if principal == first.as_ref() {
        return None;
    }
    Some(match first {
        Some(first) => {
            ReleaseOutcome::NotOwner(Box::new(broca_core::OwnerMismatch::FirstPrincipal {
                first,
                presented_principal: principal.cloned(),
            }))
        }
        None => ReleaseOutcome::Unowned,
    })
}

impl LineageRegistry {
    /// Finds out which sessions need other sessions' messages, if this state root's index of that
    /// isn't there yet. Until it is, no part is released.
    pub async fn complete_part_names(&self) {
        let Some(runtime) = self.store_runtime() else {
            return;
        };
        if let Err(error) = runtime.complete_part_names(&self.stopping_signal()).await {
            tracing::warn!(target: "lifecycle", %error,
                "could not record which sessions need other sessions' messages; no part of a chat is released until the next start");
        }
    }

    /// Ends the session `key` for good, for the move that froze it or that its owner confirms
    /// immediately after a backup restore. After this succeeds, nothing writes the session.
    /// It answers only what became of its messages and runs.
    ///
    /// Repeating it for the same move changes nothing. The session has to be idle: whoever moves
    /// a chat takes its messages only once every run has ended, and a run cut off here could
    /// never be finished. An open actor closes and gives its lease up.
    pub async fn leave_session(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        request: &LeaveRequest,
    ) -> Result<(), SealedHistoryError> {
        check_text("move_id", &request.move_id, MAX_MOVE_ID)?;
        check_text("request_key", &request.request_key, MAX_REQUEST_KEY)?;
        let Some(runtime) = self.store_holding(key)? else {
            return Err(SealedHistoryError::NotFrozen);
        };
        let ownership = self.owner_ownership(key).await?;
        if !may_move(&ownership, principal, scope) {
            return Err(SealedHistoryError::NotPermitted);
        }
        for _ in 0..LEAVE_TRIES {
            if self
                .try_leave(&runtime, key, request, principal.is_some())
                .await?
            {
                return Ok(());
            }
            // The session closed owing the export of what its runs spent, which only it knows.
            // Opening it pays that.
            self.actor_for(key).await?;
        }
        Err(SealedHistoryError::Transient(
            "what the session's runs spent isn't exported yet; try again".into(),
        ))
    }

    /// Leaves the session, or answers `false` when it has to be opened once more first.
    async fn try_leave(
        &self,
        runtime: &StoreRuntime,
        key: &LineageKey,
        request: &LeaveRequest,
        named_owner: bool,
    ) -> Result<bool, SealedHistoryError> {
        let addr = SessionAddr(broca_core::session_addr(key));
        if repeats(runtime, &addr, request)? {
            return Ok(true);
        }
        // Read first, so a request for a chat that still runs doesn't disturb it. This also
        // opens a session that needs a recovery, which is its last chance to get one.
        let view = self
            .durable_view(runtime, key)
            .await?
            .ok_or(SealedHistoryError::NotFrozen)?;
        check_source(&view, request, named_owner).await?;
        drop(view);
        let guard = self
            .lock_move_sessions_with_mode(std::slice::from_ref(key), false, CutLockMode::Leave)
            .await?;
        if let Some(busy) = guard.busy.iter().find_map(|(_, reason)| reason.clone()) {
            return Err(not_idle(&busy));
        }
        // Neither an actor nor a sweep can write between the checks below and the mark.
        let lease = if guard.holds_tenure(key) {
            None
        } else {
            match (self.slot_state(key), self.try_recovery_lease(key)) {
                (None, Some(lease)) => Some(lease),
                _ => {
                    return Err(SealedHistoryError::Transient(
                        "the session is in use; try again".into(),
                    ))
                }
            }
        };
        if repeats(runtime, &addr, request)? {
            return Ok(true);
        }
        let view = runtime
            .current_view(key)
            .await?
            .ok_or(SealedHistoryError::NotFrozen)?;
        check_source(&view, request, named_owner).await?;
        if let Some(reason) = crate::store_open::left::unfinished(&view.operations) {
            return Err(not_idle(reason));
        }
        if self.owes_spend(runtime, key, &view).await? {
            return Ok(false);
        }
        let own_part = match view.sealed_part().await {
            Ok(part) => part.is_some(),
            Err(NoPartRef::Session(error)) => {
                tracing::warn!(session = %addr.0, ?error, "read the sealed messages of a session to leave");
                return Err(SealedHistoryError::Transient(
                    "the session's closed messages couldn't be read; try again".into(),
                ));
            }
            // No reference to these messages can be made, so nobody holds one.
            Err(
                NoPartRef::NoFacts { .. }
                | NoPartRef::CallsUnanswered { .. }
                | NoPartRef::EnrollmentNotSealed,
            ) => false,
        };
        let triple = &view.head().triple;
        let mark = Left::new(
            LeftSession {
                project_root: triple.project_root.clone(),
                harness: triple.harness.clone(),
                session: triple.session.clone(),
            },
            &request.move_id,
            &request.request_key,
            self.now_ms(),
            hex(&view.head().incarnation.0),
            own_part,
        )
        .with_history(view.head().history_identity.map(|id| hex(&id.0)).as_deref());
        left::write_left(runtime.state_root(), &addr.0, &mark)
            .map_err(|error| not_written(&addr, &error))?;
        self.end_parked_subscribers(key);
        self.handle().drop_packages(key);
        self.handle().stop_idle_warm(key, "left");
        self.handle().cancel_linked_releases(key);
        self.inner.opener.retire_session_transport(key);
        tracing::info!(target: "lifecycle", session = %addr.0, own_part,
            "the session was left: its chat goes on in another session");
        drop(lease);
        drop(guard);
        Ok(true)
    }

    /// Whether the session still owes the export of what a run or a cache warm spent. A run whose
    /// own records can't build its spend facts owes them forever, so it holds nothing up. The warms
    /// recorded since the last run was billed are exported here: nothing but the export says whether
    /// it has them, and nobody opens the session again once it is left.
    async fn owes_spend(
        &self,
        runtime: &StoreRuntime,
        key: &LineageKey,
        view: &broca_session_store::session::SessionView<
            broca_session_store::backend::LocalBackend,
        >,
    ) -> Result<bool, SealedHistoryError> {
        let Some(billing) = runtime.billing() else {
            return Ok(false);
        };
        let class = runtime
            .class_of(key)?
            .ok_or(SealedHistoryError::NotFrozen)?;
        let parts = runtime.parts_for(class, view.head().cipher());
        let keys_pending = runtime.deployment().has_pending_keys();
        let owes = crate::store_billing::owes_exportable_spend(view, key, parts, keys_pending)
            .await
            .map_err(SealedHistoryError::Transient)?;
        if owes {
            return Ok(true);
        }
        let billed = |record: &Record| matches!(record, Record::Billed(_));
        let since_billed = view.ledger_tail_until(billed).await.map_err(|error| {
            SealedHistoryError::Transient(format!(
                "what the session's cache warms spent couldn't be read: {error:?}"
            ))
        })?;
        let exported = billing.insert_late_warms(view, key, parts, &since_billed);
        Ok(!exported.await)
    }

    async fn durable_view(
        &self,
        runtime: &StoreRuntime,
        key: &LineageKey,
    ) -> Result<
        Option<
            std::sync::Arc<
                crate::store_read::StoredView<broca_session_store::backend::LocalBackend>,
            >,
        >,
        SealedHistoryError,
    > {
        Box::pin(runtime.durable_view(self, key, "sealed_history.leave"))
            .await
            .map_err(|error| crate::store_reads::open_error(error).into())
    }

    pub(super) fn now_ms(&self) -> u64 {
        self.inner
            .retention
            .get()
            .map_or_else(crate::actor::epoch_ms, |service| service.clock.now_ms())
    }

    /// Answers `session.release` for a session that was left, or `None` for any other session.
    /// One whose messages a reference names is kept until the part is released; any other is
    /// deleted.
    pub(super) async fn release_left(
        &self,
        key: &LineageKey,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        expect: Option<&ReleaseExpect>,
    ) -> Result<Option<ReleaseOutcome>, OpenError> {
        let Some(runtime) = self.store_runtime() else {
            return Ok(None);
        };
        let addr = SessionAddr(broca_core::session_addr(key));
        let Some(mark) = runtime.left_mark(&addr)? else {
            self.finish_interrupted_deletion(&runtime, &addr, None)
                .await
                .map_err(OpenError::Open)?;
            return Ok(None);
        };
        // Refuses while the key the session is locked with hasn't loaded.
        self.store_holding(key)?;
        let away = self.moved_view(&runtime, key).await?;
        let first = match &away {
            Some(view) => moved_away::first_principal(view)?,
            None => self.owner_ownership(key).await?.first_principal,
        };
        if let Some(refusal) = not_first_sender(first, principal) {
            return Ok(Some(refusal));
        }
        if mark.own_part {
            return Ok(Some(ReleaseOutcome::PartInUse));
        }
        if let Some(expect) = expect {
            if let Some(head) = self
                .changed_revision(&runtime, key, away, (principal, scope), expect)
                .await?
            {
                return Ok(Some(ReleaseOutcome::RevisionChanged(head)));
            }
        }
        self.delete_left(&runtime, key, &mark.incarnation)
            .await
            .map_err(OpenError::Open)?;
        Ok(Some(ReleaseOutcome::Released(ReleaseState::deleted())))
    }

    /// The session's head, when `expect` names another state of it. `away` is the copy of a
    /// session that moved away, which no other read gives.
    pub(super) async fn changed_revision(
        &self,
        runtime: &StoreRuntime,
        key: &LineageKey,
        away: Option<StoredLocalView>,
        (principal, scope): (Option<&BindPrincipal>, &SendScope),
        expect: &ReleaseExpect,
    ) -> Result<Option<Box<broca_wire::HeadResponse>>, OpenError> {
        let view = match away {
            Some(view) => Some(view),
            None => runtime.current_view_for(key, "session.release").await?,
        };
        let Some(view) = view else {
            return Ok(None);
        };
        if *expect == crate::store_head::revision(&view) {
            return Ok(None);
        }
        let mut head = runtime.head_of(key, &view).await?;
        head.read_cut(runtime, &broca_core::session_addr(key)).await;
        Ok(Some(Box::new(
            self.handle()
                .finish_head(runtime, key, head, principal, scope)
                .await,
        )))
    }

    /// Deletes a part of this store: the session holding its messages, and the mark that the
    /// session was left. Answers whether it deleted anything; a part that is gone answers
    /// `false`, so repeating the request is safe. A repeat also finishes a deletion that ended
    /// between the two.
    ///
    /// Refused unless `principal` owns the session and asks on a route of its own, not on one of
    /// a flow or a run, the session was left, and no session here names the part. Chats of other
    /// runners aren't checked here: the caller knows whether one names it. While a move is putting
    /// the part in place here, nobody can tell yet who needs it, and while one is copying it to
    /// another computer its files have to stay, so the caller asks again later.
    pub async fn release_part(
        &self,
        principal: Option<&BindPrincipal>,
        scope: &SendScope,
        request: &ReleasePartRequest,
    ) -> Result<bool, SealedHistoryError> {
        check_text("request_key", &request.request_key, MAX_REQUEST_KEY)?;
        if request.part.store != crate::store_open::PART_STORE {
            return Err(SealedHistoryError::invalid(
                "part.store",
                "this runner keeps no parts under that store name",
            ));
        }
        // A reference this build can't read may name a part that exists, so it is refused
        // rather than answered as gone.
        let part =
            PartSession::of(&request.part.locator, &request.part.incarnation).map_err(|error| {
                SealedHistoryError::invalid(
                    "part.locator",
                    format!("the part's reference can't be read: {error}"),
                )
            })?;
        let runtime = self.store_runtime().ok_or_else(|| {
            SealedHistoryError::Transient("the session store isn't open yet; try again".into())
        })?;
        let addr = part.addr();
        let unread = |error: String| {
            tracing::warn!(session = %addr.0, %error, "look for the session of a part to release");
            SealedHistoryError::Transient("the part's session couldn't be read; try again".into())
        };
        let refuse_moving = || {
            if let Some(cut) = runtime
                .part_held_by(addr)
                .map_err(|error| unread(error.to_string()))?
            {
                tracing::info!(session = %addr.0, cut, "a part isn't released while a move copies it");
                return Err(SealedHistoryError::Transient(
                    "a move is copying the part; try again once it has ended".into(),
                ));
            }
            let locator = &request.part.locator;
            match broca_records::move_fence::cut_fence(runtime.state_root(), locator) {
                Ok(None) => Ok(()),
                Ok(Some(_)) => Err(SealedHistoryError::Transient(
                    "a move has the part; try again once it has ended".into(),
                )),
                Err(error) => Err(unread(error.to_string())),
            }
        };
        let Some(head) = runtime.stored_head_at(addr).map_err(unread)? else {
            let _names = runtime.part_names_exclusively().await;
            refuse_moving()?;
            return self
                .finish_interrupted_deletion(&runtime, addr, Some(part.incarnation()))
                .await
                .map_err(SealedHistoryError::Transient);
        };
        if !part.is_of(&head.triple) || hex(&head.incarnation.0) != part.incarnation() {
            return Ok(false);
        }
        let key = LineageKey::new(
            head.triple.project_root.clone(),
            head.triple.harness.clone(),
            head.triple.session.clone(),
        );
        let ownership = self.owner_ownership(&key).await?;
        if !may_move(&ownership, principal, scope) {
            return Err(SealedHistoryError::NotPermitted);
        }
        // Until the part is gone, no session may begin to name it, and no move may have it.
        let _names = runtime.part_names_exclusively().await;
        refuse_moving()?;
        if runtime.left_mark(addr)?.is_none() {
            return Err(SealedHistoryError::PartInUse);
        }
        if runtime
            .part_is_named(addr)
            .map_err(|error| unread(error.to_string()))?
        {
            return Err(SealedHistoryError::PartInUse);
        }
        self.delete_left(&runtime, &key, part.incarnation())
            .await
            .map_err(SealedHistoryError::Transient)?;
        Ok(true)
    }

    async fn delete_left(
        &self,
        runtime: &StoreRuntime,
        key: &LineageKey,
        incarnation: &str,
    ) -> Result<(), String> {
        let retention = self
            .handle()
            .retention_service()
            .ok_or("this module deletes no sessions")?;
        // Keeps an open from starting while the session goes.
        let gate = self.cut_gate(key).lock_owned().await;
        let deleted = retention
            .delete_left_session(runtime, key, incarnation, self.now_ms())
            .await;
        drop(gate);
        deleted
    }

    /// Finishes the deletion of a session that was left, when it stopped after the session's
    /// head was gone and before its mark was. With `incarnation`, only that session's. Answers
    /// whether there was something to finish.
    async fn finish_interrupted_deletion(
        &self,
        runtime: &StoreRuntime,
        addr: &SessionAddr,
        incarnation: Option<&str>,
    ) -> Result<bool, String> {
        let Some(retention) = self.handle().retention_service() else {
            return Ok(false);
        };
        retention.finish_left_deletion(runtime, addr, incarnation)
    }
}

/// The answer to `session.send_status`, read as `reply` from a session whose mark was `left` just
/// before. A send that waits in a session that was left is never delivered, and its log, which
/// says that it waits, is never written again. So the mark says it: whoever sent it learns to
/// send it to the chat's new session.
pub(crate) fn send_status_when_left(
    reply: broca_wire::SendReplyWire,
    left: Result<Option<Left>, OpenError>,
) -> Result<broca_wire::SendReplyWire, ServeError> {
    let broca_wire::SendResult::Pending { submission_id } = &reply.result else {
        return Ok(reply);
    };
    match left? {
        None => Ok(reply),
        Some(_) => Err(ServeError::send_moved(submission_id.clone())),
    }
}

/// Whether the session at `addr` was left by the move `request` names already. The mark is made
/// durable again before that is answered, because the process that wrote it may have ended
/// before it was.
fn repeats(
    runtime: &StoreRuntime,
    addr: &SessionAddr,
    request: &LeaveRequest,
) -> Result<bool, SealedHistoryError> {
    let Some(mark) = runtime.left_mark(addr)? else {
        return Ok(false);
    };
    if mark.move_id != request.move_id {
        return Err(SealedHistoryError::NotFrozen);
    }
    left::settle_left(runtime.state_root()).map_err(|error| not_written(addr, &error))?;
    Ok(true)
}

/// A backup can predate the freeze even though the coordinator already committed the switch.
/// Only that session's owner can confirm it, before the restored session changes. Check the
/// next sequence as well as the ledger: a newer transcript record also ends the exception.
async fn check_source(
    view: &StoredLocalView,
    request: &LeaveRequest,
    named_owner: bool,
) -> Result<(), SealedHistoryError> {
    if let Some(freeze) = &view.operations.harness_freeze {
        return (freeze.move_id() == request.move_id)
            .then_some(())
            .ok_or(SealedHistoryError::NotFrozen);
    }
    if named_owner && restored::untouched(view).await? {
        return Ok(());
    }
    Err(SealedHistoryError::NotFrozen)
}

fn not_idle(reason: &str) -> SealedHistoryError {
    SealedHistoryError::Transient(format!(
        "the session isn't idle yet ({reason}); try again once its last run has ended"
    ))
}

fn not_written(addr: &SessionAddr, error: &std::io::Error) -> SealedHistoryError {
    tracing::warn!(session = %addr.0, %error, "write the mark that a session was left");
    SealedHistoryError::Transient("the session couldn't be marked as left; try again".into())
}
