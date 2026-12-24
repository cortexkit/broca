//! Whether this module offers to move chats between harnesses, and what stays answered when it
//! doesn't.
//!
//! The `harness_switch` setting decides at the start whether the registry gets a
//! [`HarnessSwitch`]. That one value is asked by everything that depends on it: which operations
//! are answered, and what `role.describe` says. So none is served without being declared, and
//! none is declared without being served.
//!
//! Without the offer the operations are unknown methods. The exceptions are the ones that end a
//! move, for a chat that a move has touched while the offer was there ([`ends_a_move`]). A freeze
//! is only ever lifted by its abort, so a chat frozen when the setting is turned off could
//! otherwise never be used again, and a part of a chat that moved could never be deleted.

use broca_protocol::{BindPrincipal, SendScope};
use broca_records::floor::HARNESS_FREEZE_FEATURE;
use broca_session_store::session::{readable_features, PartSession};
use cortexkit_role_llm_runner::capabilities::{self, group_ops};
use cortexkit_role_llm_runner::describe::RoleDescribe;
use cortexkit_role_llm_runner::harness_move::HarnessMove;
use cortexkit_role_llm_runner::ops;
use cortexkit_role_llm_runner::sealed::{Formats, SealedHistory};

use super::Operation;
use crate::chat_parts::PartFolder;
use crate::move_package::HARNESS;
use crate::registry::leaving::{may_move, SealedHistoryError};
use crate::registry::{LineageKey, LineageRegistry, OpenError};
use crate::store_open::PART_STORE;

/// The two groups of operations that belong to a move.
const GROUPS: [&str; 2] = [capabilities::HARNESS_MOVE, capabilities::SEALED_HISTORY];

/// The operations that a move adds, which are answered and declared together.
pub(crate) fn operations() -> impl Iterator<Item = &'static str> {
    let ops = GROUPS.into_iter().filter_map(group_ops);
    ops.flat_map(|ops| ops.iter().copied())
}

/// The offer to move chats between harnesses, as `role.describe` declares it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarnessSwitch {
    /// The stores whose parts this module reads, its own first.
    reads: Vec<String>,
}

impl HarnessSwitch {
    /// The offer of a module that reads other modules' parts in `folders`.
    pub fn reading(folders: &[PartFolder]) -> Self {
        let others = folders.iter().map(|folder| folder.store);
        Self {
            reads: [PART_STORE]
                .into_iter()
                .chain(others)
                .map(String::from)
                .collect(),
        }
    }

    /// The format names that this build reads in a part of each store. One reader opens the parts
    /// of every store, so the lists are the same.
    fn formats(&self) -> Formats {
        let names: Vec<String> = readable_features()
            .iter()
            .copied()
            .map(Into::into)
            .collect();
        let stores = self.reads.iter().cloned();
        stores.map(|store| (store, names.clone())).collect()
    }

    /// Adds both groups, their members and their operations to `describe`.
    pub fn declare(&self, mut describe: RoleDescribe) -> RoleDescribe {
        describe.capabilities.extend(GROUPS.map(String::from));
        for major in &mut describe.majors {
            major.ops.extend(operations().map(String::from));
        }
        let harness = || vec![HARNESS.to_owned()];
        describe
            .with_harness_move(HarnessMove::new(harness(), harness()))
            .with_sealed_history(
                SealedHistory::new(PART_STORE, self.reads.clone()).with_formats(self.formats()),
            )
    }
}

/// Whether `method` ends what a move began here, so that it is answered without the offer too:
/// an abort or a leave of a session that a move has frozen at any time, an abort of the move that
/// brought a session's chat here, and the release of a part whose session was left.
///
/// `false` for a caller who may not ask, who then learns no more than that the method is unknown.
/// A session that was frozen once counts, not only one that is frozen now: a coordinator whose
/// answer was lost asks again.
pub(super) async fn ends_a_move(
    registry: &LineageRegistry,
    session: &LineageKey,
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    method: &str,
    request: Option<&Operation>,
) -> Result<bool, SealedHistoryError> {
    if !matches!(
        method,
        ops::HARNESS_MOVE_ABORT | ops::SEALED_HISTORY_LEAVE | ops::SEALED_HISTORY_RELEASE_PART
    ) {
        return Ok(false);
    }
    let Some(runtime) = registry.store_runtime() else {
        return Ok(false);
    };
    let unread = |error: String| {
        tracing::warn!(target: "lifecycle", method, error, "look for a move to end");
        SealedHistoryError::Transient("the session couldn't be read; try again".into())
    };
    let allowed = async |key: &LineageKey| match registry.owner_ownership(key).await {
        Ok(ownership) => Ok(may_move(&ownership, principal, scope)),
        Err(OpenError::UnknownSession | OpenError::Expired { .. }) => Ok(false),
        Err(error) => Err(SealedHistoryError::from(error)),
    };
    if method == ops::SEALED_HISTORY_RELEASE_PART {
        let Some(Operation::ReleasePart(request)) = request else {
            return Ok(false);
        };
        let part = PartSession::of(&request.part.locator, &request.part.incarnation);
        let Some(part) = part.ok().filter(|_| request.part.store == PART_STORE) else {
            return Ok(false);
        };
        if runtime.left_mark(part.addr())?.is_none() {
            return Ok(false);
        }
        return match runtime.stored_head_at(part.addr()).map_err(unread)? {
            Some(head) => allowed(&key_of(&head)).await,
            None => Ok(false),
        };
    }
    if registry.store_holding(session)?.is_none() || !allowed(session).await? {
        return Ok(false);
    }
    let Some(view) = runtime.current_view(session).await? else {
        return Ok(false);
    };
    let features = &view.head().features;
    if features.iter().any(|name| name == HARNESS_FREEZE_FEATURE) {
        return Ok(true);
    }
    if method != ops::HARNESS_MOVE_ABORT || view.operations.imported_ids.is_none() {
        return Ok(false);
    }
    let receipt = view.import_receipt().await;
    let receipt = receipt.map_err(|error| unread(format!("{error:?}")))?;
    Ok(receipt.is_some_and(|receipt| receipt.move_id.is_some()))
}

fn key_of(head: &broca_session_store::head::Head) -> LineageKey {
    let triple = &head.triple;
    LineageKey::new(
        triple.project_root.clone(),
        triple.harness.clone(),
        triple.session.clone(),
    )
}
