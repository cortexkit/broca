use broca_session_store::codec::Id128;
use broca_session_store::fold::operations::Operations;
use broca_session_store::head::Head;
use broca_session_store::record::BillingBinding;

/// Facts from the same head and operations fold as an ownership answer. Whether a repair left
/// messages from an unknown owner comes from the ownership reply, which can inspect messages.
#[derive(Clone)]
pub(crate) struct PayerFacts {
    pub(crate) session_id: Id128,
    pub(crate) incarnation: Id128,
    pub(crate) binding: Option<BillingBinding>,
    pub(crate) episodes: u64,
    pub(crate) frozen: bool,
    pub(crate) awaiting_admission: bool,
    pub(crate) open_change: bool,
    pub(crate) without_retention: bool,
    pub(crate) has_policy: bool,
    pub(crate) released: bool,
}

impl PayerFacts {
    pub(crate) fn new(head: &Head, operations: &Operations) -> Self {
        Self {
            session_id: head.session_id,
            incarnation: head.incarnation,
            binding: operations.owner.billing_binding().cloned(),
            episodes: operations.owner.episodes,
            frozen: operations.harness_freeze.is_some(),
            awaiting_admission: operations.owner.awaiting_import_admission(),
            open_change: operations.open_change.is_some(),
            without_retention: crate::store_open::without_retention(operations),
            has_policy: operations.retention_policy.is_some(),
            released: operations.released_at_ms.is_some(),
        }
    }

    pub(super) fn heap_bytes(&self) -> usize {
        self.binding.as_ref().map_or(0, |binding| {
            binding.agent_id().map_or(0, str::len) + binding.project_id().map_or(0, str::len)
        })
    }
}
