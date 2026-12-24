//! Read-time refusal round projection. Kept heads retain the clocks and account facts, not a
//! wire reply that can outlive the round.

use broca_records::record::{AuthSelection, RefusalFallbackPhase, RefusalFallbackSchedule};
use broca_session_store::fold::operations::Operations;
use broca_session_store::held::HeldBytes;
use cortexkit_role_llm_runner::read::{HeadFallback, HeadModel};

use crate::executor::RunExecutor;

pub(super) struct Round {
    provider: String,
    source: String,
    target: String,
    since_ms: u64,
    idle_deadline_ms: Option<u64>,
    expires_ms: Option<u64>,
    category: Option<String>,
    remaining: u32,
    account: Option<String>,
    resolved_credential: Option<String>,
    live: bool,
}

impl Round {
    pub(super) fn from_fold(
        operations: &Operations,
        model: Option<&HeadModel>,
        live: bool,
    ) -> Option<Self> {
        // A checkpoint written before the refusal time was folded can have discarded it.
        // Do not substitute the time of a later reply: the old round expires on its own.
        let since_ms = operations.refusal_round_started_at_ms?;
        let schedule: RefusalFallbackSchedule =
            serde_json::from_value(operations.refusal_schedule.clone()?).ok()?;
        let RefusalFallbackPhase::Fallback { remaining } = schedule.phase else {
            return None;
        };
        let model = model?;
        if remaining == 0
            || model.provider.is_empty()
            || model.model.is_empty()
            || model.provider != schedule.source.provider_module_id
            || model.model != schedule.source.model_id
            || model.provider != schedule.fallback.provider_module_id
            || schedule.source.model_id == schedule.fallback.model_id
            || schedule.fallback.model_id.is_empty()
            || schedule.round_view.is_some_and(|version| {
                version
                    != operations
                        .view_applied
                        .as_ref()
                        .map_or(0, |view| view.view.version)
            })
        {
            return None;
        }
        let mut resolved_credential = None;
        if let (Some(account), Some(run)) = (&schedule.round_account, &operations.run) {
            let selection = run.refrozen_auth.as_ref().or_else(|| {
                run.start
                    .as_ref()
                    .and_then(|start| start.auth_selection.as_ref())
            });
            if let Ok(selection) = selection
                .cloned()
                .map(serde_json::from_value::<AuthSelection>)
                .transpose()
            {
                match selection.and_then(|selection| {
                    Some((selection.account_ref?, selection.resolved_credential_id))
                }) {
                    Some((current, credential)) => {
                        if !broca_records::account_identity::same_account(account, &current) {
                            return None;
                        }
                        resolved_credential = credential;
                    }
                    None if live && broca_session_loop::freeze::run_goes_on(operations) => {
                        return None
                    }
                    None => {}
                }
            }
        }
        Some(Self {
            provider: model.provider.clone(),
            source: schedule.source.model_id,
            target: schedule.fallback.model_id,
            since_ms,
            idle_deadline_ms: schedule
                .idle_since_ms
                .zip(schedule.idle_ttl_ms)
                .map(|(since, ttl)| since.saturating_add(ttl)),
            expires_ms: schedule.updated_at_ms.map(|updated| {
                updated.saturating_add(broca_core::refusal_fallback::IDLE_EXPIRY_MS)
            }),
            category: schedule.category,
            remaining,
            account: schedule.round_account,
            resolved_credential,
            live: live && broca_session_loop::freeze::run_goes_on(operations),
        })
    }

    pub(super) fn at(&self, now_ms: u64, executor: &dyn RunExecutor) -> Option<HeadFallback> {
        if self.idle_deadline_ms.is_some_and(|end| now_ms > end)
            || self.expires_ms.is_some_and(|end| now_ms > end)
            || executor.fallback_round_ended(
                &self.provider,
                self.account.as_deref(),
                self.resolved_credential.as_deref(),
                self.live,
            )
        {
            return None;
        }
        let mut fact = HeadFallback::new(
            format!("{}/{}", self.provider, self.source),
            format!("{}/{}", self.provider, self.target),
            self.since_ms,
            if self.idle_deadline_ms.is_some() {
                "idle"
            } else {
                "probe"
            },
        )
        .with_remaining_replies(self.remaining);
        fact.until_ms = self.idle_deadline_ms;
        fact.category.clone_from(&self.category);
        if fact.check().is_err() {
            fact.category = None;
            fact.check().ok()?;
        }
        Some(fact)
    }
}

impl HeldBytes for Round {
    fn heap_bytes(&self) -> usize {
        self.provider.heap_bytes()
            + self.source.heap_bytes()
            + self.target.heap_bytes()
            + self.category.heap_bytes()
            + self.account.heap_bytes()
            + self.resolved_credential.heap_bytes()
    }
}
