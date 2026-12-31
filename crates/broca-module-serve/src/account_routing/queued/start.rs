//! A grant may wait behind the vault, setup writes and the actor's mailbox.
//! Check the start that actually reached the writer, not the earlier proposal.

use super::{scope_continues, BindIdentity, Pending, QueuedGrantProof, SessionScope};
use broca_session_loop::{shared::QueuedStartCheck, Parts};
use broca_session_store::record::RunStart;
use serde::Deserialize;

pub(super) struct Selection {
    pub credential: String,
    pub decision: broca_records::record::AccountDecision,
    pub level: Option<String>,
}

impl QueuedStartCheck for QueuedGrantProof {
    fn valid_until_ms(
        &self,
        bind: &BindIdentity,
        pending: &Pending,
        start: &RunStart,
        parts: &dyn Parts,
    ) -> Option<u64> {
        let pick = self.selected.as_deref()?;
        let id = start.submission_id.as_deref()?;
        if id != pending.submission_id
            || id.strip_prefix("sub-")? != start.run_id
            || start.send_id.as_deref()? != pending.send_id.as_deref()?
            || !self.matches(bind, id, pending.account_question.as_deref()?)
        {
            return None;
        }
        let frozen = broca_session_loop::run::run_frozen_facts(start, parts).ok()?;
        let level = broca_protocol::frozen_applied_service_tier(&frozen.frozen_render_config)?;
        let saved = self
            .question
            .validated(id, frozen.frozen_render_config["wire_mode"].is_string())
            .ok()?;
        let scope = start
            .scope
            .as_ref()
            .map(SessionScope::deserialize)
            .transpose()
            .ok()?;
        let provider = start
            .run_choices
            .as_ref()?
            .get("config")?
            .get("served_provider");
        let provider = match provider {
            Some(value) => value.as_str()?,
            None => &start.model.provider_module_id,
        };
        let auth = frozen.auth_selection?;
        if !scope_continues(saved.scope.as_ref(), scope.as_ref())
            || provider != saved.provider
            || start.model.model_id != saved.model
            || level != pick.level.as_deref().unwrap_or("standard")
            || auth.credential_id != pick.credential
            || auth.resolved_credential_id.as_deref()? != pick.credential
            || auth.auth_method.as_deref()? != saved.admission.auth_method.as_token()
            || auth.account_decision.as_ref()? != &pick.decision
        {
            return None;
        }
        Some(
            self.admission_end_ms
                .min(self.hold_end_ms.unwrap_or(u64::MAX)),
        )
    }
}
