//! A current spending refusal can place the send, but cannot start any model or tool work.

use std::{fmt, sync::Arc};

use broca_core::AccountSelectionRefusal;
use broca_protocol::{BindIdentity, SpendLimitReached};
use broca_session_loop::shared::QueuedStartCheck;
use broca_session_store::record::{
    AccountQuestion, InvalidRoutingAdmission, RoutingAdmission, SpendLimitDisposition,
    SpendLimitPause, SpendLimitQuestion,
};
use serde::Deserialize as _;

use super::PreparedQuestion;
use crate::account_routing::{RefusedAdmission, SPEND_LIMIT_REACHED};

mod check;

/// Evidence of a spending refusal for the current saved question, not an account selection.
pub struct QueuedSpendLimitProof(SpendingRefusal);

struct SpendingRefusal {
    bind: BindIdentity,
    submission_id: String,
    run_id: String,
    question: AccountQuestion,
    pause: Box<SpendLimitPause>,
}

impl fmt::Debug for QueuedSpendLimitProof {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("QueuedSpendLimitProof([redacted])")
    }
}

impl QueuedSpendLimitProof {
    pub(super) fn from_confirmed_refusal(
        bind: &BindIdentity,
        submission_id: &str,
        run_id: &str,
        prepared: &PreparedQuestion,
        refusal: &AccountSelectionRefusal,
    ) -> Option<Self> {
        if refusal.routing_code != SPEND_LIMIT_REACHED
            || prepared.checked.admission.params.card_never()
        {
            return None;
        }
        let detail = SpendLimitReached::deserialize(refusal.routing_detail.as_deref()?).ok()?;
        let SpendLimitDisposition::Pause(pause) =
            SpendLimitDisposition::from_answer(detail, || {
                (
                    prepared.checked.admission.params.admission_id.clone(),
                    SpendLimitQuestion::RoutingAdmission,
                )
            })
        else {
            return None;
        };
        Some(Self(SpendingRefusal {
            bind: bind.clone(),
            submission_id: submission_id.into(),
            run_id: run_id.into(),
            question: prepared.question.clone(),
            pause,
        }))
    }

    /// Prepare a pause and the actor's one-start check, using only the question routing answered.
    /// `wire_mode_present` describes the frozen render, not the routing request.
    pub fn prepare(
        self,
        wire_mode_present: bool,
    ) -> Result<
        (SpendLimitPause, RoutingAdmission, Arc<dyn QueuedStartCheck>),
        InvalidRoutingAdmission,
    > {
        let proof = self.0;
        let saved = proof
            .question
            .validated(&proof.submission_id, wire_mode_present)
            .map_err(|_| InvalidRoutingAdmission)?
            .admission;
        let evidence = RefusedAdmission::new(
            saved.params_json(),
            saved.auth_method,
            saved.conversation_key_source,
            saved.pinned_credential_id,
        )
        .into_record(
            &saved.params.admission_id,
            saved.base_wire_model_id,
            wire_mode_present,
        )?;
        let pause = (*proof.pause).clone();
        Ok((pause, evidence, Arc::new(proof)))
    }
}
