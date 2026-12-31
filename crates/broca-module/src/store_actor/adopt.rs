use super::*;
use crate::adopt::{self, transient as adopt_transient, AdoptError};
use crate::serve::ServeError;
use broca_session_store::{
    idindex::IdKind,
    record::{SessionAdopted, SessionOpening},
};
use cortexkit_role_llm_runner::adopt::{AdoptReply, AdoptRequest};

impl<B: SessionBackend + Send + Sync + 'static> StoreActor<B> {
    pub(super) async fn adopt_session(
        &mut self,
        request: AdoptRequest,
        principal: Option<broca_protocol::BindPrincipal>,
        scope: broca_protocol::SendScope,
        opening: Option<adopt::OpeningPlan>,
        output_refs: bool,
    ) -> Result<AdoptReply, AdoptError> {
        let recorded = !self.empty();
        let mut ownership = self.ownership().map_err(ServeError::Transient)?;
        if !recorded {
            ownership.reservation = self
                .scope_reservation()
                .await
                .map_err(ServeError::Transient)?;
        }
        let operations = self.session.operations();
        let import_generation = operations.pending_import_generation();
        let scope_for_open = adopt::scope_for_open(
            &ownership,
            principal.as_ref(),
            &scope,
            recorded,
            import_generation,
        )?;
        if let Some(expected) = opening.as_ref().and_then(|plan| plan.import_generation) {
            if operations.imported_ids.as_ref().map(|ids| ids.generation) != Some(expected) {
                return Err(ServeError::Transient(
                    "the imported chat changed during plan admission".into(),
                )
                .into());
            }
        }
        if request.send_id.is_empty() {
            return Err(ServeError::InvalidParams {
                field: "send_id".into(),
                message: "an adoption requires a non-empty send_id".into(),
            }
            .into());
        }
        let identity = adopt::plan_identity(&request)?;
        let request_plan_digest = adopt::request_plan_digest(&request);
        let policy = request.retention_policy.as_ref().map(adopt::policy_value);
        let found = self
            .session
            .find_id(IdKind::AdoptSendId, &request.send_id)
            .await
            .map_err(|error| adopt_transient(&self.key, "read its adoption receipt", error))?;
        if let Some((_, Record::SessionAdopted(earlier))) = found.first() {
            let differing = if earlier
                .request_plan_digest
                .as_ref()
                .map_or(earlier.plan_identity != identity, |digest| {
                    digest != &request_plan_digest
                }) {
                Some("plan")
            } else if earlier.retention_policy != policy {
                Some("retention_policy")
            } else {
                None
            };
            if let Some(differing) = differing {
                return Err(ServeError::SendIdReuse {
                    differing: differing.into(),
                }
                .into());
            }
            return Ok(self.adoption_reply(earlier));
        }
        adopt::check_output_refs(&request, output_refs)?;
        cortexkit_role_llm_runner::attribution::check_plan(&request.plan, &[] as &[&str])
            .map_err(|field| ServeError::PlanRefused(broca_fetch_plan::Refusal::invalid(field)))?;
        let frozen = self.frozen_manifest().map_err(ServeError::Transient)?;
        let opening = match (scope_for_open, opening) {
            (Some(scope), Some(plan)) if scope.import_generation == plan.import_generation => {
                if import_generation.is_some() {
                    if self.harness_frozen() {
                        return Err(ServeError::HarnessFrozen.into());
                    }
                    if self.run.is_some() || !self.session.operations().queue.is_empty() {
                        return Err(ServeError::Transient(
                            "the import's first send is pending".into(),
                        )
                        .into());
                    }
                    let selection = broca_core::head::manifest_selection(&plan.value);
                    let (provider, model, variant) =
                        selection.as_ref().map_or(("", "", None), |m| {
                            (m.provider.as_str(), m.model.as_str(), m.variant.as_deref())
                        });
                    self.check_import_selection(provider, model, variant, Some(&plan.value))
                        .await
                        .map_err(|error| match error {
                            SendOutcome::MoveModelMismatch(detail) => {
                                ServeError::MoveModelMismatch(detail)
                            }
                            other => {
                                adopt_transient(&self.key, "check the imported selection", other)
                            }
                        })?;
                }
                Some((scope.value, plan.value))
            }
            (Some(_), _) => {
                return Err(ServeError::Transient(
                    "the session changed while its plan was checked; retry the adoption".into(),
                )
                .into())
            }
            (None, _) => {
                crate::plan_change::later_send_plan(
                    frozen.as_ref().map(|plan| plan.plan_identity.as_str()),
                    self.refreshed_identities(),
                    &identity,
                )
                .map_err(ServeError::PlanRefused)?;
                None
            }
        };
        self.admit_policy(principal.as_ref(), request.retention_policy.as_ref())
            .map_err(|outcome| match outcome {
                SendOutcome::ScopeRefused(refusal) => ServeError::ScopeRefused(refusal),
                SendOutcome::RetentionRefused(refusal) => ServeError::RetentionRefused(refusal),
                other => adopt_transient(&self.key, "admit its retention policy", other),
            })?;
        let opening = if let Some((scope, manifest)) = opening {
            if service_tier::manifest_has_tier(&manifest) {
                self.require_tier_floor()
                    .await
                    .map_err(|error| ServeError::Transient(error.into()))?;
            }
            let mut setup = Vec::new();
            let manifest =
                broca_session_loop::run::manifest_parts(&manifest, &mut self.parts, &mut setup)
                    .map_err(|error| adopt_transient(&self.key, "prepare its plan", error))?
                    .ok_or_else(|| {
                        adopt_transient(&self.key, "prepare its plan", "missing manifest facts")
                    })?;
            Some(SessionOpening {
                import_generation,
                principal: serde_json::to_value(
                    principal.expect("adopt requires an attested principal"),
                )
                .expect("a principal encodes"),
                scope: serde_json::to_value(scope).expect("a scope encodes"),
                setup,
                manifest,
            })
        } else {
            None
        };
        let at_ms = self
            .retention_clock
            .as_ref()
            .map_or_else(|| (self.now_ms)(), |clock| clock.now_ms());
        let receipt = Box::new(SessionAdopted {
            send_id: request.send_id,
            plan_identity: identity,
            last_ordinal: crate::chat_border::Served::of(&self.session).last_ordinal(),
            opening,
            retention_policy: policy,
            at_ms: Some(at_ms),
            request_plan_digest: Some(request_plan_digest),
        });
        let reply = self.adoption_reply(&receipt);
        self.append_own(Record::SessionAdopted(receipt))
            .await
            .map_err(|error| adopt_transient(&self.key, "commit its adoption", error))?;
        Ok(reply)
    }

    /// The answer to the adoption `receipt` records, with the chat's newest message. The receipt
    /// holds the session's own, because one that opens a session says that it has none. The chat
    /// then ended with its earlier parts.
    fn adoption_reply(&self, receipt: &SessionAdopted) -> AdoptReply {
        let mut reply = adopt::reply(receipt);
        let border = || self.session.border().map(|border| border.ordinal);
        reply.last_ordinal = reply.last_ordinal.or_else(border);
        reply
    }
}
