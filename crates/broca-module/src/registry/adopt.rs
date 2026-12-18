use super::*;
use crate::adopt::{self, AdoptError};
use crate::serve::ServeError;
use broca_records::{record::PlanManifest, session_storage::StorageClass};
use cortexkit_role_llm_runner::adopt::{AdoptReply, AdoptRequest};

impl LineageRegistry {
    pub(crate) async fn adopt_open_scope(
        &self,
        key: &LineageKey,
        principal: Option<&broca_protocol::BindPrincipal>,
        scope: &broca_protocol::SendScope,
    ) -> Result<Option<broca_protocol::SessionScope>, AdoptError> {
        self.check_move(key, true).map_err(ServeError::from)?;
        let checks = self
            .durable_ownership_checks(key)
            .await
            .map_err(ServeError::from)?;
        let mut ownership = checks.owner;
        let recorded = ownership.episodes > 0 || checks.first_plan_identity.is_some();
        if !recorded {
            ownership.reservation = self
                .scope_reservation(key)
                .await
                .map_err(ServeError::Transient)?;
        }
        adopt::scope_for_open(&ownership, principal, scope, recorded)
    }

    pub(crate) async fn route_adopt(
        &self,
        key: &LineageKey,
        principal: Option<broca_protocol::BindPrincipal>,
        scope: broca_protocol::SendScope,
        request: AdoptRequest,
        opening: Option<Arc<PlanManifest>>,
        output_refs: bool,
    ) -> Result<AdoptReply, AdoptError> {
        use crate::actor::LineageCmd;
        self.check_move(key, true).map_err(ServeError::from)?;
        self.check_expired(key, None)
            .await
            .map_err(ServeError::from)?;
        loop {
            if opening.is_some() {
                let class = request
                    .retention_policy
                    .as_ref()
                    .map_or(StorageClass::Ordinary, crate::retention::policy::class_for);
                self.inner
                    .store_eligible
                    .lock()
                    .unwrap()
                    .insert(key.clone(), StoreCreation::Placed(class));
            } else if self.store_holding(key).map_err(ServeError::from)?.is_none() {
                return Err(
                    ServeError::PlanRefused(broca_fetch_plan::Refusal::PlanDrift {
                        frozen: None,
                        sent: adopt::plan_identity(&request)?,
                    })
                    .into(),
                );
            }
            let handle = self.actor_for(key).await;
            if opening.is_some() {
                self.inner.store_eligible.lock().unwrap().remove(key);
            }
            let handle = handle.map_err(ServeError::from)?;
            let (reply, rx) = tokio::sync::oneshot::channel();
            let command = LineageCmd::SessionAdopt {
                request: Box::new(request.clone()),
                principal: principal.clone(),
                scope: Box::new(scope.clone()),
                opening: opening.clone(),
                output_refs,
                reply,
            };
            if handle.send(command).await.is_ok() {
                if let Ok(result) = rx.await {
                    return result;
                }
            }
        }
    }
}
