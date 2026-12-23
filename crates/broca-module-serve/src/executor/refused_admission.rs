//! A spending limit can block a new run or a run resuming after an account move. Either
//! way, the pause must preserve the exact request for routing to reconsider after approval.
//! If it cannot be recorded, refuse admission rather than create an unusable pause.

use broca_catalog::CatalogSnapshot;
use broca_core::{AccountSelectionRefusal, RunError};
use broca_module_serve::account_routing::RefusedAdmission;
use broca_provider::wire::FrozenRenderConfig;
use broca_session_store::record::RoutingAdmission;
use serde_json::Value;

/// The refused request and routing's refusal, until the run's render config is known.
pub(super) struct Refused {
    request: Box<RefusedAdmission>,
    refusal: AccountSelectionRefusal,
}

impl Refused {
    pub(super) fn new(request: Box<RefusedAdmission>, refusal: AccountSelectionRefusal) -> Self {
        Self { request, refusal }
    }

    /// The pause's record of the request for `run_id`, whose run renders with `render`, the
    /// frozen render config of `model` on catalog provider `provider`. `list` is the model list
    /// that config may still be read against.
    pub(super) fn record(
        self,
        run_id: &str,
        render: &Value,
        list: Option<&CatalogSnapshot>,
        provider: &str,
        model: &str,
    ) -> Result<Box<RoutingAdmission>, RunError> {
        let frozen = serde_json::from_value::<FrozenRenderConfig>(render.clone()).ok();
        let wire_mode_present = frozen
            .as_ref()
            .is_some_and(|frozen| frozen.wire_mode.is_some());
        let base = frozen
            .as_ref()
            .and_then(|frozen| base_wire_model_id(frozen, list?, provider, model));
        match self.request.into_record(run_id, base, wire_mode_present) {
            Ok(record) => Ok(Box::new(record)),
            Err(error) => {
                tracing::error!(target: "accounts", run_id, %error,
                    "routing refused at a spending limit, and the refused request can't be kept");
                Err(RunError::AccountSelectionRefused(self.refusal))
            }
        }
    }
}

/// Some providers use a different model id for Fast. Save the base id only if the catalog
/// still maps that speed to the exact id the run froze. Otherwise a downgrade must wait.
fn base_wire_model_id(
    frozen: &FrozenRenderConfig,
    catalog: &CatalogSnapshot,
    provider: &str,
    model: &str,
) -> Option<String> {
    let mode = frozen.wire_mode.as_deref()?;
    if catalog.mode_wire_ids(provider, model).get(mode) != Some(&frozen.wire_model_id) {
        return None;
    }
    let (_, spec) = catalog.model_for_serving(provider, model)?;
    (spec.id != frozen.wire_model_id).then_some(spec.id)
}
