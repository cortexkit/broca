//! Evidence that Routing priced a run's first model request.

use super::RunBudget;
use serde::{Deserialize, Serialize};
use serde_json::Value;

const MEMBER: &str = "first_step_grant";

/// Kept only in the stored auth selection, not in the sign-in projected on public surfaces.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FirstStepGrant {
    pub hold_id: String,
    pub issuer: String,
    pub first_step_nanos: u64,
    pub request_input_tokens: u64,
    pub service_tier: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_credential: Option<String>,
}

impl FirstStepGrant {
    pub fn from_selection(selection: &Value) -> Option<Self> {
        let grant: Self = serde_json::from_value(selection.get(MEMBER)?.clone()).ok()?;
        (grant.request_input_tokens > 0
            && valid_id(&grant.hold_id)
            && valid_id(&grant.issuer)
            && valid_id(&grant.service_tier)
            && grant.cache_credential.as_deref().is_none_or(valid_id))
        .then_some(grant)
    }

    pub fn store_in(&self, selection: &mut Value) {
        if let Some(members) = selection.as_object_mut() {
            members.insert(MEMBER.to_owned(), serde_json::json!(self));
        }
    }

    pub fn selection_value(
        selection: &broca_records::record::AuthSelection,
        budget: Option<&RunBudget>,
        render_config: &Value,
    ) -> Result<Value, serde_json::Error> {
        let mut value = serde_json::to_value(selection)?;
        if let Some(mut grant) =
            budget.and_then(|budget| budget.take_first_step_grant(&selection.credential_id))
        {
            grant.service_tier = broca_protocol::frozen_service_tier(render_config).to_owned();
            grant.store_in(&mut value);
        }
        Ok(value)
    }

    pub(crate) fn requires_extension(&self, input_tokens: u64, credential: &str) -> bool {
        input_tokens > self.request_input_tokens.saturating_mul(2)
            || self
                .cache_credential
                .as_deref()
                .is_some_and(|cached| cached != credential)
    }
}

fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && !id.chars().any(char::is_control)
}

impl RunBudget {
    pub fn granted_first_step(&self, credential: &str, grant: FirstStepGrant) {
        let mut state = self.state.lock().unwrap();
        state.hold_id = Some(grant.hold_id.clone());
        state.hold_issuer = Some(grant.issuer.clone());
        state.reopen = false;
        state.first_step = Some((credential.to_owned(), grant));
    }

    pub(crate) fn has_first_step_grant(&self, credential: &str) -> bool {
        self.state
            .lock()
            .unwrap()
            .first_step
            .as_ref()
            .is_some_and(|(key, _)| key == credential)
    }

    fn take_first_step_grant(&self, credential: &str) -> Option<FirstStepGrant> {
        self.state
            .lock()
            .unwrap()
            .first_step
            .take_if(|(key, _)| key == credential)
            .map(|(_, grant)| grant)
    }

    /// Keep a recovered hold as a cleanup target, but do not spend against it until lookup.
    pub(crate) fn unverified_first_step_hold(&self, hold_id: &str, issuer: &str) {
        let mut state = self.state.lock().unwrap();
        if state.hold_id.is_none() {
            state.hold_id = Some(hold_id.to_owned());
            state.hold_issuer = Some(issuer.to_owned());
            state.reopen = true;
        }
    }

    /// An end before a first dispatch can return its exact recorded hold without opening another.
    pub fn recover_unused_first_step_hold(&self, run: &broca_session_store::fold::operations::Run) {
        if let Some((hold_id, issuer)) = FirstStepGrant::unused_hold(run) {
            self.unverified_first_step_hold(hold_id, issuer);
        }
    }

    /// Recover cleanup evidence from a retired placement's own auth record.
    pub fn recover_placement_hold(&self, selection: &Value) {
        if let Some((hold_id, issuer)) = cleanup_target(selection) {
            self.unverified_first_step_hold(hold_id, issuer);
        }
    }
}

impl FirstStepGrant {
    pub fn unused_hold(run: &broca_session_store::fold::operations::Run) -> Option<(&str, &str)> {
        if run.provider_call_started || run.completed_steps != 0 || run.model_placement().is_some()
        {
            return None;
        }
        let selection = run
            .refrozen_auth
            .as_ref()
            .or_else(|| run.start.as_ref()?.auth_selection.as_ref())?;
        cleanup_target(selection)
    }
}

fn cleanup_target(selection: &Value) -> Option<(&str, &str)> {
    let grant = selection.get(MEMBER)?;
    // Returning a reservation won't spend against it, even if its quote cannot be read.
    let hold_id = grant.get("hold_id")?.as_str()?;
    let issuer = grant.get("issuer")?.as_str()?;
    (valid_id(hold_id) && valid_id(issuer)).then_some((hold_id, issuer))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_step_grant_records_the_applied_level_not_the_provider_body_value() {
        use crate::spend_limit::approval_test_owner::{Tracker, HOLD, ISSUER};
        use std::sync::Arc;

        let selection =
            serde_json::from_value(serde_json::json!({"credential_id": "paid"})).unwrap();
        for (render, expected) in [
            (
                serde_json::json!({"service_tier": "priority", "service_tier_applied": "fast"}),
                "fast",
            ),
            (
                serde_json::json!({"service_tier_requested": "ultrafast", "service_tier_applied": "standard"}),
                "standard",
            ),
            (
                serde_json::json!({"service_tier_applied": "ultrafast"}),
                "ultrafast",
            ),
        ] {
            let budget = Arc::new(Tracker::default()).budget();
            budget.granted_first_step(
                "paid",
                FirstStepGrant {
                    hold_id: HOLD.into(),
                    issuer: ISSUER.into(),
                    first_step_nanos: 100,
                    request_input_tokens: 80,
                    service_tier: String::new(),
                    cache_credential: None,
                },
            );
            let recorded =
                FirstStepGrant::selection_value(&selection, Some(&budget), &render).unwrap();
            assert_eq!(
                FirstStepGrant::from_selection(&recorded)
                    .unwrap()
                    .service_tier,
                expected
            );
        }
    }

    #[test]
    fn first_step_grant_does_not_change_the_decoded_sign_in() {
        let mut record = serde_json::json!({"credential_id": "apikey:paid"});
        let decode =
            |value| serde_json::from_value::<broca_records::record::AuthSelection>(value).unwrap();
        let original = decode(record.clone());
        let grant = FirstStepGrant {
            hold_id: "hold".into(),
            issuer: "tracker".into(),
            first_step_nanos: 700,
            request_input_tokens: 100,
            service_tier: "fast".into(),
            cache_credential: Some("apikey:paid".into()),
        };
        grant.store_in(&mut record);
        assert_eq!(decode(record.clone()), original);
        assert!(FirstStepGrant::from_selection(&record).is_some_and(|saved| saved == grant));
        record[MEMBER]["request_input_tokens"] = 0.into();
        assert!(FirstStepGrant::from_selection(&record).is_none());
        assert_eq!(decode(record), original);
    }

    #[test]
    fn first_step_grant_extends_only_for_growth_or_a_misdirected_cache_hint() {
        let grant = FirstStepGrant {
            hold_id: "hold".into(),
            issuer: "tracker".into(),
            first_step_nanos: 700,
            request_input_tokens: 100,
            service_tier: "standard".into(),
            cache_credential: Some("apikey:warm".into()),
        };
        assert!(!grant.requires_extension(200, "apikey:warm"));
        assert!(grant.requires_extension(201, "apikey:warm"));
        assert!(grant.requires_extension(100, "apikey:cold"));
    }
}
