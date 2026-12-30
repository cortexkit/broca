use broca_protocol::{BindPrincipal, SendScope};
use broca_store::system_one::BatchScope;
use cortexkit_llm_tools::classify;
use cortexkit_role_classifier::errors::{ErrorClass, Refusal, RefusalDetail};
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};

pub(super) struct Admission {
    pub scope: BatchScope,
    pub batch_id: String,
    /// The id an earlier version stored this call's answer under; see [`CallId::earlier`].
    pub earlier_batch_id: Option<String>,
    pub args_digest: String,
    /// The batch request. Its first member is the `batch_id`.
    pub params: String,
    pub routing_consumer: Option<String>,
}

impl Admission {
    /// Go on under `batch_id`, the id this call is already recorded under.
    pub fn continue_as(&mut self, batch_id: String) {
        self.params = self.params.replacen(&self.batch_id, &batch_id, 1);
        self.batch_id = batch_id;
    }

    pub fn model(&self) -> Option<String> {
        #[derive(Deserialize)]
        struct Model {
            model: Option<String>,
        }
        serde_json::from_str::<Model>(&self.params)
            .expect("admitted model-tool parameters decode")
            .model
    }
}

#[derive(Deserialize)]
struct RawArguments<'a> {
    #[serde(borrow)]
    questions: &'a RawValue,
    #[serde(borrow)]
    item: &'a RawValue,
    #[serde(borrow)]
    max_cost_usd: &'a RawValue,
}

pub(super) fn refusal(code: &str, message: impl Into<String>) -> Refusal {
    Refusal::new(code, message).with_detail(RefusalDetail::new(ErrorClass::Permanent))
}

pub(super) fn hash(value: &Value) -> String {
    let bytes = serde_jcs::to_vec(value).expect("JSON values have a canonical encoding");
    format!("{:x}", Sha256::digest(bytes))
}

/// Scope admission precedes argument decoding so an invalid carrier scope cannot reach
/// argument, catalog or storage admission.
pub(super) fn admit(
    principal: Option<&BindPrincipal>,
    scope: &SendScope,
    arguments: &RawValue,
    call_key: Option<&str>,
) -> Result<Admission, Refusal> {
    let (scope, stamped) = admit_scope(principal, scope)?;
    let value: Value = serde_json::from_str(arguments.get())
        .map_err(|error| Refusal::invalid_params("arguments", error.to_string()))?;
    let object = value
        .as_object()
        .ok_or_else(|| Refusal::invalid_params("arguments", "arguments must be an object"))?;
    for field in object.keys() {
        if !["model", "questions", "item", "max_cost_usd"].contains(&field.as_str()) {
            return Err(Refusal::invalid_params(
                field,
                format!("unknown argument {field}"),
            ));
        }
    }
    if object.get("model").is_some_and(|model| !model.is_string()) {
        return Err(Refusal::invalid_params(
            "model",
            "model must be a string when supplied",
        ));
    }
    if !object.get("max_cost_usd").is_some_and(Value::is_number) {
        return Err(Refusal::invalid_params(
            "max_cost_usd",
            "max_cost_usd is a required non-negative number",
        ));
    }
    let request: classify::Request = serde_json::from_str(arguments.get())
        .map_err(|e| Refusal::invalid_params("arguments", e.to_string()))?;
    classify::validate_request_with_image_references(&request).map_err(|e| match e {
        cortexkit_llm_tools::ValidationError::Role(refusal) => refusal,
        cortexkit_llm_tools::ValidationError::NegativeCost { field } => {
            Refusal::invalid_params(field, "cost must not be negative")
        }
        other => Refusal::invalid_params("arguments", other.to_string()),
    })?;
    let id = call_id(principal, stamped, call_key)?;
    let batch_id = id.key;
    let args_digest = hash(&value);
    let raw: RawArguments<'_> = serde_json::from_str(arguments.get())
        .expect("validated arguments have their required fields");
    // JSON Canonicalization Scheme (JCS) defines replay identity, not the provider payload. Preserve question order and
    // structured state JSON exactly as the caller supplied them.
    let params = format!(
        "{{\"batch_id\":{},\"model\":{},\"questions\":{},\"items\":[{}],\"max_cost_usd\":{}}}",
        serde_json::to_string(&batch_id).expect("batch id encodes"),
        serde_json::to_string(&request.model).expect("model encodes"),
        raw.questions.get(),
        raw.item.get(),
        raw.max_cost_usd.get(),
    );
    let routing_consumer = request
        .model
        .is_none()
        .then(|| scoped_consumer(crate::system_one::ROUTING_CONSUMER_ROOT, principal, &scope));
    Ok(Admission {
        scope,
        batch_id,
        earlier_batch_id: id.earlier,
        args_digest,
        params,
        routing_consumer,
    })
}

/// Routing policy follows the caller and kind of the daemon-stamped scope, not the arguments.
pub(super) fn scoped_consumer(
    root: &str,
    principal: Option<&BindPrincipal>,
    scope: &BatchScope,
) -> String {
    let caller = match principal {
        Some(BindPrincipal::Reserved { module_id }) => module_id.as_str(),
        _ => "direct",
    };
    let kind = match scope {
        BatchScope::Flow { .. } => "flow",
        BatchScope::Run { .. } => "run",
    };
    format!("{root}.{caller}.{kind}")
}

/// The scope a model tool call is attributed to, from the daemon's stamp on its route, and the
/// stamp itself. A run or flow scope is required; Basal may call only from a flow, or from a
/// program run linked to its parent scope.
pub(super) fn admit_scope<'a>(
    principal: Option<&BindPrincipal>,
    scope: &'a SendScope,
) -> Result<(BatchScope, &'a broca_protocol::SessionScope), Refusal> {
    let stamp = match scope {
        SendScope::Stamped(bind) => Some(&bind.scope),
        _ => None,
    };
    if broca_core::scope_admission::is_flow_only(principal)
        && stamp.and_then(|s| s.flow_id.as_ref()).is_none()
    {
        let SendScope::Stamped(bind) = scope else {
            return Err(basal_scope_required());
        };
        if !bind.owner_authorized
            || bind.kind != broca_protocol::ScopeKind::Ephemeral
            || bind.scope.agent_id.is_none()
            || bind.scope.run_id.is_none()
        {
            return Err(basal_scope_required());
        }
        let Some(parent) = &bind.parent else {
            return Err(basal_scope_required());
        };
        match bind.parent_state {
            Some(broca_protocol::ParentState::Linked) => {}
            Some(broca_protocol::ParentState::Pending) => {
                return Err(Refusal::new(
                    "parent_scope_pending",
                    format!(
                        "Basal program parent scope {} owned by {} at epoch {} has not synced with the daemon",
                        parent.scope_ref,
                        parent.owner.as_owner_string(),
                        parent.scope_epoch,
                    ),
                )
                .with_detail(RefusalDetail::new(ErrorClass::Transient)));
            }
            _ => return Err(basal_scope_required()),
        }
    }
    let stamped = stamp.ok_or_else(|| {
        refusal(
            "scope_required",
            "model tools require a daemon-stamped run or flow scope",
        )
    })?;
    let scope = if let Some(flow_id) = &stamped.flow_id {
        BatchScope::Flow {
            flow_id: flow_id.clone(),
        }
    } else if let (Some(agent_id), Some(run_id)) = (&stamped.agent_id, &stamped.run_id) {
        BatchScope::Run {
            agent_id: agent_id.clone(),
            run_id: run_id.clone(),
        }
    } else {
        return Err(refusal(
            "scope_required",
            "model tools require a daemon-stamped agent and run or flow",
        ));
    };
    Ok((scope, stamped))
}

/// Where a call's record is stored.
pub(super) struct CallId {
    /// The key it is stored under.
    pub key: String,
    /// Whether the call has a key of its own. One without a `call_key` gets a random key and is
    /// never replayed.
    pub keyed: bool,
    /// For a flow's call, the key with the scope's epoch in it. Versions before the epoch left
    /// the key stored the answer there, and a repeat must find it rather than pay again. No new
    /// record is made under it and a record is kept seven days, so this can go once every
    /// installation has run a version without it for a week.
    pub earlier: Option<String>,
}

/// A keyed call's key hashes the caller, the stamp's owner and scope, and the `call_key`, so one
/// caller's key can never name another's record. A run's key hashes the scope's epoch too. A
/// flow's doesn't: Automations raises the epoch of every flow with each new connection to the
/// daemon and then repeats the calls that were out, and such a repeat is the same call. Its
/// `call_key` already names the flow's run.
pub(super) fn call_id(
    principal: Option<&BindPrincipal>,
    stamped: &broca_protocol::SessionScope,
    call_key: Option<&str>,
) -> Result<CallId, Refusal> {
    let Some(call_key) = call_key else {
        let mut random = [0u8; 32];
        getrandom::fill(&mut random)
            .map_err(|_| crate::system_one::internal_refusal("cannot generate a fresh batch id"))?;
        return Ok(CallId {
            key: random.iter().map(|byte| format!("{byte:02x}")).collect(),
            keyed: false,
            earlier: None,
        });
    };
    let principal = principal.ok_or_else(|| {
        refusal(
            "scope_required",
            "a keyed model tool requires a stamped caller principal",
        )
    })?;
    let mut identity = json!({
        "principal": principal.as_owner_string(),
        "owner": stamped.owner.as_owner_string(),
        "scope_ref": stamped.scope_ref,
        "call_key": call_key,
    });
    let without_epoch = hash(&identity);
    identity["scope_epoch"] = json!(stamped.scope_epoch);
    let with_epoch = hash(&identity);
    let (key, earlier) = if stamped.flow_id.is_some() {
        (without_epoch, Some(with_epoch))
    } else {
        (with_epoch, None)
    };
    Ok(CallId {
        key,
        keyed: true,
        earlier,
    })
}

fn basal_scope_required() -> Refusal {
    refusal(
        "flow_scope_required",
        "Basal model tools require a daemon-stamped flow or an authorized ephemeral program run with a linked parent scope",
    )
}

#[cfg(test)]
mod contract03_tests {
    use super::*;

    #[test]
    fn llm_classify_admits_an_unpinned_request_for_routing() {
        let principal = broca_protocol::BindPrincipal::Reserved {
            module_id: "owner".into(),
        };
        let scope = broca_protocol::SendScope::Stamped(broca_protocol::BindScope {
            scope: broca_protocol::SessionScope {
                owner: principal.clone(),
                agent_id_frozen: false,
                scope_ref: "run".into(),
                scope_epoch: 1,
                flow_id: None,
                sender: None,
                agent_id: Some("agent".into()),
                run_id: Some("run".into()),
            },
            owner_authorized: true,
            kind: broca_protocol::ScopeKind::Head,
            parent: None,
            parent_state: None,
        });
        let arguments = serde_json::value::to_raw_value(&serde_json::json!({"item":{"state":"invented"},"questions":{"q":{"type":"noul","instructions":"true?"}},"max_cost_usd":1.0})).unwrap();
        let admitted = admit(Some(&principal), &scope, &arguments, Some("missing-model"))
            .expect("unpinned tool call is admitted for routing");
        assert!(admitted.model().is_none());
        assert_eq!(
            admitted.routing_consumer.as_deref(),
            Some("broca.classifier.owner.run")
        );
    }
}

#[cfg(test)]
mod key_tests {
    use super::*;

    const PLAIN_KEY: &str = r#"{"call_key":"key","owner":"reserved:basal","principal":"reserved:basal","scope_ref":"scope"}"#;
    const KEY_AT_EPOCH_1: &str = r#"{"call_key":"key","owner":"reserved:basal","principal":"reserved:basal","scope_epoch":1,"scope_ref":"scope"}"#;

    fn digest(text: &str) -> String {
        format!("{:x}", Sha256::digest(text))
    }

    fn admitted(flow: bool, epoch: u64, extract: bool) -> Admission {
        let caller = BindPrincipal::Reserved {
            module_id: "basal".into(),
        };
        let scope = SendScope::Stamped(broca_protocol::BindScope {
            scope: broca_protocol::SessionScope {
                owner: caller.clone(),
                agent_id_frozen: false,
                scope_ref: "scope".into(),
                scope_epoch: epoch,
                flow_id: flow.then(|| "flow".into()),
                sender: None,
                agent_id: Some("agent".into()),
                run_id: Some("run".into()),
            },
            owner_authorized: true,
            kind: broca_protocol::ScopeKind::Ephemeral,
            parent: Some(Box::new(broca_protocol::ScopeParent {
                owner: caller.clone(),
                scope_ref: "parent".into(),
                scope_epoch: 1,
            })),
            parent_state: Some(broca_protocol::ParentState::Linked),
        });
        let admit = if extract {
            super::super::extract::admit
        } else {
            admit
        };
        let arguments = if extract {
            json!({"model":"cloudflare-workers-ai/@cf/cloudflare/clairic",
                "fields":{"total":{"type":"number"}}, "item":{"state":"invented"},
                "max_cost_usd":1})
        } else {
            json!({"model":"typesafe/jev-1.13.0", "item":{"state":"invented"},
                "questions":{"q":{"type":"noul","instructions":"true?"}}, "max_cost_usd":1})
        };
        let arguments = serde_json::value::to_raw_value(&arguments).unwrap();
        admit(Some(&caller), &scope, &arguments, Some("key")).unwrap()
    }

    /// A flow's call keeps its id when the scope's epoch rises, and still names the id an earlier
    /// version stored it under. A run's id changes with the epoch, as before.
    #[test]
    fn only_a_runs_call_id_follows_the_scope_epoch() {
        for (extract, prefix) in [(false, ""), (true, "extract-")] {
            let flow = admitted(true, 1, extract);
            assert_eq!(flow.batch_id, format!("{prefix}{}", digest(PLAIN_KEY)));
            assert_eq!(flow.batch_id, admitted(true, 2, extract).batch_id);
            let earlier = format!("{prefix}{}", digest(KEY_AT_EPOCH_1));
            assert_eq!(flow.earlier_batch_id.as_deref(), Some(earlier.as_str()));

            let run = admitted(false, 1, extract);
            assert_eq!(run.batch_id, earlier);
            assert_eq!(run.earlier_batch_id, None);
            assert_ne!(run.batch_id, admitted(false, 2, extract).batch_id);

            let mut continued = admitted(true, 1, extract);
            continued.continue_as(earlier.clone());
            let params: Value = serde_json::from_str(&continued.params).unwrap();
            assert_eq!(params["batch_id"], earlier);
            assert_eq!(continued.params, run.params);
        }
    }
}
