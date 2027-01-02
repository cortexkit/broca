//! Debug conformance observations. No payer data here is used to authorize a request.

use broca_core::payer_observation::{
    ObservedPayer, OrdinaryPayer, PayerObservation, PayerObservationKind,
};
use broca_protocol::SessionScope;
use broca_session_store::{fold::operations::Operations, record::StepSpendQuestion};
use cortexkit_role_llm_runner::BillingOwner;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    fs::{File, OpenOptions},
    io::Write,
    path::PathBuf,
    sync::{Mutex, OnceLock},
};

struct Observations {
    file: File,
    grants: HashMap<(String, u64), String>,
    model_steps: HashMap<String, u64>,
}

static OBSERVATIONS: OnceLock<Option<Mutex<Observations>>> = OnceLock::new();

fn observations() -> Option<&'static Mutex<Observations>> {
    OBSERVATIONS
        .get_or_init(|| {
            let path = PathBuf::from(std::env::var_os("BROCA_TEST_HOOKS_BILLING_EVIDENCE_V1")?);
            assert!(
                path.is_absolute(),
                "billing evidence needs an absolute path"
            );
            assert!(!path.is_symlink(), "billing evidence must not be a symlink");
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .expect("open the test's billing evidence file");
            Some(Mutex::new(Observations {
                file,
                grants: HashMap::new(),
                model_steps: HashMap::new(),
            }))
        })
        .as_ref()
}

fn append(value: Value) {
    let mut observations = observations()
        .expect("billing evidence enabled")
        .lock()
        .unwrap();
    let mut bytes = serde_json::to_vec(&value).expect("encode billing evidence");
    bytes.push(b'\n');
    observations
        .file
        .write_all(&bytes)
        .expect("record billing evidence");
}

pub(crate) fn allowed(question: &StepSpendQuestion) {
    grant(
        question.run_id(),
        question.step_id(),
        question.wire_request_id(),
    );
}

pub(crate) fn grant(run_id: &str, step: u64, request_id: &str) {
    if let Some(observations) = observations() {
        observations
            .lock()
            .unwrap()
            .grants
            .insert((run_id.to_owned(), step), request_id.to_owned());
    }
}

pub(crate) fn model_step(run_id: &str, step: u64) {
    if let Some(observations) = observations() {
        observations
            .lock()
            .unwrap()
            .model_steps
            .insert(run_id.to_owned(), step);
    }
}

/// Ordinary runs have the local fence but no remote payer permit to observe. Join their real
/// HTTP send to the model loop's step and its grant, without manufacturing a linked payer.
pub(crate) fn record_ordinary(run_id: &str, attempt: u32) -> Option<String> {
    let (step, budget_request_id) = {
        let observations = observations()?.lock().unwrap();
        let step = *observations.model_steps.get(run_id)?;
        (
            step,
            observations.grants.get(&(run_id.to_owned(), step)).cloned(),
        )
    };
    let id = format!("{run_id}:{step}:{attempt}");
    append(
        json!({"kind":"ordinary_handoff","id":id,"run_id":run_id,"budget_request_id":budget_request_id}),
    );
    Some(id)
}

pub(crate) struct PhysicalSend {
    run_id: String,
    step: u64,
    budget_request_id: Option<String>,
    payer: BillingOwner,
}

pub(crate) fn physical_send(
    run_id: &str,
    ops: &Operations,
    payer: &BillingOwner,
) -> Option<PhysicalSend> {
    let observations = observations()?.lock().unwrap();
    let step = ops.run.as_ref()?.completed_steps.checked_add(1)?;
    let run_id = run_id.to_owned();
    let budget_request_id = observations.grants.get(&(run_id.clone(), step)).cloned();
    Some(PhysicalSend {
        run_id,
        step,
        budget_request_id,
        payer: payer.clone(),
    })
}

impl PhysicalSend {
    pub(crate) fn record(self, attempt: u32) -> String {
        // The usage export independently records the same run, step, and attempt number.
        let id = format!("{}:{}:{attempt}", self.run_id, self.step);
        append(json!({
            "kind": "handoff", "id": id, "run_id": self.run_id,
            "budget_request_id": self.budget_request_id,
            "agent_id": self.payer.agent_id, "project_id": self.payer.project_id,
        }));
        id
    }
}

pub(crate) fn usage_scope(run_id: &str, scope: Option<&SessionScope>) {
    if let Some(scope) = scope.filter(|_| observations().is_some()) {
        append(json!({
            "kind": "usage_scope", "run_id": run_id,
            "scope_ref": scope.scope_ref, "epoch": scope.scope_epoch, "owner": scope.owner,
        }));
    }
}

/// Count fresh service answers; a local timeout or cached payer is not an answer.
pub fn observe_service_answer(observation: PayerObservation) -> PayerObservation {
    if observations().is_none() {
        return observation;
    }
    if matches!(
        observation.kind(),
        PayerObservationKind::Live {
            payer: ObservedPayer::ParentPending
                | ObservedPayer::ParentEnded
                | ObservedPayer::Ordinary(
                    OrdinaryPayer::ParentPending | OrdinaryPayer::ParentEnded
                ),
            ..
        }
    ) {
        append(json!({"kind": "parent_wait", "scope_ref": observation.scope().scope_ref}));
    }
    observation
}

/// Explain a refusal to open the scope owner's route without recording anyone's identity.
pub fn owner_bind(stage: &'static str, detail: impl std::fmt::Debug) {
    if observations().is_some() {
        append(json!({"kind":"owner_bind","stage":stage,"detail":format!("{detail:?}")}));
    }
}
