//! Read admission for plans in the session store, shared by live actors and stored views.

use std::sync::{Arc, Mutex, Weak};

use broca_protocol::{BindPrincipal, RunId};
use broca_records::record::{OpaqueJson, PlanManifest};
use broca_session_loop::parts::Parts;
use broca_session_store::{
    backend::SessionBackend, fold::operations::Operations, session::Session,
};
use cortexkit_role_llm_runner::app_readers::{self, ReadAdmission};
use cortexkit_role_llm_runner::delivery_order::PlanSender;
use serde_json::{Map, Value};

use crate::serve::ServeError;

/// Facts from the route, never from caller-supplied identity fields.
#[derive(Debug, Clone, Default)]
pub struct ReadAccess {
    pub principal: Option<BindPrincipal>,
    pub op: String,
    /// The send that a send-status request names.
    pub send: Option<(Option<RunId>, String)>,
    /// The run whose answers ([`gives_run_answers`]) the request asks for.
    pub run: Option<RunId>,
}

impl ReadAccess {
    /// Whether the decision can depend on who sent what the request names, which only the
    /// session's records tell.
    pub(crate) fn may_need_records(&self) -> bool {
        self.send.is_some() || self.run.is_some()
    }
}

/// Asked in [`ReadAccess::op`] to learn whether the caller may see the account that a run waits
/// for (`awaits.person.on`). It isn't an operation: the answers and events that carry a wait are
/// admitted by their own.
pub const AWAITED_ACCOUNT: &str = "awaits.person.on";

/// The operations governed by the plan's reader list, or, without one, by the session's ordinary
/// read rule. Both send-status methods use the same
/// owner-or-named-sender rule, limited to the sender's own sends and its named predecessor's.
pub fn governs(op: &str) -> bool {
    matches!(
        op,
        "session.head"
            | "session.read"
            | "session.plan_view"
            | "session.history"
            | "run.status"
            | "role.describe"
            | "session.subscribe"
            | "session.send_status"
            | "send.status"
            | AWAITED_ACCOUNT
    ) || opens_content(op)
        || gives_run_answers(op)
}

/// The operations that answer for one run with the chat's text or its tool calls' arguments.
/// Every run event names a run id, so knowing one gives no right to ask.
pub fn gives_run_answers(op: &str) -> bool {
    use cortexkit_role_llm_runner::ops;
    matches!(
        op,
        ops::RUN_RESULT | ops::RUN_TOOL_CALLS | ops::RUN_ADMISSION
    )
}

/// The operations that open what a transcript refers to: its attachments and the tool outputs
/// its replies quote. Whoever may read the transcript may open them, and nobody else.
pub fn opens_content(op: &str) -> bool {
    use cortexkit_role_llm_runner::ops;
    matches!(
        op,
        ops::SESSION_MEDIA_READ | ops::SESSION_OUTPUT_REFS | ops::SESSION_OUTPUT_REF_READ
    )
}

/// Validate before fetching or writing. `supported` is false for a session the session store
/// can't hold, which takes no reader policy.
pub fn check_plan(plan: &Map<String, Value>, supported: bool) -> Result<(), ServeError> {
    let declared = if supported {
        &[cortexkit_role_llm_runner::capabilities::APP_READERS][..]
    } else {
        &[]
    };
    app_readers::check_plan(plan, declared).map_err(|field| ServeError::InvalidParams {
        field: field.into(),
        message: if supported {
            "plan.readers must be an array of distinct principal strings".into()
        } else {
            "plan.readers is served only for a session the session store holds".into()
        },
    })
}

// Keep this list in sync with what `app_readers::admit` and `decide` read. A kept head must
// not hold a whole plan just to decide read admission.
const READ_PLAN_MEMBERS: [&str; 3] = [app_readers::PLAN_READERS, "senders", "compaction_item"];

#[derive(Clone)]
enum ReadPlan {
    Missing,
    Json(Box<str>),
    // Preserve the decode error for admission without keeping the invalid plan or failing head
    // construction.
    Invalid(Box<str>),
}

impl ReadPlan {
    fn project(plan: Option<&OpaqueJson>) -> Self {
        let Some(plan) = plan else {
            return Self::Missing;
        };
        let mut full: Map<String, Value> = match serde_json::from_str(plan.as_json_text()) {
            Ok(full) => full,
            Err(error) => return Self::Invalid(error.to_string().into_boxed_str()),
        };
        // Read admission needs only the sender module and its predecessor. Notice templates can run
        // to tens of kilobytes, and a closed session's head kept for `session.head` (see
        // `store_head::KeptHeads`) holds this policy with two plans, so keep the modules alone
        // when the stored list parses. A list that doesn't parse stays as stored, so admission
        // refuses it the same way the full plan does.
        let sender_modules = cortexkit_role_llm_runner::delivery_order::plan_senders(&full)
            .ok()
            .map(|senders| {
                senders
                    .into_iter()
                    .map(|sender| {
                        let mut grant = PlanSender::new(sender.module);
                        grant.succeeds = sender.succeeds;
                        serde_json::to_value(grant).expect("serialize sender grant")
                    })
                    .collect::<Vec<_>>()
            });
        let mut projection = Map::new();
        for member in READ_PLAN_MEMBERS {
            let Some(mut value) = full.remove(member) else {
                continue;
            };
            if member == "senders" {
                if let Some(modules) = &sender_modules {
                    value = Value::Array(modules.clone());
                }
            }
            if member == "compaction_item" {
                let mut item = Map::new();
                if let Some(provider) = value
                    .as_object_mut()
                    .and_then(|item| item.remove("provider"))
                {
                    item.insert("provider".into(), provider);
                }
                value = Value::Object(item);
            }
            projection.insert(member.into(), value);
        }
        Self::Json(Value::Object(projection).to_string().into_boxed_str())
    }

    /// The projection of `manifest`'s plan, made once for as long as the manifest is held. Every
    /// read of an open session asks for it, and holders of one stored manifest share it.
    fn of(manifest: Option<&Arc<PlanManifest>>) -> Arc<Self> {
        static KEPT: Projections = Projections(Mutex::new(Vec::new()));
        match manifest {
            Some(manifest) => KEPT.of(manifest),
            None => Arc::new(Self::Missing),
        }
    }

    fn decode(&self) -> Result<Map<String, Value>, String> {
        match self {
            Self::Missing => Ok(Map::new()),
            Self::Json(json) => serde_json::from_str(json).map_err(|error| error.to_string()),
            Self::Invalid(error) => Err(error.to_string()),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Missing => 0,
            Self::Json(text) | Self::Invalid(text) => text.len(),
        }
    }
}

/// The projections made last, the ones asked for most recently at the end.
struct Projections(Mutex<Vec<(Weak<PlanManifest>, Arc<ReadPlan>)>>);

impl Projections {
    const KEPT: usize = 512;

    fn of(&self, manifest: &Arc<PlanManifest>) -> Arc<ReadPlan> {
        if let Some(plan) = self.kept(manifest) {
            return plan;
        }
        // Made outside the lock, since a plan can be hundreds of kilobytes. Two readers that miss
        // together both make it, and one of the two equal results is kept.
        let plan = Arc::new(ReadPlan::project(Some(&manifest.plan)));
        let mut kept = self.lock();
        kept.retain(|(of, _)| of.strong_count() > 0 && !Self::is(of, manifest));
        if kept.len() >= Self::KEPT {
            kept.remove(0);
        }
        kept.push((Arc::downgrade(manifest), Arc::clone(&plan)));
        plan
    }

    fn kept(&self, manifest: &Arc<PlanManifest>) -> Option<Arc<ReadPlan>> {
        let mut kept = self.lock();
        let at = kept.iter().rposition(|(of, _)| Self::is(of, manifest))?;
        let entry = kept.remove(at);
        let plan = Arc::clone(&entry.1);
        kept.push(entry);
        Some(plan)
    }

    /// Whether `kept` points at `manifest`. While `kept` exists, its address isn't given to
    /// another manifest, so an equal address is the same manifest.
    fn is(kept: &Weak<PlanManifest>, manifest: &Arc<PlanManifest>) -> bool {
        std::ptr::eq(kept.as_ptr(), Arc::as_ptr(manifest))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<(Weak<PlanManifest>, Arc<ReadPlan>)>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// What a read's admission reads from a session: its ownership, the plan in force for reads
/// (the latest run's, else the first run's) and the latest accepted plan, whose reader list
/// governs. The closed-session authorization cache can admit a read without loading the session.
/// Only the plan members used for admission are held;
/// tool composition, system text and other plan data aren't needed by a kept head.
#[derive(Clone)]
pub struct ReadPolicy {
    ownership: broca_core::SessionOwnershipV1,
    effective: Arc<ReadPlan>,
    accepted: Arc<ReadPlan>,
}

impl ReadPolicy {
    /// The policy from facts the caller already read: the session's `ownership`, the latest
    /// run's frozen plan (`latest`, else the first run's, read only then) and the latest
    /// accepted plan.
    pub fn new<B: SessionBackend>(
        session: &Session<B>,
        parts: &dyn Parts,
        ownership: broca_core::SessionOwnershipV1,
        latest: Option<Arc<PlanManifest>>,
        accepted: Option<Arc<PlanManifest>>,
    ) -> Result<Self, ServeError> {
        Self::from_fold(
            &session.address().0,
            &session.operations,
            parts,
            ownership,
            latest,
            accepted,
        )
    }

    fn from_fold(
        addr: &str,
        operations: &Operations,
        parts: &dyn Parts,
        ownership: broca_core::SessionOwnershipV1,
        latest: Option<Arc<PlanManifest>>,
        accepted: Option<Arc<PlanManifest>>,
    ) -> Result<Self, ServeError> {
        let effective = match latest {
            Some(manifest) => Some(manifest),
            None => broca_session_loop::plan::first_manifest(operations, parts).map_err(|error| {
                tracing::warn!(session = %addr, ?error, "could not read the initial plan for read admission");
                ServeError::Transient("broca could not read this session's plan. Try again.".into())
            })?,
        };
        Ok(Self {
            ownership,
            effective: ReadPlan::of(effective.as_ref()),
            accepted: ReadPlan::of(accepted.as_ref()),
        })
    }

    #[cfg(test)]
    fn from_plans(
        ownership: broca_core::SessionOwnershipV1,
        effective: Option<&OpaqueJson>,
        accepted: Option<&OpaqueJson>,
    ) -> Self {
        Self {
            ownership,
            effective: ReadPlan::project(effective).into(),
            accepted: ReadPlan::project(accepted).into(),
        }
    }

    /// A policy whose plan in force and accepted plan are both `manifest`'s.
    #[cfg(test)]
    pub(crate) fn with_manifest(manifest: &PlanManifest) -> Self {
        Self::from_plans(
            Default::default(),
            Some(&manifest.plan),
            Some(&manifest.plan),
        )
    }

    /// What the policy holds, walked as `broca_session_store::held` walks values.
    pub(crate) fn heap_bytes(&self) -> usize {
        broca_session_store::held::serde_heap_bytes(&self.ownership)
            + self.effective.heap_bytes()
            + self.accepted.heap_bytes()
    }

    /// Attribution uses the accepted sender list, just as a live lookup does. An invalid
    /// list admits no sender; `decide` separately handles an invalid reader policy.
    pub(crate) fn senders(&self) -> Vec<PlanSender> {
        self.accepted
            .decode()
            .ok()
            .and_then(|plan| cortexkit_role_llm_runner::delivery_order::plan_senders(&plan).ok())
            .unwrap_or_default()
    }
}

/// The read policy of `session`, as [`admit`] reads it.
pub(crate) fn read_policy<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
) -> Result<ReadPolicy, ServeError> {
    read_policy_from_fold(&session.address().0, &session.operations, parts)
}

pub(crate) fn read_policy_from_fold(
    addr: &str,
    operations: &Operations,
    parts: &dyn Parts,
) -> Result<ReadPolicy, ServeError> {
    let ownership = broca_session_loop::owner::ownership(&operations.owner)
        .map_err(|error| {
             tracing::warn!(session = %addr, run_id = ?operations.run.as_ref().map(|run| &run.run_id), ?error, "read session ownership for read admission");
            ServeError::Transient(crate::store_authorization::OWNER_UNKNOWN.into())
        })?;
    let latest = operations
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .map(|start| {
            broca_session_loop::run::frozen_manifest(start, parts).map_err(|error| {
                tracing::warn!(session = %addr, run_id = %start.run_id, error = ?error, "could not read the latest run's plan for read admission");
                ServeError::Transient("broca could not read this session's plan. Try again.".into())
            })
        })
        .transpose()
        ?
        .flatten();
    let accepted = broca_session_loop::plan::sender_manifest(operations, parts)
        .map_err(|error| {
            tracing::warn!(session = %addr, run_id = ?operations.run.as_ref().map(|run| &run.run_id), ?error, "read the accepted plan for read admission");
            ServeError::Transient("broca could not read this session's plan. Try again.".into())
        })?;
    ReadPolicy::from_fold(addr, operations, parts, ownership, latest, accepted)
}

/// Runs before page, status or stream work. A stored caller supplies the same cached view its
/// operation will use; a live actor supplies its own session, without flushing for authorization.
pub async fn admit<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    access: &ReadAccess,
    deletion_generation: u64,
) -> Result<(), ServeError> {
    if crate::store_authorization::owner_lost(session) {
        return Err(ServeError::Transient(
            crate::store_authorization::OWNER_UNKNOWN.into(),
        ));
    }
    let policy = read_policy(session, parts)?;
    if let Some(decided) = decide(&session.address().0, &policy, access, None) {
        return decided;
    }
    let own =
        crate::store_status::authorization_own(session, parts, access, deletion_generation).await?;
    decide(&session.address().0, &policy, access, Some(own))
        .unwrap_or(Err(ServeError::ReadAccessRefused))
}

/// Admits `access` under `policy`. `own` says whether the caller sent the message that `access`
/// names, or the one that opened the run it names; `None` when it isn't known, and then the
/// decision is `None` when it depends on it, which only the session's records tell.
pub fn decide(
    session: &str,
    policy: &ReadPolicy,
    access: &ReadAccess,
    own: Option<bool>,
) -> Option<Result<(), ServeError>> {
    let ownership = &policy.ownership;
    let current = broca_core::scope_admission::decide_sender_access(
        access.principal.as_ref(),
        (ownership.episodes > 0 || ownership.scope.is_some())
            .then_some(ownership.first_principal.as_ref()),
    );
    let invalid_plan = |error| {
        tracing::warn!(%session, send_id = ?access.send.as_ref().map(|(_, id)| id), ?error, "decode the stored read policy");
        Some(Err(ServeError::Transient(
            "broca could not read this session's stored plan. Retrying won't help.".into(),
        )))
    };
    let effective = match policy.effective.decode() {
        Ok(effective) => effective,
        Err(error) => return invalid_plan(error),
    };
    let accepted = match policy.accepted.decode() {
        Ok(accepted) => accepted,
        Err(error) => return invalid_plan(error),
    };
    let restricted = accepted.contains_key(app_readers::PLAN_READERS);
    let awaited_account = access.op == AWAITED_ACCOUNT;
    if !restricted && !awaited_account {
        return Some(current.map_err(ServeError::ScopeRefused));
    }
    let refusal = || ServeError::ReadAccessRefused;
    let owner_principal = ownership
        .scope
        .as_ref()
        .map(|scope| &scope.owner)
        .or(ownership.first_principal.as_ref());
    let owner_module = match owner_principal {
        Some(BindPrincipal::Reserved { module_id }) => Some(module_id.as_str()),
        _ => None,
    };
    let direct_caller = owner_module
        .map(|owner| format!("{owner}\0"))
        .unwrap_or_default();
    let caller = match access.principal.as_ref() {
        Some(BindPrincipal::Reserved { module_id }) => module_id.as_str(),
        Some(BindPrincipal::Direct) => &direct_caller,
        _ => return Some(Err(refusal())),
    };
    // Only a recorded Direct owner matches a Direct caller; an empty module id cannot confer
    // owner authority on a local operator for send status.
    let direct = matches!(access.principal, Some(BindPrincipal::Direct));
    let unmatched_owner = format!("{caller}\0");
    let owner = match owner_principal {
        Some(BindPrincipal::Reserved { module_id }) => module_id.as_str(),
        Some(BindPrincipal::Direct) if direct => caller,
        _ => &unmatched_owner,
    };
    // The contract compares ids exactly; a renamed module's two ids compare as one.
    let (caller, owner) = (
        broca_protocol::canonical_module(caller),
        broca_protocol::canonical_module(owner),
    );
    let facts = ReadAdmission::new(current.is_ok()).with_local_operator(direct);
    // The contract decides only the transcript's reads by name; opening content is one of them.
    let op = if opens_content(&access.op) {
        cortexkit_role_llm_runner::ops::SESSION_READ
    } else {
        &access.op
    };
    let allowed = |own: bool| {
        if awaited_account {
            let accepted = Some(&accepted);
            return app_readers::sees_awaited_account(&effective, accepted, caller, owner, facts);
        }
        let facts = facts
            .with_own_send(own && access.send.is_some())
            .with_opened_run(own && access.run.is_some());
        app_readers::admit(&effective, Some(&accepted), caller, owner, op, facts)
    };
    let allowed = match own {
        Some(own) => allowed(own),
        None => {
            let decided = allowed(false);
            if access.may_need_records() && decided != allowed(true) {
                return None;
            }
            decided
        }
    };
    Some(match allowed {
        Ok(true) => Ok(()),
        Ok(false) => Err(refusal()),
        Err(field) => Err(ServeError::InvalidParams {
            field: field.into(),
            message: "the stored plan's readers are malformed".into(),
        }),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn opaque(plan: Value) -> OpaqueJson {
        OpaqueJson::from_json_text(plan.to_string()).unwrap()
    }

    #[test]
    fn projected_plans_make_the_same_read_decisions_as_full_plans() {
        let effective = opaque(json!({
            "readers": ["old-reader"],
            "senders": [{
                "module": "old-sender", "idle_start": true,
                "templates": [{"id": "wake", "text": "A long notice template."}]
            }],
            "compaction_item": {"provider": "active-compactor", "preset": "worker"},
            "composition": {"providers": []}
        }));
        let pending = opaque(json!({
            "readers": ["new-reader"], "senders": [{"module": "new-sender"}],
            "compaction_item": {"provider": "pending-compactor", "params": {"limit": 100}},
            "tool_items": [{"provider": "aft", "params": {}}]
        }));
        let unrestricted = opaque(json!({"system_text_items": []}));
        let module = |id: &str| BindPrincipal::Reserved {
            module_id: id.into(),
        };
        let ownership = broca_core::SessionOwnershipV1 {
            episodes: 1,
            first_principal: Some(module("owner")),
            ..Default::default()
        };
        let read = "session.head";
        let send = "send.status";
        let alias = "session.send_status";
        let cases = [
            (module("owner"), read, None, Some(true)),
            (module("new-reader"), read, None, Some(true)),
            (module("unlisted"), read, None, Some(false)),
            (module("old-reader"), read, None, Some(false)),
            (module("active-compactor"), read, None, Some(true)),
            (module("pending-compactor"), read, None, Some(false)),
            (BindPrincipal::Direct, read, None, Some(true)),
            (module("owner"), send, None, Some(true)),
            (module("new-sender"), send, Some(true), Some(true)),
            (module("new-sender"), alias, Some(false), Some(false)),
            (module("new-sender"), send, None, None),
            (module("old-sender"), send, Some(true), Some(false)),
            (module("new-reader"), send, Some(true), Some(false)),
            (BindPrincipal::Direct, alias, Some(true), Some(false)),
            (module("unlisted"), send, None, Some(false)),
        ];
        // For a run the last member says whether the caller's own send opened it.
        let runs = ["run.result", "run.tool_calls", "run.admission"];
        let run_cases = runs.into_iter().flat_map(|op| {
            [
                (module("owner"), op, None, Some(true)),
                (module("new-reader"), op, None, Some(true)),
                (module("active-compactor"), op, None, Some(true)),
                (BindPrincipal::Direct, op, None, Some(true)),
                (module("unlisted"), op, None, Some(false)),
                (module("old-reader"), op, Some(true), Some(false)),
                (module("old-sender"), op, Some(true), Some(false)),
                (module("new-sender"), op, Some(true), Some(true)),
                (module("new-sender"), op, Some(false), Some(false)),
                (module("new-sender"), op, None, None),
            ]
        });
        let cases: Vec<_> = cases.into_iter().chain(run_cases).collect();
        let full_json = |plan: &OpaqueJson| Arc::new(ReadPlan::Json(plan.as_json_text().into()));
        for accepted in [Some(&pending), Some(&unrestricted), None] {
            let full = ReadPolicy {
                ownership: ownership.clone(),
                effective: full_json(&effective),
                accepted: accepted.map_or(ReadPlan::Missing.into(), full_json),
            };
            let projected = ReadPolicy::from_plans(ownership.clone(), Some(&effective), accepted);
            for (principal, op, own_send, restricted) in &cases {
                let access = ReadAccess {
                    principal: Some(principal.clone()),
                    op: (*op).into(),
                    send: [send, alias].contains(op).then(|| (None, "s1".into())),
                    run: runs.contains(op).then(|| RunId("r1".into())),
                };
                let outcome = |policy| match decide("session", policy, &access, *own_send) {
                    Some(Ok(())) => Some(true),
                    Some(Err(ServeError::ReadAccessRefused)) => Some(false),
                    None => None,
                    decision => panic!("unexpected decision for {access:?}: {decision:?}"),
                };
                let expected = if accepted == Some(&pending) {
                    *restricted
                } else {
                    Some(true)
                };
                let baseline = outcome(&full);
                assert_eq!(baseline, expected, "full plans, {access:?}, {own_send:?}");
                assert_eq!(
                    outcome(&projected),
                    baseline,
                    "projection, {access:?}, {own_send:?}"
                );
            }
            let expected_effective = json!({
                "readers": ["old-reader"], "senders": [{"module": "old-sender"}],
                "compaction_item": {"provider": "active-compactor"}
            });
            let expected_accepted = if accepted == Some(&pending) {
                json!({
                    "readers": ["new-reader"], "senders": [{"module": "new-sender"}],
                    "compaction_item": {"provider": "pending-compactor"}
                })
            } else {
                json!({})
            };
            assert_eq!(
                Value::Object(projected.effective.decode().unwrap()),
                expected_effective
            );
            assert_eq!(
                Value::Object(projected.accepted.decode().unwrap()),
                expected_accepted
            );
        }
    }

    /// Whoever may read a run doesn't yet see whose account it waits for, also where the plan has
    /// no reader list and everybody may read.
    #[test]
    fn the_awaited_account_goes_to_the_owner_listed_readers_and_operators() {
        let listed = opaque(json!({
            "readers": ["reader"], "senders": [{"module": "sender"}],
            "compaction_item": {"provider": "compactor"}
        }));
        let open = opaque(json!({"senders": [{"module": "sender"}]}));
        let ownership = broca_core::SessionOwnershipV1 {
            episodes: 1,
            first_principal: Some(BindPrincipal::Reserved {
                module_id: "owner".into(),
            }),
            ..Default::default()
        };
        let direct = Some(BindPrincipal::Direct);
        let module = |id: &str| {
            Some(BindPrincipal::Reserved {
                module_id: id.into(),
            })
        };
        for (principal, with_list, without) in [
            (module("owner"), true, true),
            (direct, true, true),
            (module("reader"), true, false),
            (module("compactor"), false, false),
            (module("sender"), false, false),
            (module("stranger"), false, false),
            (None, false, false),
        ] {
            let access = ReadAccess {
                principal,
                op: AWAITED_ACCOUNT.into(),
                ..Default::default()
            };
            for (plan, sees) in [(&listed, with_list), (&open, without)] {
                let policy = ReadPolicy::from_plans(ownership.clone(), Some(plan), Some(plan));
                let decided = decide("session", &policy, &access, None);
                assert_eq!(
                    decided.map(|decided| decided.is_ok()),
                    Some(sees),
                    "{access:?} under {plan:?}"
                );
            }
        }
    }

    fn manifest(plan: Value) -> Arc<PlanManifest> {
        Arc::new(
            serde_json::from_value(json!({
                "plan": plan.to_string(), "plan_identity": "", "composition_digest": "", "fetches": [],
                "tools": [], "system_text": "", "system_digest": "", "join_version": 1, "role_versions": {},
            }))
            .expect("a manifest of a plan alone"),
        )
    }

    #[test]
    fn a_stored_plan_is_projected_once_while_it_is_held() {
        let kept = Projections(Mutex::new(Vec::new()));
        let first = manifest(json!({"readers": ["one"]}));
        let second = manifest(json!({"readers": ["two"]}));
        let plan = kept.of(&first);
        assert!(!Arc::ptr_eq(&plan, &kept.of(&second)));
        assert!(Arc::ptr_eq(&plan, &kept.of(&Arc::clone(&first))));
        assert_eq!(plan.decode().unwrap()["readers"], json!(["one"]));
        assert_eq!(
            kept.of(&second).decode().unwrap()["readers"],
            json!(["two"])
        );

        // An equal manifest that isn't the held one is projected on its own, and the entry of one
        // that nobody holds any more goes with the next new projection.
        drop(first);
        assert_eq!(kept.lock().len(), 2);
        kept.of(&manifest(json!({"readers": ["one"]})));
        assert_eq!(kept.lock().len(), 2);
    }

    #[test]
    fn the_projections_kept_are_bounded_and_the_oldest_goes_first() {
        let kept = Projections(Mutex::new(Vec::new()));
        let held: Vec<_> = (0..Projections::KEPT + 1)
            .map(|index| manifest(json!({"readers": [index.to_string()]})))
            .collect();
        let plans: Vec<_> = held
            .iter()
            .take(Projections::KEPT)
            .map(|m| kept.of(m))
            .collect();
        // Asked for again, so the second one is now the oldest.
        assert!(Arc::ptr_eq(&plans[0], &kept.of(&held[0])));
        kept.of(&held[Projections::KEPT]);
        assert_eq!(kept.lock().len(), Projections::KEPT);
        assert!(Arc::ptr_eq(&plans[0], &kept.of(&held[0])));
        assert!(!Arc::ptr_eq(&plans[1], &kept.of(&held[1])));
    }

    #[test]
    fn projection_preserves_malformed_stored_plan_refusals() {
        let access = ReadAccess {
            principal: Some(BindPrincipal::Direct),
            op: "session.head".into(),
            send: None,
            run: None,
        };
        let malformed = opaque(json!({"readers": null}));
        let policy = ReadPolicy::from_plans(Default::default(), None, Some(&malformed));
        assert!(matches!(
            decide("session", &policy, &access, None),
            Some(Err(ServeError::InvalidParams { field, .. })) if field == "plan.readers"
        ));
        // A sender list that doesn't parse (here a module named twice) keeps its stored form,
        // so a send-status read is refused as with the full plan, not admitted by a projection.
        let duplicate = opaque(json!({
            "readers": ["reader"], "senders": [{"module": "twice"}, {"module": "twice"}]
        }));
        let status = ReadAccess {
            principal: Some(BindPrincipal::Reserved {
                module_id: "twice".into(),
            }),
            op: "send.status".into(),
            send: Some((None, "s1".into())),
            run: None,
        };
        let full = ReadPolicy {
            ownership: Default::default(),
            effective: ReadPlan::Json(duplicate.as_json_text().into()).into(),
            accepted: ReadPlan::Json(duplicate.as_json_text().into()).into(),
        };
        let projected =
            ReadPolicy::from_plans(Default::default(), Some(&duplicate), Some(&duplicate));
        assert_eq!(
            format!("{:?}", decide("session", &projected, &status, Some(true))),
            format!("{:?}", decide("session", &full, &status, Some(true)))
        );
        assert!(matches!(
            decide("session", &projected, &status, Some(true)),
            Some(Err(ServeError::InvalidParams { .. }))
        ));
        let non_object = opaque(json!(123));
        let policy = ReadPolicy::from_plans(Default::default(), Some(&non_object), None);
        assert!(matches!(
            decide("session", &policy, &access, None),
            Some(Err(ServeError::Transient(message)))
                if message == "broca could not read this session's stored plan. Retrying won't help."
        ));
    }
}
