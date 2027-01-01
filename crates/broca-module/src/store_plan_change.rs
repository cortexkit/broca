//! The plan-change facts of a session kept in the session store, which the plan-change rules
//! (`crate::plan_change`) decide from. The operational fold holds the session's change counters,
//! its pending change and the manifests its latest run and latest refresh froze
//! (`Operations::plan`). What a request's own generation or `send_id` recorded is looked up in
//! the session's id index and read from that one record, so a lookup costs the same however
//! many refreshes the session took.

use std::{future::Future, sync::Arc};

use broca_fetch_plan::session_change::PendingState;
use broca_session_loop::parts::Parts;
use broca_session_store::backend::{BackendError, SessionBackend};
use broca_session_store::fold::operations::ManifestRef;
use broca_session_store::idindex::IdKind;
use broca_session_store::record::Record;
use broca_session_store::session::{Session, SessionError};

use crate::plan_change::{Accepted, ChangeFacts, EnrollmentFacts};

/// The facts the plan-change rules read about `session`, for a request naming `generation` and
/// `send_id`, with its manifests read back from `parts`.
pub(crate) async fn facts<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    generation: Option<u64>,
    send_id: Option<&str>,
) -> Result<ChangeFacts, String> {
    let default = broca_session_store::fold::operations::Plan::default();
    let plan = session.operations.plan.as_ref().unwrap_or(&default);
    let pending = plan
        .pending
        .as_ref()
        .map(|pending| {
            Ok::<_, String>(PendingState {
                generation: pending.generation,
                policy: pending.policy.clone(),
                manifest: stored(&pending.manifest, parts)?,
            })
        })
        .transpose()?;
    let current_manifest = plan
        .current
        .as_ref()
        .map(|current| stored(current, parts))
        .transpose()?;
    let mut facts = ChangeFacts {
        accepted_generation: plan.accepted_generation,
        pending,
        current_manifest,
        flushed: plan.flushed_since_accept,
        pending_note: plan.pending_note.clone(),
        has_delivered_notes: crate::plan_notes::has_delivered_notes(&plan.notes),
        enrollment: Some(enrollment_facts(session, parts)?),
        ..ChangeFacts::default()
    };
    if let Some(generation) = generation {
        let id = generation.to_string();
        facts.accepted = latest(session, IdKind::RefreshGeneration, &id)
            .await?
            .and_then(|record| match record {
                Record::SessionRefresh(refresh) => Some(Accepted {
                    generation: refresh.generation,
                    plan_identity: ManifestRef::of_refresh(&refresh)
                        .plan_identity()
                        .unwrap_or_default()
                        .to_owned(),
                    policy: refresh.policy,
                    refetch: refresh.refetch,
                    system_note: refresh.system_note,
                    run_in_progress: refresh.run_in_progress,
                    applies_from_next_run: refresh.applies_from_next_run,
                    model_timing: refresh.model_timing,
                }),
                _ => None,
            });
        facts.applied_by = latest(session, IdKind::AppliedGeneration, &id)
            .await?
            .and_then(|record| match record {
                Record::RefreshApplied(applied) => Some(applied.applied_by),
                _ => None,
            });
    }
    if let Some(send_id) = send_id {
        facts.policy_send = latest(session, IdKind::RefreshPolicySendId, send_id)
            .await?
            .and_then(|record| match record {
                Record::RefreshPolicy(policy) => Some((policy.generation, policy.policy)),
                _ => None,
            });
        facts.flush_send = latest(session, IdKind::PrefixFlushSendId, send_id)
            .await?
            .and_then(|record| match record {
                Record::PrefixFlush(flush) => Some(flush.pending_generation),
                _ => None,
            });
    }
    Ok(facts)
}

/// A delivered system note names the refresh whose system text it described. The ledger still
/// indexes that generation and its record names the frozen text, even after a newer refresh.
pub(crate) async fn noted_system<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    notes: &[broca_session_store::record::PlanNotes],
) -> Result<Option<Arc<broca_records::record::PlanManifest>>, String> {
    let Some((delivery, _)) = crate::plan_notes::last_system_note(notes) else {
        return Ok(None);
    };
    let generation = delivery.generation;
    let id = generation.to_string();
    let Some(records) = plan_note_history(session, generation, || {
        session.find_id(IdKind::RefreshGeneration, &id)
    })
    .await?
    else {
        return Ok(None);
    };
    let Some((_, Record::SessionRefresh(refresh))) = records.last() else {
        warn_plan_note_history(session, generation, "refresh record is absent");
        return Ok(None);
    };
    note_manifest(refresh, parts).map(Some)
}

/// An owner may resend the pending system text without a note. Until a run describes it to the
/// model, it still needs the note carried by the acceptance that introduced that text.
pub(crate) async fn inherited_system_note<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    pending: &PendingState,
) -> Result<Option<String>, String> {
    let Some(records) = plan_note_history(session, pending.generation, || {
        session.ledger_tail_until(|record| match record {
            Record::SessionRefresh(refresh) => refresh.system_note.is_some(),
            Record::RefreshApplied(_) => true,
            _ => false,
        })
    })
    .await?
    else {
        return Ok(None);
    };
    let Some((_, Record::SessionRefresh(refresh))) = records.last() else {
        warn_plan_note_history(
            session,
            pending.generation,
            "no earlier refresh carried the pending system note",
        );
        return Ok(None);
    };
    let manifest = note_manifest(refresh, parts)?;
    Ok(refresh
        .system_note
        .clone()
        .filter(|_| manifest.system_text == pending.manifest.system_text))
}

/// Historical note bookkeeping isn't required to start a run. Retry storage errors once;
/// missing or unreadable records fall back to the applied plan without changing stored history.
async fn plan_note_history<B: SessionBackend, T, F: Future<Output = Result<T, SessionError>>>(
    session: &Session<B>,
    generation: u64,
    read: impl Fn() -> F,
) -> Result<Option<T>, String> {
    let result = match read().await {
        Err(error) if !damaged_note_history(&error) => read().await,
        result => result,
    };
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if damaged_note_history(&error) => {
            warn_plan_note_history(session, generation, error);
            Ok(None)
        }
        Err(error) => Err(format!(
            "reading plan-note history for refresh {generation}: {error:?}"
        )),
    }
}

fn damaged_note_history(error: &SessionError) -> bool {
    use broca_session_store::{directory::DirectoryError, idindex::IndexError, log::LogError};
    use SessionError::{Backend, Directory, Index, Log};

    match error {
        Backend(error)
        | Directory(DirectoryError::Backend(error))
        | Index(IndexError::Backend(error)) => {
            matches!(error, BackendError::NoSuchLog | BackendError::Corrupt(_))
        }
        Directory(
            DirectoryError::Missing(_) | DirectoryError::Corrupt(_) | DirectoryError::OutOfOrder,
        )
        | Index(IndexError::Missing(_) | IndexError::Corrupt(_))
        | Log(
            LogError::Frame(_)
            | LogError::Undecodable { .. }
            | LogError::Checkpoint(_)
            | LogError::CheckpointNotFirst,
        )
        | SessionError::Segment(_)
        | SessionError::Fold(_)
        | SessionError::Damaged(_)
        | SessionError::NotHeld(_)
        | SessionError::Corrupt { .. } => true,
        _ => false,
    }
}

fn warn_plan_note_history<B: SessionBackend>(
    session: &Session<B>,
    generation: u64,
    cause: impl std::fmt::Debug,
) {
    tracing::warn!(
        session = %broca_session_store::codec::hex(&session.head().session_id.0),
        generation,
        ?cause,
        "plan-note refresh history is unavailable; comparing against the applied plan"
    );
}

fn note_manifest(
    refresh: &broca_session_store::record::SessionRefresh,
    parts: &dyn Parts,
) -> Result<Arc<broca_records::record::PlanManifest>, String> {
    let manifest = ManifestRef::of_refresh(refresh);
    // Setup objects are shared with ordinary plan reads. Their untyped read errors may be
    // storage or key failures, so retry once and report them rather than assuming the plan-note
    // history is damaged.
    stored(&manifest, parts).or_else(|_| stored(&manifest, parts))
}

/// What a refresh that adds a compaction provider is checked against (see
/// `broca_session_loop::enroll`): the window, the global system messages the session's runs
/// carried, and the model its next run takes when the refresh chooses none.
fn enrollment_facts<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
) -> Result<EnrollmentFacts, String> {
    let latest_model = session
        .operations
        .run
        .as_ref()
        .and_then(|run| run.start.as_ref())
        .map(|start| {
            let admission = broca_session_loop::run::admission_of_start(start, parts)
                .map_err(|error| format!("the session's latest run start: {error:?}"))?;
            let model = cortexkit_role_llm_runner::head_selection::PlanModel::new(
                start.model.provider_module_id.as_str(),
                start.model.model_id.as_str(),
            );
            Ok::<_, String>(match admission.variant {
                Some(variant) => model.with_variant(variant),
                None => model,
            })
        })
        .transpose()?;
    Ok(EnrollmentFacts {
        window_whole: broca_session_loop::enroll::window_whole(&session.conversation),
        carries_global_system: broca_session_loop::enroll::carries_global_system(
            &session.conversation,
        ),
        session_model: broca_session_loop::plan::selection(&session.operations, parts)?
            .or(latest_model),
    })
}

/// What a plan-change op's preflight reads about `session`, as `ChangeRead::of_wal` reads it
/// from the session's log: the scope and principal its first run froze, the module that opened
/// its latest scoped run (`crate::serve::scope_plan_opener`), which a refreshed plan's senders
/// are checked against, and its plan-change facts.
pub(crate) async fn change_read<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
    generation: Option<u64>,
    send_id: Option<&str>,
) -> Result<crate::serve::ChangeRead, String> {
    let owner = &session.operations.owner;
    let first_run = owner
        .first_start
        .as_ref()
        .map(|first| {
            Ok::<_, String>((
                decode(first.scope.as_ref(), "the first run's scope")?,
                decode(first.principal.as_ref(), "the first run's principal")?,
            ))
        })
        .transpose()?;
    // The owner fold keeps the scope of the latest run that recorded one; preflight reads the
    // opener from that scope.
    let opener =
        decode::<broca_protocol::SessionScope>(owner.scope.as_ref(), "the session's scope")?
            .as_ref()
            .and_then(crate::serve::scope_plan_opener);
    Ok(crate::serve::ChangeRead {
        first_run,
        opener,
        facts: facts(session, parts, generation, send_id).await?,
    })
}

/// The plan identities a later send's plan is checked against once the session took a refresh,
/// as the serve layer reads them from the session's log: the applied plan's (the first run's
/// before any applied) and the latest accepted one's. `None` before any refresh.
pub(crate) async fn identities<B: SessionBackend>(
    session: &Session<B>,
) -> Result<Option<(Option<String>, Option<String>)>, String> {
    let Some(plan) = session
        .operations
        .plan
        .as_ref()
        .filter(|plan| plan.accepted_generation > 0)
    else {
        return Ok(None);
    };
    let identity_of = |generation: u64| async move {
        Ok::<_, String>(
            latest(session, IdKind::RefreshGeneration, &generation.to_string())
                .await?
                .and_then(|record| match record {
                    Record::SessionRefresh(refresh) => ManifestRef::of_refresh(&refresh)
                        .plan_identity()
                        .map(str::to_owned),
                    _ => None,
                }),
        )
    };
    let accepted = identity_of(plan.accepted_generation).await?;
    let effective = if plan.applied_generation > 0 {
        identity_of(plan.applied_generation).await?
    } else {
        session
            .operations
            .owner
            .first_start
            .as_ref()
            .and_then(|first| {
                ManifestRef::of_start(first)?
                    .plan_identity()
                    .map(str::to_owned)
            })
    };
    Ok(Some((effective, accepted)))
}

/// What `session.baseline` reads about a session kept in the session store, before the serve layer
/// checks the caller is the owner and adds the cache declaration (see `crate::serve`'s
/// `baseline`, which reads the same facts from the session's log).
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct BaselineFacts {
    /// The scope and principal that admitted the session; only its owner reads the baseline.
    pub first_run: (
        Option<broca_protocol::SessionScope>,
        Option<broca_protocol::BindPrincipal>,
    ),
    /// The first run's frozen config, whose prompt-cache declaration the reply carries after a run.
    pub first_config: Option<broca_records::record::RunConfig>,
    /// The reply's baseline, without its cache declaration.
    pub baseline: broca_wire::BaselineWire,
}

/// The baseline facts of `session`, read from its owner and plan folds and the parts its first
/// run or opening named: `None` before the session is admitted. It uses the initial manifest (or
/// tools, without one), replaced by the latest prefix rebuild's manifest once there is one,
/// together with the change counters, the pending and effective changes and the rungs this
/// runner supports.
pub(crate) fn baseline<B: SessionBackend>(
    session: &Session<B>,
    parts: &dyn Parts,
) -> Result<Option<BaselineFacts>, String> {
    let owner = &session.operations.owner;
    let first = owner.first_start.as_ref();
    if first.is_none() && owner.opened_plan.is_none() {
        return Ok(None);
    }
    let first_run = if owner.opened_plan.is_some() {
        (
            decode(owner.scope.as_ref(), "the opened session's scope")?,
            decode(
                owner.first_principal.as_ref(),
                "the opened session's principal",
            )?,
        )
    } else {
        (
            decode(
                first.and_then(|start| start.scope.as_ref()),
                "the first run's scope",
            )?,
            decode(
                first.and_then(|start| start.principal.as_ref()),
                "the first run's principal",
            )?,
        )
    };
    let admission = first
        .map(|first| broca_session_loop::run::admission_of_start(first, parts))
        .transpose()
        .map_err(|error| format!("the session's first run's start: {error:?}"))?;
    let first_config = first
        .map(|first| broca_session_loop::run::run_config_of_start(first, parts))
        .transpose()
        .map_err(|error| format!("the session's first run's config: {error:?}"))?;
    let default = broca_session_store::fold::operations::Plan::default();
    let plan = session.operations.plan.as_ref().unwrap_or(&default);
    let mut baseline = match &plan.prefix {
        Some(prefix) => {
            let prefix = stored(prefix, parts)?;
            crate::serve::planned_baseline(&prefix)
        }
        None if owner.opened_plan.is_some() => {
            let opened = broca_session_loop::plan::first_manifest(&session.operations, parts)?;
            crate::serve::planned_baseline(opened.as_deref().ok_or("the opening plan is missing")?)
        }
        None => match admission
            .as_ref()
            .and_then(|admission| admission.manifest.as_deref())
        {
            Some(manifest) => crate::serve::planned_baseline(manifest),
            None => broca_wire::BaselineWire::plan_less(
                admission
                    .iter()
                    .flat_map(|admission| admission.tools.iter())
                    .map(|tool| tool.name.clone())
                    .collect(),
                crate::serve::supported_rungs(),
            ),
        },
    };
    baseline.accepted_generation = plan.accepted_generation;
    baseline.applied_generation = plan.applied_generation;
    baseline.pending =
        plan.pending.as_ref().map(
            |pending| cortexkit_role_llm_runner::baseline::PendingChange {
                generation: pending.generation,
                policy: pending.policy.clone(),
            },
        );
    baseline.effective =
        plan.effective
            .as_ref()
            .map(|effective| broca_wire::EffectiveBaselineWire {
                generation: effective.generation,
                applied_by: effective.applied_by.clone(),
                manifest_digest: effective.manifest_digest.clone(),
                composition_digest: effective.composition_digest.clone(),
                absent_items: effective.absent_items.clone(),
            });
    let mid_run_apply = first
        .is_some_and(broca_session_store::record::RunStart::declares_mid_run_apply)
        || session
            .operations
            .run
            .as_ref()
            .and_then(|run| run.start.as_ref())
            .is_some_and(broca_session_store::record::RunStart::declares_mid_run_apply);
    crate::plan_notes::declare_baseline(&mut baseline, mid_run_apply);
    Ok(Some(BaselineFacts {
        first_run,
        first_config,
        baseline,
    }))
}

/// The newest record the session's id index names under `kind` and `id`.
async fn latest<B: SessionBackend>(
    session: &Session<B>,
    kind: IdKind,
    id: &str,
) -> Result<Option<Record>, String> {
    let records = session
        .find_id(kind, id)
        .await
        .map_err(|error| format!("the session's id index: {error:?}"))?;
    Ok(records.into_iter().map(|(_, record)| record).next_back())
}

fn stored(
    manifest: &ManifestRef,
    parts: &dyn Parts,
) -> Result<Arc<broca_records::record::PlanManifest>, String> {
    broca_session_loop::run::stored_manifest(manifest, parts)
        .map_err(|error| format!("a plan manifest the session froze: {error:?}"))
}

fn decode<T: serde::de::DeserializeOwned>(
    value: Option<&serde_json::Value>,
    what: &str,
) -> Result<Option<T>, String> {
    value
        .map(|value| serde_json::from_value(value.clone()))
        .transpose()
        .map_err(|error| format!("{what}: {error}"))
}
