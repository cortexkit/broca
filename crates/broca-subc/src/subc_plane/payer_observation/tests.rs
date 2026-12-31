use std::collections::VecDeque;
use std::future::pending;
use std::sync::Mutex;

use async_trait::async_trait;
use broca_protocol::BindPrincipal;
use serde_json::{json, Value};
use subc_protocol::session::ModuleControlRequest;

use super::*;
use crate::subc_plane::current_stamp;

const OWNER: &str = "summary-owner";
const OLD: &str = "prefrontal-core";
const TWIN: &str = "prefrontal";
const SUMMARY: &str = "bind_linked_agent_and_project";

fn control_bind(name: &str) -> Value {
    let control: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/linked_payer_binds.json"
    ))
    .unwrap();
    control[name].clone()
}

fn decode_bind(frame: Value) -> Option<ScopeStamp> {
    match serde_json::from_value(frame).ok()? {
        ModuleControlRequest::RouteBind { scope, .. } => scope,
        _ => panic!("expected a route.bind frame"),
    }
}

fn control_stamp(name: &str) -> ScopeStamp {
    decode_bind(control_bind(name)).expect("the control bind carries a scope stamp")
}

fn principal(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

fn scoped(owner: &str, scope_ref: &str) -> SessionScope {
    SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: owner.into(),
        },
        scope_ref: scope_ref.into(),
        scope_epoch: 1,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    }
}

// The fixture contains route.bind stamps, not scope.describe replies. Wrap each stamp here.
fn described_live(stamp: ScopeStamp) -> DescribedScope {
    DescribedScope {
        status: ScopeStatus::Live,
        scope_epoch: Some(stamp.scope_epoch),
        owner_synced: true,
        owner_configured: true,
        stamp: Some(stamp),
    }
}

fn described_nonlive(status: ScopeStatus, synced: bool, configured: bool) -> DescribedScope {
    DescribedScope {
        status,
        scope_epoch: None,
        owner_synced: synced,
        owner_configured: configured,
        stamp: None,
    }
}

struct Reply {
    delay: Duration,
    answer: Option<Result<DescribedScope, &'static str>>,
}

impl Reply {
    fn answer(answer: DescribedScope) -> Self {
        Self {
            delay: Duration::ZERO,
            answer: Some(Ok(answer)),
        }
    }

    fn fail(message: &'static str) -> Self {
        Self {
            delay: Duration::ZERO,
            answer: Some(Err(message)),
        }
    }

    fn hung() -> Self {
        Self {
            delay: Duration::ZERO,
            answer: None,
        }
    }

    fn after(mut self, secs: u64) -> Self {
        self.delay = Duration::from_secs(secs);
        self
    }
}

struct ScriptedDescriber {
    scope_ref: String,
    replies: Mutex<VecDeque<(&'static str, Reply)>>,
}

#[async_trait]
impl ScopeDescriber for ScriptedDescriber {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<DescribedScope, String> {
        assert_eq!(scope_ref, self.scope_ref);
        let (expected, reply) = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("extra lookup");
        assert_eq!(*owner, principal(expected));
        if !reply.delay.is_zero() {
            tokio::time::sleep(reply.delay).await;
        }
        match reply.answer {
            Some(answer) => answer.map_err(str::to_owned),
            None => pending().await,
        }
    }
}

async fn observe(
    scope: &SessionScope,
    complete: bool,
    deadline: Instant,
    replies: impl IntoIterator<Item = (&'static str, Reply)>,
) -> PayerObservationKind {
    let describer = ScriptedDescriber {
        scope_ref: scope.scope_ref.clone(),
        replies: Mutex::new(replies.into_iter().collect()),
    };
    let observation = describe_payer(&describer, scope, complete, deadline).await;
    assert!(
        describer.replies.into_inner().unwrap().is_empty(),
        "missing lookup"
    );
    let (observed_scope, observed_deadline, outcome) = observation.into_parts();
    assert_eq!(&observed_scope, scope);
    assert_eq!(observed_deadline, deadline);
    outcome
}

fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(20)
}

async fn one_live(scope: &SessionScope, stamp: ScopeStamp) -> PayerObservationKind {
    observe(
        scope,
        true,
        deadline(),
        [(OWNER, Reply::answer(described_live(stamp)))],
    )
    .await
}

fn assert_linked(
    outcome: PayerObservationKind,
    expected_epoch: u64,
    agent: Option<&str>,
    project: Option<&str>,
) {
    let PayerObservationKind::Live {
        epoch,
        payer: ObservedPayer::Linked(payer),
    } = outcome
    else {
        panic!("expected verified linked payer");
    };
    assert_eq!(epoch, expected_epoch);
    assert!(payer.billed_to_parent);
    assert_eq!(payer.agent_id.as_deref(), agent);
    assert_eq!(payer.project_id.as_deref(), project);
}

#[tokio::test]
async fn control_binds_and_describes_verify_the_linked_payers() {
    for (name, scope_ref, agent, project) in [
        (SUMMARY, "summary", Some("agent-1"), Some("project-1")),
        (
            "bind_linked_worker_parent",
            "worker-summary",
            Some("agent-2"),
            None,
        ),
        ("bind_linked_unnamed_parent", "quick-summary", None, None),
    ] {
        let scope = scoped(OWNER, scope_ref);
        let stamp = control_stamp(name);
        let (seen_scope, seen_deadline, kind) =
            observe_owner_bind_payer(&scope, Some(&stamp), true, deadline()).into_parts();
        assert_eq!(seen_scope, scope);
        assert!(seen_deadline > Instant::now());
        assert_linked(kind, 1, agent, project);
        assert_linked(one_live(&scope, stamp.clone()).await, 1, agent, project);
        let mut later = stamp;
        later.scope_epoch = 2;
        assert_linked(one_live(&scope, later).await, 2, agent, project);
    }
}

#[tokio::test]
async fn built_project_only_and_agent_id_precedence() {
    let scope = scoped(OWNER, "summary");
    let mut stamp = control_stamp(SUMMARY);
    stamp.attributes.on_behalf_of_agent = None; // Built project-only stamp.
    assert_linked(one_live(&scope, stamp).await, 1, None, Some("project-1"));

    let mut stamp = control_stamp(SUMMARY);
    stamp.attributes.agent_id = Some("stamped-agent".into());
    assert_linked(
        one_live(&scope, stamp).await,
        1,
        Some("stamped-agent"),
        Some("project-1"),
    );
}

#[tokio::test]
async fn built_pending_and_ended_parents_before_missing_frozen_fields() {
    for use_flow in [false, true] {
        let mut scope = scoped(OWNER, "summary");
        scope.agent_id = Some("frozen-agent".into());
        scope.sender = Some(BindPrincipal::Reserved {
            module_id: "driver".into(),
        });
        if use_flow {
            scope.flow_id = Some("frozen-flow".into());
            scope.agent_id_frozen = true;
        } else {
            scope.run_id = Some("frozen-run".into());
        }
        for epoch in [1, 2] {
            for parent in [ParentState::Pending, ParentState::Ended] {
                for with_ids in [false, true] {
                    // The recorded parent was linked. These pending and ended states are synthetic.
                    let mut stamp = control_stamp(SUMMARY).with_parent_state(Some(parent));
                    stamp.scope_epoch = epoch;
                    if !with_ids {
                        stamp.project_id = None;
                        stamp.attributes.on_behalf_of_agent = None;
                    }
                    let result = one_live(&scope, stamp.clone()).await;
                    assert!(
                        match (parent, result) {
                            (
                                ParentState::Pending,
                                PayerObservationKind::Live {
                                    epoch: seen,
                                    payer: ObservedPayer::ParentPending,
                                },
                            )
                            | (
                                ParentState::Ended,
                                PayerObservationKind::Live {
                                    epoch: seen,
                                    payer: ObservedPayer::ParentEnded,
                                },
                            ) => seen == epoch,
                            _ => false,
                        },
                        "parent={parent:?}, epoch={epoch}, IDs present={with_ids}"
                    );

                    let mut different_automation = stamp.clone();
                    if use_flow {
                        different_automation.attributes.flow_id = Some("different-flow".into());
                    } else {
                        different_automation.attributes.run_id = Some("different-run".into());
                    }
                    assert!(matches!(
                        one_live(&scope, different_automation).await,
                        PayerObservationKind::Unverified
                    ));
                    stamp.attributes.agent_id = Some("different-agent".into());
                    assert!(matches!(
                        one_live(&scope, stamp).await,
                        PayerObservationKind::Unverified
                    ));
                }
            }
        }
    }
}

#[tokio::test]
async fn ordinary_is_separate_and_parent_state_controls_comparability() {
    let scope = scoped(OWNER, "summary");
    for epoch in [1, 2] {
        for state in [
            Some(ParentState::Linked),
            Some(ParentState::Pending),
            Some(ParentState::Ended),
            None,
        ] {
            let mut stamp = control_stamp(SUMMARY)
                .with_billed_to_parent(false)
                .with_parent_state(state);
            stamp.scope_epoch = epoch;
            if state.is_none() {
                stamp.parent = None;
            }
            if epoch == 2 && state == Some(ParentState::Ended) {
                assert!(
                    current_stamp(&scope, &principal(OWNER), &described_live(stamp.clone()))
                        .is_none()
                );
            }
            let PayerObservationKind::Live {
                epoch: seen,
                payer: ObservedPayer::Ordinary(ordinary),
            } = one_live(&scope, stamp).await
            else {
                panic!("expected ordinary for {state:?} at epoch {epoch}");
            };
            assert_eq!(seen, epoch);
            match (state, ordinary) {
                (Some(ParentState::Pending), OrdinaryPayer::ParentPending)
                | (Some(ParentState::Ended), OrdinaryPayer::ParentEnded) => {}
                (Some(ParentState::Linked) | None, OrdinaryPayer::Comparable(payer)) => {
                    assert!(!payer.billed_to_parent);
                    assert_eq!(payer.agent_id.as_deref(), Some("agent-1"));
                    assert_eq!(payer.project_id.as_deref(), Some("project-1"));
                }
                _ => panic!("wrong comparability for {state:?}"),
            }
        }
    }
}

#[tokio::test]
async fn blank_selected_ids_do_not_fall_back_to_another_agent() {
    let scope = scoped(OWNER, "summary");
    for (blank, selected_agent) in [("", true), ("\t \n", true), ("", false), ("  ", false)] {
        let mut stamp = control_stamp(SUMMARY);
        if selected_agent {
            // The stamp still has a valid on_behalf_of_agent.
            stamp.attributes.agent_id = Some(blank.into());
        } else {
            stamp.project_id = Some(blank.into());
        }
        assert!(matches!(
            one_live(&scope, stamp.clone()).await,
            PayerObservationKind::Unverified
        ));
        stamp.billed_to_parent = false;
        assert!(matches!(
            one_live(&scope, stamp).await,
            PayerObservationKind::Live {
                payer: ObservedPayer::Ordinary(OrdinaryPayer::BlankId),
                ..
            }
        ));
    }
}

#[tokio::test]
async fn checked_live_scope_rejects_mismatches_and_incomplete_identity() {
    let scope = scoped(OWNER, "summary");
    let stamp = control_stamp(SUMMARY);
    let mut wrong_ref = stamp.clone();
    wrong_ref.scope_ref = "different-ref".into();
    let mut wrong_owner = stamp.clone();
    wrong_owner.owner = principal("unrelated-owner");
    let mut lower_epoch = stamp.clone();
    lower_epoch.scope_epoch = 0;
    for invalid in [
        wrong_ref,
        wrong_owner,
        lower_epoch,
        stamp.clone().with_parent(None),
        stamp.clone().with_parent_state(None),
    ] {
        assert!(matches!(
            one_live(&scope, invalid).await,
            PayerObservationKind::Unverified
        ));
    }

    let mut frozen = scope.clone();
    frozen.flow_id = Some("frozen-flow".into());
    frozen.agent_id_frozen = true;
    for epoch in [1, 2] {
        let mut stamp = stamp.clone();
        stamp.scope_epoch = epoch;
        assert!(matches!(
            one_live(&frozen, stamp.clone()).await,
            PayerObservationKind::Unverified
        ));
        stamp.attributes.flow_id = frozen.flow_id.clone();
        assert_linked(
            one_live(&frozen, stamp.clone()).await,
            epoch,
            Some("agent-1"),
            Some("project-1"),
        );
        stamp.attributes.agent_id = Some("now-present".into());
        assert!(matches!(
            one_live(&frozen, stamp.clone()).await,
            PayerObservationKind::Unverified
        ));
        let mut legacy_flow = frozen.clone();
        legacy_flow.agent_id_frozen = false;
        assert_linked(
            one_live(&legacy_flow, stamp).await,
            epoch,
            Some("now-present"),
            Some("project-1"),
        );
    }
}

#[tokio::test]
async fn malformed_or_inconsistent_decoded_evidence_is_unverified() {
    let scope = scoped(OWNER, "summary");
    let stamp = control_stamp(SUMMARY);
    let live = described_live(stamp);
    for answer in [
        DescribedScope {
            status: ScopeStatus::Ended,
            ..live.clone()
        },
        DescribedScope {
            status: ScopeStatus::NotLive,
            ..live.clone()
        },
        DescribedScope {
            scope_epoch: Some(2),
            ..live.clone()
        },
        DescribedScope {
            stamp: None,
            ..live
        },
    ] {
        let result = observe(&scope, true, deadline(), [(OWNER, Reply::answer(answer))]).await;
        assert!(matches!(result, PayerObservationKind::Unverified));
    }
    let mut malformed = control_bind(SUMMARY);
    malformed["scope"]["scope_epoch"] = json!("no epoch");
    let undecodable = decode_bind(malformed);
    assert!(undecodable.is_none());
    let (_, _, outcome) =
        observe_owner_bind_payer(&scope, undecodable.as_ref(), true, deadline()).into_parts();
    assert!(matches!(outcome, PayerObservationKind::Unverified));
}

#[tokio::test]
async fn missing_billing_declaration_is_not_proof_of_an_ordinary_payer() {
    let scope = scoped(OWNER, "summary");
    let mut gated = control_bind(SUMMARY);
    gated["scope"]
        .as_object_mut()
        .unwrap()
        .remove("billed_to_parent");
    let unbilled = decode_bind(gated).unwrap();
    assert!(!unbilled.billed_to_parent);
    for stamp in [&unbilled, &control_stamp(SUMMARY)] {
        let (_, _, result) =
            observe_owner_bind_payer(&scope, Some(stamp), false, deadline()).into_parts();
        assert!(matches!(result, PayerObservationKind::Unverified));
    }
    let (_, _, result) =
        observe_owner_bind_payer(&scope, Some(&unbilled), true, deadline()).into_parts();
    assert!(matches!(
        result,
        PayerObservationKind::Live {
            payer: ObservedPayer::Ordinary(OrdinaryPayer::Comparable(_)),
            ..
        }
    ));
    assert!(matches!(
        observe(&scope, false, deadline(), []).await,
        PayerObservationKind::Unverified
    ));
    assert!(matches!(
        one_live(&scope, unbilled).await,
        PayerObservationKind::Live {
            payer: ObservedPayer::Ordinary(OrdinaryPayer::Comparable(_)),
            ..
        }
    ));
}

#[tokio::test(start_paused = true)]
async fn describes_and_owner_binds_use_the_right_deadline() {
    let scope = scoped(OWNER, "summary");
    let mut stamp = control_stamp(SUMMARY);
    let now = Instant::now();
    let supplied = now + Duration::from_secs(120);
    assert_eq!(
        observe_owner_bind_payer(&scope, Some(&stamp), true, supplied).deadline(),
        supplied
    );

    stamp.expires_at_ms = Some(1);
    let (_, _, outcome) =
        observe_owner_bind_payer(&scope, Some(&stamp), true, supplied).into_parts();
    assert!(matches!(outcome, PayerObservationKind::Unverified));
    assert_linked(
        observe(
            &scope,
            true,
            supplied,
            [(OWNER, Reply::answer(described_live(stamp.clone())))],
        )
        .await,
        1,
        Some("agent-1"),
        Some("project-1"),
    );

    let wall_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    stamp.expires_at_ms = Some(u64::try_from(wall_ms).unwrap() + 60_000);
    let (_, bind_expires, outcome) =
        observe_owner_bind_payer(&scope, Some(&stamp), true, supplied).into_parts();
    assert!(bind_expires > now && bind_expires <= now + Duration::from_secs(60));
    assert_linked(outcome, 1, Some("agent-1"), Some("project-1"));
    let early = now + Duration::from_secs(2);
    assert_eq!(
        observe_owner_bind_payer(&scope, Some(&stamp), true, early).deadline(),
        early
    );

    let wall_sample = Duration::from_micros(1_000_500);
    assert_eq!(
        bind_deadline(supplied, now, wall_sample, 1002),
        Some(now + Duration::from_micros(1500))
    );
    assert_eq!(bind_deadline(supplied, now, wall_sample, 1000), None);
    assert_eq!(
        bind_deadline(supplied, now, wall_sample, u64::MAX),
        Some(supplied)
    );
}

#[tokio::test(start_paused = true)]
async fn twin_can_answer_at_recorded_epoch_within_the_shared_half_budget() {
    let scope = scoped(OLD, "summary");
    let mut live_twin = control_stamp(SUMMARY);
    live_twin.owner = principal(TWIN);
    let old = described_nonlive(ScopeStatus::Ended, true, true);
    let twin = described_live(live_twin);
    assert!(current_stamp(&scope, &principal(OLD), &twin).is_none());

    let start = Instant::now();
    assert_linked(
        observe(
            &scope,
            true,
            deadline(),
            [
                (OLD, Reply::answer(old.clone()).after(6)),
                (TWIN, Reply::answer(twin.clone()).after(3)),
            ],
        )
        .await,
        1,
        Some("agent-1"),
        Some("project-1"),
    );
    assert_eq!(Instant::now() - start, Duration::from_secs(9));

    let start = Instant::now();
    assert!(matches!(
        observe(
            &scope,
            true,
            deadline(),
            [
                (OLD, Reply::answer(old).after(6)),
                (TWIN, Reply::answer(twin).after(5))
            ]
        )
        .await,
        PayerObservationKind::Uncertain
    ));
    assert_eq!(Instant::now() - start, Duration::from_secs(10));
}

#[tokio::test(start_paused = true)]
async fn an_unsynced_hung_or_undecodable_describe_is_uncertain() {
    let scope = scoped(OWNER, "summary");
    for reply in [
        Reply::answer(described_nonlive(ScopeStatus::NotLive, false, true)),
        Reply::fail("the describer could not decode a wire answer"),
        Reply::hung(),
    ] {
        assert!(matches!(
            observe(&scope, true, deadline(), [(OWNER, reply)]).await,
            PayerObservationKind::Uncertain
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn both_owner_ids_must_confirm_end() {
    let scope = scoped(OLD, "summary");
    let ended = described_nonlive(ScopeStatus::Ended, true, true);
    let synced_not_live = described_nonlive(ScopeStatus::NotLive, true, true);
    let not_configured = described_nonlive(ScopeStatus::NotLive, false, false);
    let awaiting_sync = described_nonlive(ScopeStatus::NotLive, false, true);
    for old in [ended.clone(), not_configured.clone()] {
        for twin in [
            Reply::fail("twin lookup failed"),
            Reply::answer(awaiting_sync.clone()),
            Reply::hung(),
        ] {
            assert!(matches!(
                observe(
                    &scope,
                    true,
                    deadline(),
                    [(OLD, Reply::answer(old.clone())), (TWIN, twin)]
                )
                .await,
                PayerObservationKind::Uncertain
            ));
        }
        for twin in [&ended, &synced_not_live, &not_configured] {
            assert!(matches!(
                observe(
                    &scope,
                    true,
                    deadline(),
                    [
                        (OLD, Reply::answer(old.clone())),
                        (TWIN, Reply::answer(twin.clone()))
                    ]
                )
                .await,
                PayerObservationKind::ScopeEnded
            ));
        }
    }
    assert!(matches!(
        observe(
            &scope,
            true,
            deadline(),
            [
                (OLD, Reply::answer(awaiting_sync)),
                (TWIN, Reply::answer(ended.clone()))
            ]
        )
        .await,
        PayerObservationKind::Uncertain
    ));
    let scope = scoped(OWNER, "summary");
    assert!(matches!(
        observe(&scope, true, deadline(), [(OWNER, Reply::answer(ended))]).await,
        PayerObservationKind::ScopeEnded
    ));
}
