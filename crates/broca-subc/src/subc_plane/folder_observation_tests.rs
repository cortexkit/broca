use std::{
    collections::VecDeque,
    path::Path,
    pin::pin,
    sync::{Arc, Mutex},
};

use async_trait::async_trait;
use broca_fetch_plan::{
    select_folder, FolderDecision, FolderHistory, FolderObservation, FolderSelection, FolderStamp,
    PlanAdmitter, SavedFolder,
};
use broca_protocol::{BindPrincipal, SessionScope};
use subc_protocol::{
    scope::{ParentState, ScopeKind, ScopeStatus},
    Principal,
};
use tokio::sync::oneshot;

use crate::scope_follow_test_support::{ended, live, scope};
use crate::{
    DescribedScope, ModuleScopeDescriber, ScopeDescriber, SubcConnection, SubcPlanAdmitter,
};

const UNAVAILABLE: FolderObservation = FolderObservation::Unavailable { ended_epoch: None };
const OLD_OWNER: &str = "prefrontal-core";
const NEW_OWNER: &str = "prefrontal";
const WORKDIR: &str = if cfg!(windows) {
    r"C:\synthetic-folder"
} else {
    "/synthetic-folder"
};

type DescribeReply = Result<DescribedScope, String>;
type DescribeStep = (String, oneshot::Receiver<DescribeReply>);

struct ScriptedDescriber {
    scope_ref: String,
    steps: Mutex<VecDeque<DescribeStep>>,
}

impl ScriptedDescriber {
    fn new(scope: &SessionScope) -> Self {
        Self {
            scope_ref: scope.scope_ref.clone(),
            steps: Mutex::default(),
        }
    }

    fn expect_lookup(&self, module_id: &str) -> oneshot::Sender<DescribeReply> {
        let (send, receive) = oneshot::channel();
        self.steps
            .lock()
            .unwrap()
            .push_back((module_id.into(), receive));
        send
    }

    fn assert_finished(&self) {
        assert!(self.steps.lock().unwrap().is_empty(), "missing a lookup");
    }
}

#[async_trait]
impl ScopeDescriber for ScriptedDescriber {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> DescribeReply {
        let (module_id, reply) = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected lookup");
        assert_eq!(*owner, Principal::Reserved { module_id });
        assert_eq!(scope_ref, self.scope_ref);
        reply.await.expect("a scripted scope.describe reply")
    }
}

fn admitter() -> SubcPlanAdmitter {
    let (conn, _, _) = SubcConnection::in_process_for_test(7, 1);
    SubcPlanAdmitter::new(Arc::new(conn))
}

async fn observe(scope: &SessionScope, reply: DescribeReply) -> FolderObservation {
    let BindPrincipal::Reserved { module_id } = &scope.owner else {
        panic!("a scripted lookup needs a reserved owner");
    };
    observe_script(scope, [(module_id.as_str(), reply)]).await
}

async fn observe_script<const N: usize>(
    scope: &SessionScope,
    steps: [(&str, DescribeReply); N],
) -> FolderObservation {
    let describer = Arc::new(ScriptedDescriber::new(scope));
    for (module_id, reply) in steps {
        let send = describer.expect_lookup(module_id);
        assert!(send.send(reply).is_ok(), "scripted lookup receiver dropped");
    }
    let observation = admitter()
        .with_scope_describer(describer.clone())
        .observe_folder(scope)
        .await;
    describer.assert_finished();
    observation
}

#[track_caller]
fn assert_observation(actual: FolderObservation, expected: FolderObservation, case: &str) {
    use FolderObservation::*;
    let agrees = match (&actual, &expected) {
        (Live(a), Live(b)) | (ParentPending(a), ParentPending(b)) => {
            a.epoch == b.epoch
                && a.head == b.head
                && a.workdir.as_deref().map(Path::as_os_str)
                    == b.workdir.as_deref().map(Path::as_os_str)
        }
        (Unavailable { ended_epoch: a }, Unavailable { ended_epoch: b })
        | (Ended { epoch: a }, Ended { epoch: b }) => a == b,
        (Unverifiable, Unverifiable) => true,
        _ => false,
    };
    assert!(agrees, "{case}: expected {expected:?}, got {actual:?}");
}

#[tokio::test]
async fn an_unknown_owner_is_unverifiable_even_without_a_describer() {
    let owner = BindPrincipal::Unknown(serde_json::json!({"kind": "future-owner-kind"}));
    let frozen = SessionScope { owner, ..scope(3) };
    assert_observation(
        admitter().observe_folder(&frozen).await,
        FolderObservation::Unverifiable,
        "unknown owner",
    );
}

#[tokio::test]
async fn no_describer_or_failed_lookup_is_unavailable() {
    let mut frozen = scope(3);
    assert_observation(
        admitter().observe_folder(&frozen).await,
        UNAVAILABLE,
        "no describer",
    );
    frozen.owner = BindPrincipal::Reserved {
        module_id: OLD_OWNER.into(),
    };
    assert_observation(
        observe(&frozen, Err("lookup failed".into())).await,
        UNAVAILABLE,
        "lookup failed",
    );
}

#[tokio::test(start_paused = true)]
async fn bounded_folder_observation_keeps_an_end_while_the_renamed_owner_is_silent() {
    use std::time::Duration;
    let mut frozen = scope(3);
    frozen.owner = BindPrincipal::Reserved {
        module_id: OLD_OWNER.into(),
    };
    let describer = Arc::new(ScriptedDescriber::new(&frozen));
    let first = describer.expect_lookup(OLD_OWNER);
    let _silent = describer.expect_lookup(NEW_OWNER);
    let admitter = admitter().with_scope_describer(describer.clone());
    let mut observation = pin!(admitter.observe_folder_within(&frozen, Duration::from_secs(1)));
    assert!(futures::poll!(&mut observation).is_pending());
    tokio::time::advance(Duration::from_millis(700)).await;
    first.send(Ok(ended(4))).unwrap();
    assert!(futures::poll!(&mut observation).is_pending());
    tokio::time::advance(Duration::from_millis(300)).await;
    let std::task::Poll::Ready(answer) = futures::poll!(&mut observation) else {
        panic!("the renamed owner got its own deadline");
    };
    assert_observation(
        answer,
        FolderObservation::Ended { epoch: Some(4) },
        "silent rename",
    );
    describer.assert_finished();
}

#[tokio::test(start_paused = true)]
async fn bounded_folder_observation_on_a_silent_registered_connection() {
    use std::time::Duration;
    let describer = Arc::new(ModuleScopeDescriber::new());
    let (writer, mut peer) = tokio::sync::mpsc::channel(1);
    describer.attach(writer);
    let admitter = admitter().with_scope_describer(describer);
    let scope = scope(3);
    let shortened = Duration::from_secs(1);
    for (bounded, expected) in [(true, shortened), (false, Duration::from_secs(10))] {
        let started = tokio::time::Instant::now();
        let mut observe = pin!(async {
            if bounded {
                admitter.observe_folder_within(&scope, shortened).await
            } else {
                admitter.observe_folder(&scope).await
            }
        });
        let request = tokio::select! {
            reply = &mut observe => panic!("the silent peer was not asked: {reply:?}"),
            request = peer.recv() => request.unwrap(),
        };
        assert_eq!(request.header.ty, subc_protocol::FrameType::Request);
        use subc_protocol::session::ModuleControlRequestFromModule;
        let question: ModuleControlRequestFromModule =
            serde_json::from_slice(&request.body).unwrap();
        assert!(
            matches!(question, ModuleControlRequestFromModule::ScopeDescribe {scope_ref, ..} if scope_ref == scope.scope_ref)
        );
        assert_observation(observe.await, UNAVAILABLE, "registered peer did not answer");
        assert_eq!(started.elapsed(), expected);
    }
}

#[tokio::test]
async fn a_delayed_lookup_waits_for_the_frozen_owners_reply() {
    let frozen = scope(3);
    let BindPrincipal::Reserved { module_id } = &frozen.owner else {
        panic!("a scripted lookup needs a reserved owner");
    };
    let describer = Arc::new(ScriptedDescriber::new(&frozen));
    let send = describer.expect_lookup(module_id);
    let admitter = admitter().with_scope_describer(describer.clone());
    let mut observation = pin!(admitter.observe_folder(&frozen));
    assert!(futures::poll!(&mut observation).is_pending());
    assert!(send.send(Ok(live(4, "none"))).is_ok());
    assert_observation(
        observation.await,
        FolderObservation::Live(FolderStamp {
            epoch: 4,
            head: true,
            workdir: None,
        }),
        "delayed live stamp",
    );
    describer.assert_finished();
}

#[tokio::test]
async fn non_live_answers_distinguish_outage_from_end_and_ignore_any_stamp() {
    let frozen = scope(3);
    let mut not_live = live(5, "none");
    not_live.stamp.as_mut().unwrap().workdir = Some(WORKDIR.into());
    not_live.status = ScopeStatus::NotLive;
    for (synced, configured, expected) in [
        (false, true, UNAVAILABLE),
        (true, true, FolderObservation::Ended { epoch: None }),
        (false, false, FolderObservation::Ended { epoch: None }),
    ] {
        not_live.owner_synced = synced;
        not_live.owner_configured = configured;
        assert_observation(
            observe(&frozen, Ok(not_live.clone())).await,
            expected,
            "not live",
        );
    }
    let mut ended_answer = ended(6);
    ended_answer.stamp = not_live.stamp;
    for epoch in [Some(6), None] {
        ended_answer.scope_epoch = epoch;
        assert_observation(
            observe(&frozen, Ok(ended_answer.clone())).await,
            FolderObservation::Ended { epoch },
            "ended",
        );
    }
}

#[tokio::test]
async fn a_live_stamp_must_match_owner_ref_and_epochs() {
    let frozen = scope(3);
    let mut wrong_owner = live(3, "none");
    wrong_owner.stamp.as_mut().unwrap().owner = Principal::Reserved {
        module_id: "unrelated-owner".into(),
    };
    let mut wrong_ref = live(3, "none");
    wrong_ref.stamp.as_mut().unwrap().scope_ref = "unrelated-scope".into();
    let mut disagreement = live(3, "none");
    disagreement.scope_epoch = Some(4);
    let mut missing_stamp = live(3, "none");
    missing_stamp.stamp = None;
    for (case, reply) in [
        ("wrong owner", wrong_owner),
        ("wrong ref", wrong_ref),
        ("regressing epoch", live(2, "none")),
        ("disagreeing epochs", disagreement),
        ("missing stamp", missing_stamp),
    ] {
        assert_observation(
            observe(&frozen, Ok(reply)).await,
            FolderObservation::Unverifiable,
            case,
        );
    }

    let mut no_answer_epoch = live(4, "none");
    no_answer_epoch.scope_epoch = None;
    assert_observation(
        observe(&frozen, Ok(no_answer_epoch)).await,
        FolderObservation::Live(FolderStamp {
            epoch: 4,
            head: true,
            workdir: None,
        }),
        "no separate answer epoch",
    );
}

#[tokio::test]
async fn a_live_stamp_may_name_the_frozen_owners_reserved_rename_twin() {
    let mut frozen = scope(3);
    frozen.owner = BindPrincipal::Reserved {
        module_id: OLD_OWNER.into(),
    };
    let mut answer = live(3, "none");
    answer.stamp.as_mut().unwrap().owner = Principal::Reserved {
        module_id: NEW_OWNER.into(),
    };
    assert_observation(
        observe(&frozen, Ok(answer)).await,
        FolderObservation::Live(FolderStamp {
            epoch: 3,
            head: true,
            workdir: None,
        }),
        "reserved rename twin in the frozen owner's reply",
    );
}

#[tokio::test]
async fn live_stamps_preserve_frozen_flow_and_run_identity() {
    // Older flow records keep the flow identifier but not the agent identity for comparison.
    let flow = SessionScope {
        flow_id: Some("flow-2".into()),
        ..scope(3)
    };
    let run = SessionScope {
        run_id: Some("run-1".into()),
        agent_id: Some("agent-a".into()),
        ..scope(3)
    };
    for (frozen, same, changed) in [
        (&flow, "flow-2-agent-a", "flow-1-agent-b"),
        (&run, "run-1-agent-a", "run-2-agent-a"),
    ] {
        for epoch in [3, 4] {
            assert_observation(
                observe(frozen, Ok(live(epoch, changed))).await,
                FolderObservation::Unverifiable,
                changed,
            );
            assert_observation(
                observe(frozen, Ok(live(epoch, same))).await,
                FolderObservation::Live(FolderStamp {
                    epoch,
                    head: true,
                    workdir: None,
                }),
                same,
            );
        }
    }
}

#[tokio::test]
async fn live_stamp_provenance_precedes_parent_status() {
    let flow = SessionScope {
        flow_id: Some("flow-1".into()),
        agent_id: Some("agent-a".into()),
        agent_id_frozen: true,
        ..scope(3)
    };
    let run = SessionScope {
        run_id: Some("run-1".into()),
        agent_id: Some("agent-a".into()),
        ..scope(3)
    };
    for parent in [ParentState::Pending, ParentState::Ended] {
        let mut wrong_ref = live(3, "none");
        let stamp = wrong_ref.stamp.as_mut().unwrap();
        stamp.scope_ref = "unrelated-scope".into();
        stamp.parent_state = Some(parent);
        assert_observation(
            observe(&scope(3), Ok(wrong_ref)).await,
            FolderObservation::Unverifiable,
            "wrong ref",
        );

        for (frozen, attrs) in [(&flow, "flow-1-agent-b"), (&run, "run-1-agent-b")] {
            let mut changed_agent = live(3, attrs);
            changed_agent.stamp.as_mut().unwrap().parent_state = Some(parent);
            assert_observation(
                observe(frozen, Ok(changed_agent)).await,
                FolderObservation::Unverifiable,
                "changed agent at the frozen epoch",
            );
        }
    }
}

#[tokio::test]
async fn accepted_parent_status_orders_folder_validation() {
    let frozen = scope(3);
    let mut answer = live(4, "none");
    let stamp = answer.stamp.as_mut().unwrap();
    stamp.parent_state = Some(ParentState::Ended);
    stamp.workdir = Some(String::new());
    assert_observation(
        observe(&frozen, Ok(answer.clone())).await,
        FolderObservation::Ended { epoch: Some(4) },
        "ended parent with malformed workdir",
    );

    for workdir in [None, Some(WORKDIR)] {
        let stamp = answer.stamp.as_mut().unwrap();
        stamp.parent_state = Some(ParentState::Pending);
        stamp.workdir = workdir.map(str::to_owned);
        assert_observation(
            observe(&frozen, Ok(answer.clone())).await,
            FolderObservation::ParentPending(FolderStamp {
                epoch: 4,
                head: true,
                workdir: workdir.map(Into::into),
            }),
            "pending parent",
        );
    }
}

#[tokio::test]
async fn live_workdir_is_absent_absolute_or_unverifiable() {
    let frozen = scope(3);
    let mut answer = live(3, "none");
    for (kind, head) in [
        (ScopeKind::Head, true),
        (ScopeKind::Worker, false),
        (ScopeKind::Ephemeral, false),
    ] {
        answer.stamp.as_mut().unwrap().kind = kind;
        for workdir in [None, Some(WORKDIR)] {
            let stamp = answer.stamp.as_mut().unwrap();
            stamp.workdir = workdir.map(str::to_owned);
            stamp.parent_state = Some(ParentState::Linked);
            assert_observation(
                observe(&frozen, Ok(answer.clone())).await,
                FolderObservation::Live(FolderStamp {
                    epoch: 3,
                    head,
                    workdir: workdir.map(Into::into),
                }),
                "accepted live stamp",
            );
        }
    }
    let with_nul = format!("{WORKDIR}\0suffix");
    for parent in [None, Some(ParentState::Pending)] {
        for (case, workdir) in [
            ("empty", ""),
            ("relative", "relative"),
            ("NUL", with_nul.as_str()),
        ] {
            let stamp = answer.stamp.as_mut().unwrap();
            stamp.workdir = Some(workdir.into());
            stamp.parent_state = parent;
            assert_observation(
                observe(&frozen, Ok(answer.clone())).await,
                FolderObservation::Unverifiable,
                case,
            );
        }
    }
}

fn renamed_scope(module_id: &str, epoch: u64) -> SessionScope {
    SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: module_id.into(),
        },
        ..scope(epoch)
    }
}

fn not_live(configured: bool, synced: bool) -> DescribedScope {
    DescribedScope {
        status: ScopeStatus::NotLive,
        scope_epoch: None,
        owner_synced: synced,
        owner_configured: configured,
        stamp: None,
    }
}

fn live_under(module_id: &str, epoch: u64) -> DescribedScope {
    let mut answer = live(epoch, "none");
    answer.stamp.as_mut().unwrap().owner = Principal::Reserved {
        module_id: module_id.into(),
    };
    answer
}

async fn observe_rename(frozen: DescribeReply, twin: DescribeReply) -> FolderObservation {
    observe_script(
        &renamed_scope(OLD_OWNER, 2),
        [(OLD_OWNER, frozen), (NEW_OWNER, twin)],
    )
    .await
}

#[tokio::test]
async fn a_rename_lookup_asks_the_frozen_owner_then_its_twin_in_either_direction() {
    for (frozen, twin) in [(OLD_OWNER, NEW_OWNER), (NEW_OWNER, OLD_OWNER)] {
        assert_observation(
            observe_script(
                &renamed_scope(frozen, 2),
                [
                    (frozen, Ok(not_live(false, false))),
                    (twin, Ok(live_under(twin, 3))),
                ],
            )
            .await,
            FolderObservation::Live(FolderStamp {
                epoch: 3,
                head: true,
                workdir: None,
            }),
            frozen,
        );
    }
}

#[tokio::test]
async fn a_live_twin_must_meet_the_frozen_end_epoch_before_using_parent_state() {
    for parent in [None, Some(ParentState::Pending), Some(ParentState::Ended)] {
        let mut twin = live_under(NEW_OWNER, 2);
        twin.scope_epoch = None;
        twin.stamp.as_mut().unwrap().parent_state = parent;
        assert_observation(
            observe_rename(Ok(ended(3)), Ok(twin)).await,
            FolderObservation::Unverifiable,
            "live twin below the frozen end",
        );
    }
    assert_observation(
        observe_rename(Ok(ended(3)), Ok(live_under(NEW_OWNER, 3))).await,
        FolderObservation::Live(FolderStamp {
            epoch: 3,
            head: true,
            workdir: None,
        }),
        "live twin at the frozen end epoch",
    );
}

#[tokio::test]
async fn a_failed_or_unsynced_twin_preserves_only_the_frozen_end_floor() {
    for (case, twin) in [
        ("failed lookup", Err("twin lookup failed".into())),
        ("unsynced twin", Ok(not_live(true, false))),
    ] {
        assert_observation(
            observe_rename(Ok(ended(3)), twin.clone()).await,
            FolderObservation::Unavailable {
                ended_epoch: Some(3),
            },
            case,
        );
        assert_observation(
            observe_rename(Ok(not_live(false, false)), twin).await,
            UNAVAILABLE,
            case,
        );
    }
}

#[tokio::test]
async fn two_ended_answers_keep_the_later_epoch_only_when_both_have_one() {
    for (frozen_epoch, twin_epoch, epoch) in [
        (Some(2), Some(4), Some(4)),
        (Some(4), Some(2), Some(4)),
        (Some(2), None, None),
        (None, Some(4), None),
    ] {
        let mut frozen = ended(2);
        frozen.scope_epoch = frozen_epoch;
        let mut twin = ended(4);
        twin.scope_epoch = twin_epoch;
        assert_observation(
            observe_rename(Ok(frozen), Ok(twin)).await,
            FolderObservation::Ended { epoch },
            "both owners ended",
        );
    }
}

#[tokio::test]
async fn only_a_configured_synced_twin_without_a_scope_drops_the_frozen_end_epoch() {
    for (twin, epoch) in [
        (not_live(true, true), None),
        (not_live(false, false), Some(3)),
    ] {
        assert_observation(
            observe_rename(Ok(ended(3)), Ok(twin)).await,
            FolderObservation::Ended { epoch },
            "frozen end with a non-live twin",
        );
    }
}

#[tokio::test]
async fn a_configured_non_live_frozen_owner_yields_to_an_ended_twin_not_an_empty_one() {
    for (frozen, twin, expected) in [
        (not_live(true, false), not_live(true, true), UNAVAILABLE),
        (
            not_live(true, false),
            ended(4),
            FolderObservation::Ended { epoch: Some(4) },
        ),
    ] {
        assert_observation(
            observe_rename(Ok(frozen), Ok(twin)).await,
            expected,
            "non-live frozen owner",
        );
    }
}

fn saved_folder(epoch: u64) -> SavedFolder {
    SavedFolder {
        stamp: FolderStamp {
            epoch,
            head: true,
            workdir: Some(WORKDIR.into()),
        },
        usable: true,
    }
}

#[track_caller]
fn assert_revoked(selection: &FolderSelection, saved: &SavedFolder) {
    let update = selection.save.as_ref().expect("save the revocation");
    assert!(!update.usable);
    assert_eq!(update.stamp.epoch, saved.stamp.epoch);
    assert_eq!(update.stamp.head, saved.stamp.head);
    assert!(
        update.stamp.workdir.as_deref().map(Path::as_os_str)
            == saved.stamp.workdir.as_deref().map(Path::as_os_str),
        "revoking the stamp should not change its workdir"
    );
}

#[tokio::test]
async fn an_unreadable_twin_waits_instead_of_checking_the_folder_older_than_the_frozen_end() {
    let saved = saved_folder(2);
    let observation = observe_rename(Ok(ended(3)), Err("twin lookup failed".into())).await;
    let selection = select_folder(
        observation,
        Some(&saved),
        2,
        FolderHistory::HadFolder,
        false,
    );
    assert!(
        matches!(selection.decision, FolderDecision::Wait),
        "{selection:?}"
    );
    assert_revoked(&selection, &saved);
}

#[tokio::test]
async fn two_ended_owners_revoke_the_saved_folder_at_the_later_end_epoch() {
    let saved = saved_folder(4);
    let observation = observe_rename(Ok(ended(2)), Ok(ended(4))).await;
    let selection = select_folder(
        observation,
        Some(&saved),
        4,
        FolderHistory::HadFolder,
        false,
    );
    assert!(
        matches!(selection.decision, FolderDecision::Ended { epoch: Some(4) }),
        "{selection:?}"
    );
    assert_revoked(&selection, &saved);
}
