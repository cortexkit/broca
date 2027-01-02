use super::*;
use broca_core::{provider::StubProvider, stub_plane::StubToolPlane, RunControl, RunRequest};
use broca_protocol::content::{AssistantMessage, ContentBlock};
use broca_protocol::spend_budget::{Period, Scope, SpendLimit};
use broca_protocol::{
    FinishReason, MessageId, NormalizedEvent, PauseReason, ProviderControl, RunId,
};
use broca_session_store::backend::{MemoryBackend, SessionAddr, SessionBackend};
use broca_session_store::checkpoint::Checkpoint;
use broca_session_store::codec::{Message as _, Raw, Value as _};
use broca_session_store::head::{self, SessionTriple};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::log::{self, ChainBase, LogEncoder};
use broca_session_store::record::{Pause, Record, RoutingAdmission, SpendLimitPause};
use broca_session_store::session::{Session, SessionError};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crate::account_move::{AccountContinue, Answer, Wall};
use crate::parts::MemoryParts;
use crate::run::Seams;
use crate::writer::Writer;

#[path = "spend_limit_audit_tests/exact.rs"]
mod exact;

const RUN: &str = "example-run";
const HOLD: &str = "example-hold";

struct Owner {
    replies: Mutex<VecDeque<(Duration, BudgetReply)>>,
    requests: Mutex<Vec<VerdictRequest>>,
    reserved: Mutex<BTreeMap<String, u64>>,
    removed: AtomicBool,
    prices: AtomicBool,
}

impl Owner {
    fn new(replies: impl IntoIterator<Item = BudgetReply>) -> Arc<Self> {
        Self::delayed(replies.into_iter().map(|reply| (Duration::ZERO, reply)))
    }

    fn delayed(replies: impl IntoIterator<Item = (Duration, BudgetReply)>) -> Arc<Self> {
        Arc::new(Self {
            replies: Mutex::new(replies.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
            reserved: Mutex::new(BTreeMap::new()),
            removed: AtomicBool::new(false),
            prices: AtomicBool::new(false),
        })
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Owner {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }
    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        self.prices.load(Ordering::Relaxed).then(|| CostSchedule {
            input: Some(1.0),
            output: Some(2.0),
            ..Default::default()
        })
    }
    async fn removed(&self) -> bool {
        self.removed.load(Ordering::Relaxed)
    }
    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: Instant,
    ) -> BudgetReply {
        self.requests.lock().unwrap().push(request.clone());
        let (delay, reply) = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted budget reply");
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if matches!(
            &reply,
            BudgetReply::Answer(verdict) if matches!(verdict.as_ref(), Verdict::Allow { hold_id: Some(_), .. })
        ) {
            self.reserved
                .lock()
                .unwrap()
                .entry(request.request_id)
                .or_insert(request.est_cost_nanos);
        }
        reply
    }
    async fn release(&self, _: crate::spend_limit::HoldRelease<'_>) -> bool {
        true
    }
}

fn session() -> BindIdentity {
    BindIdentity::new("/example", "budget", "session")
}

fn selection() -> AuthSelection {
    serde_json::from_value(
        serde_json::json!({"credential_id": "example-key", "auth_method": "apikey"}),
    )
    .unwrap()
}

fn cost(nanos: u64) -> StepCost {
    StepCost {
        nanos,
        unpriced: false,
    }
}

fn held() -> BudgetReply {
    BudgetReply::answer(Verdict::allow_with_hold(HOLD, 60_000))
}
fn unlimited() -> BudgetReply {
    BudgetReply::answer(Verdict::allow())
}
fn limit() -> SpendLimit {
    SpendLimit::new(Scope::Overall, Period::Day, 20, 20, 60_000)
}
fn refuse() -> BudgetReply {
    BudgetReply::answer(Verdict::Refuse { limit: limit() })
}
fn pending() -> BudgetReply {
    BudgetReply::answer(Verdict::Pending {
        limit: limit(),
        card_id: "example-card".into(),
    })
}

#[tokio::test]
async fn spend_limit_audit_lost_first_reply_cannot_authorize_step_two() {
    // The owner placed the hold, but its first reply never reached the runner.
    let owner = Owner::new([BudgetReply::Unavailable, held(), refuse()]);
    let run = RunBudget::new(owner.clone(), session());
    assert!(run
        .check(None, RUN, &selection(), 1, cost(21), None)
        .await
        .unwrap()
        .is_none());
    let pause = run
        .check(None, RUN, &selection(), 2, cost(34), None)
        .await
        .unwrap()
        .expect("step two must check its own estimate");
    assert_eq!(pause.request_id, "example-run:step-2");
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests[0].est_cost_nanos, 0);
    assert_eq!(requests[1].request_id, RUN);
    assert_eq!(requests[1].est_cost_nanos, 0);
    assert_eq!(requests[2].hold_id.as_deref(), Some(HOLD));
}

#[tokio::test]
async fn spend_limit_audit_hold_first_placed_on_step_two_reserves_once_after_a_cut() {
    let owner = Owner::new([unlimited(), held(), held(), held(), held()]);
    let run = RunBudget::new(owner.clone(), session());
    assert!(run
        .check(None, RUN, &selection(), 1, cost(21), None)
        .await
        .unwrap()
        .is_none());
    assert!(run
        .check(None, RUN, &selection(), 2, cost(34), None)
        .await
        .unwrap()
        .is_none());
    drop(run);
    let cold = RunBudget::new(owner.clone(), session());
    assert!(cold
        .check(None, RUN, &selection(), 2, cost(34), None)
        .await
        .unwrap()
        .is_none());
    assert_eq!(owner.reserved.lock().unwrap().values().sum::<u64>(), 34);
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests[2], requests[4]);
    assert_eq!(requests[2].request_id, "example-run:step-2");
    assert_eq!(requests[3].est_cost_nanos, 0);
}

#[tokio::test]
async fn spend_limit_audit_open_is_attempted_again_after_a_failed_cold_check() {
    let owner = Owner::new([BudgetReply::Unavailable, held(), pending()]);
    let cold = RunBudget::new(owner.clone(), session());
    assert!(cold
        .check(None, RUN, &selection(), 2, cost(21), None)
        .await
        .unwrap()
        .is_none());
    let pause = cold
        .check(None, RUN, &selection(), 3, cost(34), None)
        .await
        .unwrap()
        .expect("step three still extends a recovered hold");
    assert_eq!(pause.request_id, "example-run:step-3");
    assert_eq!(pause.detail.card_id.as_deref(), Some("example-card"));
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[1].est_cost_nanos, 0);
}

#[tokio::test]
async fn spend_limit_audit_a_cold_open_refusal_is_the_pause_answer() {
    for (reply, card) in [(refuse(), None), (pending(), Some("example-card"))] {
        let owner = Owner::new([reply, unlimited()]);
        let cold = RunBudget::new(owner.clone(), session());
        let pause = cold
            .check(None, RUN, &selection(), 2, cost(34), None)
            .await
            .unwrap()
            .expect("a refusal on the open ask still parks the run");
        assert_eq!(pause.request_id, RUN);
        assert_eq!(pause.question, SpendLimitQuestion::BudgetOwner);
        assert_eq!(pause.detail.limit, limit());
        assert_eq!(pause.detail.card_id.as_deref(), card);
        assert_eq!(owner.requests.lock().unwrap().len(), 1);
    }
}

/// Every question that opens the hold or finds it again names the run's second admission. The
/// questions about its steps keep the run id.
#[tokio::test]
async fn spend_limit_a_second_admission_names_each_question_that_opens_the_hold() {
    const SECOND: &str = "example-run:0123456789abcdef";
    let admitted_twice = |owner: &Arc<Owner>| {
        let run = RunBudget::new(owner.clone(), session());
        run.placement
            .set(HoldPlacement::Legacy(SECOND.into()))
            .unwrap();
        Arc::new(run)
    };
    let asked = |owner: &Arc<Owner>| -> Vec<String> {
        let requests = owner.requests.lock().unwrap();
        for ask in requests.iter() {
            assert!(ask.est_covers.is_none());
            if ask.request_id == SECOND {
                assert_eq!(ask.est_cost_nanos, 0);
                assert!(ask.max_cost_nanos.is_none());
                assert!(ask.hold_id.is_none());
            } else {
                assert_eq!(ask.est_cost_nanos, 21);
                assert_eq!(ask.hold_id.as_deref(), Some(HOLD));
            }
        }
        requests.iter().map(|ask| ask.request_id.clone()).collect()
    };

    let owner = Owner::new([held(), held()]);
    let run = admitted_twice(&owner);
    let paused = run.check(None, RUN, &selection(), 1, cost(21), None).await;
    assert!(paused.unwrap().is_none());
    assert_eq!(asked(&owner), [SECOND, "example-run:step-1"]);

    let owner = Owner::new([held(), held()]);
    let run = admitted_twice(&owner);
    assert!(
        run.reserve_fallback(None, RUN, 1, 1, &selection(), 21)
            .await
    );
    assert_eq!(asked(&owner), [SECOND, "example-run:step-1:fallback-1"]);

    // The pause keeps the id of the question that was refused, and waking repeats it.
    let owner = Owner::new([refuse(), held(), held()]);
    let run = admitted_twice(&owner);
    let paused = run.check(None, RUN, &selection(), 1, cost(21), None).await;
    assert_eq!(paused.unwrap().unwrap().request_id, SECOND);
    let held_quote = run.held_request(1).unwrap();
    assert!(matches!(
        run.recheck(None, RUN, 1, held_quote, &CancellationToken::new(), false)
            .await,
        Recheck::Ready
    ));
    assert_eq!(asked(&owner), [SECOND, SECOND, "example-run:step-1"]);

    // A run that ends in another process than it started in looks its hold up first.
    let owner = Owner::new([held()]);
    let run = admitted_twice(&owner);
    let account = || async {
        Ok(Some(ReleaseAccount {
            scope: None,
            selection: selection(),
        }))
    };
    run.release(RUN, account).await;
    assert_eq!(asked(&owner), [SECOND]);
    assert!(!run.has_hold());
}

/// The spending service's holds by request id, as its contract keeps them. A lookup that names a
/// request id and no `hold_id` finds the hold for that id, or opens a new hold under that id.
struct HoldsByRequestId {
    holds: Mutex<BTreeMap<String, String>>,
    asked: Mutex<Vec<(VerdictRequest, Question)>>,
    released: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl BudgetOwner for HoldsByRequestId {
    fn needs_check(&self, _: &AuthSelection) -> bool {
        true
    }
    fn rates(&self, _: &str, _: &str) -> Option<CostSchedule> {
        None
    }
    async fn verdict(
        &self,
        _: &BindIdentity,
        _: Option<&SessionScope>,
        request: VerdictRequest,
        question: Question,
        _: Instant,
    ) -> BudgetReply {
        self.asked.lock().unwrap().push((request.clone(), question));
        let hold = match &request.hold_id {
            Some(hold) => hold.clone(),
            None => {
                let mut holds = self.holds.lock().unwrap();
                let next = format!("hold-{}", holds.len() + 1);
                holds
                    .entry(request.request_id.clone())
                    .or_insert(next)
                    .clone()
            }
        };
        BudgetReply::answer(Verdict::allow_with_hold(hold, 60_000))
    }
    async fn release(&self, release: crate::spend_limit::HoldRelease<'_>) -> bool {
        let hold_id = release.hold_id.to_owned();
        self.released.lock().unwrap().push(hold_id);
        true
    }
}

/// A pending card is not a hold. After the owner refuses a cleanup lookup, asking again
/// could take a later approval even though the run has finished.
#[tokio::test]
async fn spend_limit_cleanup_stops_on_a_pending_cards_refusal_but_not_on_a_lost_reply() {
    let owner = Owner::new([BudgetReply::Unavailable, refuse()]);
    let run = RunBudget::new(owner.clone(), session());
    let account = || async {
        Ok(Some(ReleaseAccount {
            scope: None,
            selection: selection(),
        }))
    };
    let deadline = Instant::now() + RELEASE_WINDOW;
    assert!(!run.try_cleanup(RUN, &account, deadline).await);
    assert!(run.try_cleanup(RUN, &account, deadline).await);
    assert_eq!(owner.requests.lock().unwrap().len(), 2);
    assert!(!run.has_hold());
}

#[tokio::test]
async fn mid_run_model_retirement_treats_no_hold_on_the_exact_placement_as_done() {
    let id = "example-run:0123456789abcdef";
    let owner = Owner::new([BudgetReply::answer(Verdict::allow())]);
    let run = RunBudget::new(owner.clone(), session());
    run.model_placement(id.into());
    let account = || async {
        Ok(Some(ReleaseAccount {
            scope: None,
            selection: selection(),
        }))
    };
    assert!(
        run.try_cleanup(RUN, &account, Instant::now() + RELEASE_WINDOW)
            .await
    );
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].request_id, id);
    assert_eq!(requests[0].est_cost_nanos, 0);
    assert!(requests[0].hold_id.is_none());
}

/// A run admitted twice loses its hold's id in memory while its hold still exists at the spending
/// service. Giving its hold back then looks it up through the question it noted (`last_checked`),
/// and that question must carry the admission id, not the run id: a lookup under the run id would
/// find or open another hold and give that one back, leaving the run's own hold standing.
#[tokio::test]
async fn spend_limit_a_lost_hold_id_is_found_for_release_by_the_second_admission() {
    const SECOND: &str = "example-run:0123456789abcdef";
    let owner = Arc::new(HoldsByRequestId {
        holds: Mutex::default(),
        asked: Mutex::default(),
        released: Mutex::default(),
    });
    let run = Arc::new(RunBudget::new(owner.clone(), session()));
    run.placement
        .set(HoldPlacement::Legacy(SECOND.into()))
        .unwrap();
    // The second step's question names the hold, which the lookup must not do.
    for step in 1..=2 {
        let pause = run
            .check(None, RUN, &selection(), step, cost(21), None)
            .await;
        assert!(pause.unwrap().is_none(), "step {step}");
    }
    assert_eq!(
        owner
            .asked
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .0
            .hold_id
            .as_deref(),
        Some("hold-1")
    );
    // The hold under SECOND exists at the spending service, but its id is no longer in memory.
    assert_eq!(run.state.lock().unwrap().hold_id.as_deref(), Some("hold-1"));
    run.state.lock().unwrap().hold_id = None;
    owner.asked.lock().unwrap().clear();

    // Returning no recorded sign-in proves release used its noted question: when last_checked is
    // missing, this reader's `Ok(None)` ends the cleanup without asking anyone.
    run.release(RUN, || async { Ok::<Option<ReleaseAccount>, String>(None) })
        .await;

    assert_eq!(
        owner.released.lock().unwrap().as_slice(),
        ["hold-1".to_owned()]
    );
    assert!(!run.has_hold());
    {
        let holds = owner.holds.lock().unwrap();
        assert!(holds.contains_key(SECOND), "{holds:?}");
        assert!(
            !holds.contains_key(RUN),
            "no hold under the run id: {holds:?}"
        );
    }
    let asked = owner.asked.lock().unwrap();
    assert_eq!(asked.len(), 1, "one release lookup, got {}", asked.len());
    let (request, question) = &asked[0];
    assert_eq!(request.request_id, SECOND);
    assert_eq!(request.est_cost_nanos, 0);
    assert_eq!(request.hold_id, None);
    assert!(*question == Question::Release);
}

#[tokio::test]
async fn spend_limit_audit_cold_extension_wakes_when_open_finds_no_limit() {
    let owner = Owner::new([unlimited()]);
    let cold = RunBudget::new(owner.clone(), session());
    let held = Quote {
        request: request("example-run:step-2", &selection(), 34),
        reprice_usage: None,
        unpriced: false,
    };
    assert!(matches!(
        cold.recheck(None, RUN, 2, held, &CancellationToken::new(), false)
            .await,
        Recheck::Ready
    ));
    assert_eq!(owner.requests.lock().unwrap().len(), 1);
    assert!(cold.is_checked(2));
}

#[tokio::test(start_paused = true)]
async fn spend_limit_audit_both_verdicts_share_one_dispatch_deadline() {
    let delay = Duration::from_millis(200);
    let owner = Owner::delayed([(delay, held()), (delay, held())]);
    let cold = RunBudget::new(owner.clone(), session());
    let selection = selection();
    let check = cold.check(None, RUN, &selection, 2, cost(34), None);
    tokio::pin!(check);
    assert!(futures::poll!(&mut check).is_pending());
    tokio::time::advance(delay).await;
    assert!(futures::poll!(&mut check).is_pending());
    assert_eq!(owner.requests.lock().unwrap().len(), 2);
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(matches!(
        futures::poll!(&mut check),
        std::task::Poll::Ready(Ok(None))
    ));
}

#[tokio::test(start_paused = true)]
async fn spend_limit_recheck_audit_timed_out_extension_does_not_spend_the_next_deadline_reopening()
{
    let owner = Owner::delayed([
        (Duration::ZERO, held()),
        (Duration::from_millis(301), held()),
        (Duration::from_millis(200), refuse()),
    ]);
    let budget = RunBudget::new(owner.clone(), session());
    assert!(budget
        .check(None, RUN, &selection(), 1, cost(21), None)
        .await
        .unwrap()
        .is_none());
    let pause = budget
        .check(None, RUN, &selection(), 2, cost(34), None)
        .await
        .unwrap()
        .expect("the next extension still gets a verdict");
    assert_eq!(pause.request_id, "example-run:step-2");
    let requests = owner.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].hold_id.as_deref(), Some(HOLD));
    assert_eq!(requests[2].est_cost_nanos, 34);
}

#[tokio::test]
async fn spend_limit_unknown_scope_refusal_pauses_and_round_trips() {
    let wire = br#"{"decision":"refuse","limit":{"scope":"workspace","id":"example-workspace","period":"day","limit_nanos":20,"spent_nanos":19,"resets_at_ms":60000}}"#;
    let refusal: Verdict =
        serde_json::from_slice(wire).expect("an unfamiliar scope is still a budget answer");
    let owner = Owner::new([held(), BudgetReply::answer(refusal)]);
    let budget = RunBudget::new(owner, session());
    let evidence = budget
        .check(None, RUN, &selection(), 1, cost(21), None)
        .await
        .unwrap()
        .expect("the refused step must pause, not send");
    assert_eq!(evidence.detail.limit.scope.as_str(), "workspace");
    assert_eq!(evidence.request_id, "example-run:step-1");
    let bytes = Record::Pause(Pause {
        run_id: RUN.into(),
        reason: broca_protocol::PauseReason::SpendLimit,
        ts_ms: Some(1_000),
        error: None,
        account_limit: None,
        spend_limit: Some(evidence.clone()),
        unsettled: None,
        routing_admission: None,
    })
    .encode_body();
    let decoded = Record::decode(77, &bytes).unwrap();
    let Record::Pause(pause) = &decoded else {
        panic!("expected a Pause")
    };
    assert_eq!(pause.spend_limit.as_deref(), Some(evidence.as_ref()));
    assert_eq!(decoded.encode_body(), bytes);
}

/// The ids of the two forms of a step's question never meet, nor do they meet a fallback's. An id
/// that the suffix would push over the contract's bound isn't used: such a step keeps the form
/// with an estimate.
#[test]
fn spend_limit_step_ids_tell_the_form_and_stay_within_the_contracts_bound() {
    assert_eq!(priced_step_id(RUN, 2), "example-run:step-2");
    let unpriced = unpriced_step_id(RUN, 2).unwrap();
    assert_eq!(unpriced, "example-run:step-2:unpriced");
    for (id, form) in [
        ("example-run:step-2", Some(false)),
        ("example-run:step-2:unpriced", Some(true)),
        ("example-run:step-2:fallback-1", None),
        ("example-run:step-1:unpriced", None),
        ("example-run", None),
    ] {
        assert_eq!(asked_unpriced(RUN, 2, id), form, "{id}");
    }

    let valid = |id: &str| {
        broca_protocol::spend_budget::UnpricedVerdictRequest::new(id, Kind::Model)
            .validate()
            .is_ok()
    };
    let longest = "r".repeat(MAX_REQUEST_ID_BYTES - ":step-2:unpriced".len());
    assert!(valid(&unpriced_step_id(&longest, 2).unwrap()));
    let longer = format!("{longest}r");
    assert!(!valid(&format!("{longer}:step-2:unpriced")));
    assert!(valid(&priced_step_id(&longer, 2)));
    assert_eq!(unpriced_step_id(&longer, 2), None);
    assert_eq!(
        asked_unpriced(&longer, 2, &format!("{longer}:step-2")),
        Some(false)
    );
}

struct WakeAccounts {
    budget: Arc<RunBudget>,
    continuation_requests: AtomicUsize,
    routing_refusal: Option<SpendLimitPause>,
}

#[async_trait::async_trait]
impl AccountContinue<StubProvider> for WakeAccounts {
    async fn ask(&self, _: &Wall<'_>) -> Answer<StubProvider> {
        self.continuation_requests.fetch_add(1, Ordering::Relaxed);
        Answer::Ignored
    }

    fn adopted(&self, _: &AuthSelection) {
        panic!("no account move was offered");
    }

    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.budget)
    }

    fn recheck_spend_limit(&self) -> bool {
        true
    }

    fn spend_at_admission(&self) -> Option<&SpendLimitPause> {
        self.routing_refusal.as_ref()
    }
}

fn saved_envelope() -> Value {
    json!({
            "params": {
                "provider": "stub", "model": "m", "affinity_model": "m",
                "conversation_key": "example-conversation", "admission_id": RUN,
                "mode": "admit", "caller": {"runner": "broca"},
                "initial_input_bytes": 16, "initial_input_estimated": true, "hold_wait_max_s": 1,
                "candidates": {"view_digest": "example-view", "accounts": [
                    {"account_id": "example-account", "credential_id": "example-key"}
                ]}
            },
            "auth_method": "apikey", "conversation_key_source": "caller"
    })
}

fn saved_admission() -> RoutingAdmission {
    RoutingAdmission::from_json(saved_envelope(), RUN, false).unwrap()
}

// Simulate history written elsewhere, after confirming the real appender refuses the pair.
async fn append_fixture_frame(
    backend: &MemoryBackend,
    addr: &SessionAddr,
    key: &DeploymentKey,
    next: u64,
    record: Record,
) {
    let (stored, version) = backend.read_head(addr).await.unwrap().unwrap();
    let (head, data_key) = head::open(&stored, key).unwrap();
    let open = head.open_log.unwrap();
    let end = backend.log_end(addr, &open.change).await.unwrap();
    let bytes = backend.read_log(addr, &open.change, 0..end).await.unwrap();
    let bind = [head.session_id.0, open.change.0].concat();
    let frame_key = data_key.frame_key();
    let read = log::read(&bytes, &frame_key, &bind, open.synced_len, |body| {
        let checkpoint = Checkpoint::decode(body).map_err(|error| error.to_string())?;
        Ok(ChainBase {
            transcript: checkpoint.transcript_base,
            ledger: checkpoint.ledger_base,
        })
    })
    .unwrap();
    let encoded = LogEncoder::resume(frame_key, bind, &read, next)
        .batch(&[record])
        .unwrap();
    backend
        .append_log(addr, &open.change, &encoded.bytes, end, version, true)
        .await
        .unwrap();
}

enum ChangeToPause {
    None,
    MisplacedEvidence(SpendLimitQuestion),
    InvalidPlacement,
    MarkedWithoutHold,
    MarkedMissingPrice,
    Replay(Replay),
}

struct Replay {
    label: &'static str,
    marker: Option<String>,
    recorded_account: bool,
    grant_on_start: bool,
    render: Option<Option<Value>>,
    pause: Pause,
    usable: bool,
}

async fn resume_spending_pause(change: ChangeToPause) {
    let marked_without_hold = matches!(change, ChangeToPause::MarkedWithoutHold);
    let missing_price = matches!(change, ChangeToPause::MarkedMissingPrice);
    let marked = marked_without_hold || missing_price;
    let backend = MemoryBackend::default();
    let addr = SessionAddr("5e55105e55105e55".into());
    let triple = SessionTriple {
        project_root: "/example".into(),
        harness: "budget".into(),
        session: "session".into(),
    };
    let key = DeploymentKey::new(1, &[7; 32]).creating(Cipher::None);
    let mut store = Session::create(&backend, addr.clone(), triple.clone(), &key, false)
        .await
        .unwrap();
    let mut parts = MemoryParts::default();
    let owner = if missing_price {
        Owner::new([held(), pending(), held(), unlimited()])
    } else if marked_without_hold {
        Owner::new([held(), pending(), unlimited()])
    } else {
        Owner::new([refuse(), unlimited()])
    };
    let make_accounts = |routing_refusal| WakeAccounts {
        budget: Arc::new(RunBudget::new(owner.clone(), session())),
        continuation_requests: AtomicUsize::new(0),
        routing_refusal,
    };
    let accounts = make_accounts(None);
    let cold_accounts = make_accounts(match &change {
        ChangeToPause::Replay(replay) => replay.pause.spend_limit.as_deref().cloned(),
        _ => None,
    });
    let provider = StubProvider::new(vec![vec![
        NormalizedEvent::Control(ProviderControl::AssistantMessage {
            message: AssistantMessage {
                message_id: MessageId("example-reply".into()),
                content: vec![ContentBlock::Text {
                    text: "Done".into(),
                }],
            },
        }),
        NormalizedEvent::Control(ProviderControl::Finished {
            usage: Usage::default(),
            finish_reason: FinishReason::Stop,
            retries_used: 0,
        }),
    ]]);
    let mut seams = Seams {
        provider: &provider,
        tools: &StubToolPlane::new(),
        bind: session(),
        out: None,
        ordered: None,
        cancel: Default::default(),
        stop: Default::default(),
        accepting_drain: None,
        held: None,
        approval: &broca_core::capability::AllowAll,
        hook_plane: None,
        now_ms: &|| 1_000,
        session_address: None,
        compaction_plane: None,
        compaction_session: None,
        compaction_changes: false,
        keep_warm: None,
        shutdown_seal: None,
        account_reports: None,
        max_same_account_wait: Default::default(),
        auth_selection: Some(selection()),
        step_progress: None,
        model_call_ready: None,
        pause_for_auth_at_start: None,
        account_continue: Some(&accounts),
        steer_yields: None,
    };
    let mut request = RunRequest::from_submission(
        serde_json::from_value(serde_json::json!({
            "model": {"provider_module_id": "stub", "model_id": "m"},
            "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
        }))
        .unwrap(),
        RunId(RUN.into()),
        session(),
        broca_protocol::SubmissionId("example-submission".into()),
    );
    let control = RunControl {
        auth_selection: Some(selection()),
        ..Default::default()
    };
    let admission = crate::admit::admission(
        &mut request,
        &control,
        &provider,
        store.operations(),
        Some(1_000),
    )
    .unwrap();
    let parked = crate::run::run(&mut store, &mut parts, admission, &seams)
        .await
        .unwrap();
    assert_eq!(parked.paused, Some(PauseReason::SpendLimit));
    assert_eq!(
        owner.requests.lock().unwrap().len(),
        if marked { 2 } else { 1 }
    );
    assert!(provider.calls().is_empty());
    owner.requests.lock().unwrap().clear();

    let malformed = matches!(change, ChangeToPause::MisplacedEvidence(_));
    if let ChangeToPause::MisplacedEvidence(question) = &change {
        let (_, Record::Pause(mut pause)) = store.open_log_records().await.unwrap().pop().unwrap()
        else {
            panic!("the refused run must end at a spending pause");
        };
        pause.spend_limit.as_mut().unwrap().question = question.clone();
        pause.routing_admission = Some(Box::new(saved_admission()));
        let malformed = Record::Pause(pause);
        assert!(matches!(
            store.append(std::slice::from_ref(&malformed), true).await,
            Err(SessionError::InvalidRoutingAdmission(_))
        ));
        let next = store.next_seq();
        drop(store);
        append_fixture_frame(&backend, &addr, &key, next, malformed).await;
        store = Session::load(&backend, addr.clone(), &triple, &key)
            .await
            .unwrap();
        let decoded = store
            .open_log_records()
            .await
            .unwrap()
            .into_iter()
            .find_map(|(seq, record)| match record {
                Record::Pause(pause) if seq == next => Some(pause),
                _ => None,
            })
            .expect("the reopened log must contain the decoded pause");
        assert!(decoded.routing_admission.is_some());
        assert!(decoded.validated_routing_admission(false).is_err());
    }

    let invalid = matches!(change, ChangeToPause::InvalidPlacement);
    let second = broca_records::admission_id::second_admission_id(RUN, 2);
    if invalid || marked {
        // The invalid claim never decodes. For the valid claim, start directly at the later step
        // pause so the test observes hold recovery without making a new routing request.
        let run = store.operations.run.as_mut().unwrap();
        let start = run.start.as_mut().unwrap();
        start.submission_id = Some(format!("sub-{RUN}"));
        start.send_id = Some("fixture-send".into());
        let selected = start.auth_selection.take();
        run.refrozen_auth = selected;
        start.run_choices.as_mut().unwrap()["record"]["queued_placement_id"] = if invalid {
            serde_json::Value::Null
        } else {
            serde_json::json!(second)
        };
        assert_eq!(start.queued_placement_id().is_err(), invalid);
    }
    if let ChangeToPause::Replay(replay) = &change {
        let next = store.next_seq();
        drop(store);
        append_fixture_frame(
            &backend,
            &addr,
            &key,
            next,
            Record::Pause(replay.pause.clone()),
        )
        .await;
        store = Session::load(&backend, addr, &triple, &key).await.unwrap();
        let run = store.operations.run.as_mut().unwrap();
        if let Some(wire_mode) = &replay.render {
            let config = crate::run::run_config_of_run(run, &parts).unwrap();
            let mut render = config.frozen_render_config;
            let members = render.as_object_mut().unwrap();
            match wire_mode {
                Some(mode) => {
                    members.insert("wire_mode".into(), mode.clone());
                }
                None => {
                    members.remove("wire_mode");
                }
            }
            run.refrozen_render = Some(json!({
                "renderer_version": config.renderer_version, "render_config": render,
            }));
        }
        let start = run.start.as_mut().unwrap();
        if !replay.grant_on_start {
            let auth = start.auth_selection.take();
            if replay.recorded_account {
                run.refrozen_auth = auth;
            }
        } else {
            start.auth_selection.as_mut().unwrap()["account_decision"] = json!({
                "path": "routed", "admission_id": second,
            });
        }
        if let Some(marker) = &replay.marker {
            start.submission_id = Some(format!("sub-{RUN}"));
            start.send_id = Some("fixture-send".into());
            start.run_choices.as_mut().unwrap()["record"]["queued_placement_id"] = json!(marker);
        }
        assert_eq!(
            start.queued_placement_id().unwrap(),
            replay.marker.as_deref()
        );
    }
    let replay = match &change {
        ChangeToPause::Replay(replay) => Some(replay),
        _ => None,
    };
    let accounts = if invalid || marked || replay.is_some() {
        &cold_accounts
    } else {
        &accounts
    };
    seams.account_continue = Some(accounts);
    owner.prices.store(!missing_price, Ordering::Relaxed);

    let next = store.next_seq();
    let result = Box::pin(crate::run::resume(&mut store, &parts, &seams))
        .await
        .unwrap();
    if missing_price {
        {
            let requests = owner.requests.lock().unwrap();
            let asked: Vec<_> = requests
                .iter()
                .map(|r| {
                    (
                        r.request_id.as_str(),
                        r.est_cost_nanos,
                        r.hold_id.as_deref(),
                    )
                })
                .collect();
            assert_eq!(
                provider.calls().len(),
                0,
                "price missing on a paused step: asked {asked:?}, pause {:?}",
                result.paused
            );
            assert_eq!(result.paused, Some(PauseReason::SpendLimit));
            assert_eq!(store.next_seq(), next);
            assert!(asked.is_empty());
        }
        owner.prices.store(true, Ordering::Relaxed);
        let retried = Box::pin(crate::run::resume(&mut store, &parts, &seams))
            .await
            .unwrap();
        assert_eq!(retried.reason, broca_protocol::RunFinishReason::Completed);
        assert_eq!(provider.calls().len(), 1);
        let requests = owner.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].request_id, second);
        assert_eq!(requests[1].request_id, priced_step_id(RUN, 1));
        assert!(requests[1].est_cost_nanos > 0);
        assert_eq!(requests[1].hold_id.as_deref(), Some(HOLD));
        return;
    }
    if malformed || invalid || marked_without_hold || replay.is_some() {
        assert_eq!(result.paused, Some(PauseReason::SpendLimit));
        assert!(provider.calls().is_empty());
        assert_eq!(accounts.continuation_requests.load(Ordering::Relaxed), 0);
        assert_eq!(store.next_seq(), next);
    }
    if let Some(replay) = replay {
        assert_eq!(
            accounts.budget.latest().is_some(),
            replay.usable,
            "{}",
            replay.label
        );
        assert!(
            owner.requests.lock().unwrap().is_empty(),
            "{}",
            replay.label
        );
    } else if malformed {
        assert!(
            owner.requests.lock().unwrap().is_empty(),
            "malformed saved evidence must be rejected before the budget's owner is asked"
        );
    } else if invalid {
        let budget = &accounts.budget;
        assert!(!budget.has_usable_placement());
        assert!(matches!(
            budget
                .check(None, RUN, &selection(), 1, cost(21), None)
                .await,
            Err(DispatchBlocked::InvalidPlacement)
        ));
        assert!(
            !budget
                .reserve_fallback(None, RUN, 1, 1, &selection(), 21)
                .await
        );
        budget
            .release(RUN, || async {
                panic!("an invalid placement must not read a sign-in")
            })
            .await;
        assert!(owner.requests.lock().unwrap().is_empty());
        assert!(!budget.is_checked(1));
    } else if marked_without_hold {
        let budget = &accounts.budget;
        let (_, pause) = store.newest_pause(RUN).await.unwrap().unwrap();
        let evidence = pause.spend_limit.as_deref().unwrap();
        assert_eq!(evidence.request_id, "example-run:step-1");
        assert_eq!(evidence.detail.card_id.as_deref(), Some("example-card"));
        for reply in [unlimited(), BudgetReply::Unavailable, BudgetReply::Removed] {
            owner
                .replies
                .lock()
                .unwrap()
                .push_back((Duration::ZERO, reply));
            assert!(matches!(
                budget
                    .check(None, RUN, &selection(), 1, cost(21), None)
                    .await,
                Err(DispatchBlocked::HoldUnconfirmed)
            ));
            assert!(!budget.is_checked(1));
        }
        owner
            .replies
            .lock()
            .unwrap()
            .push_back((Duration::ZERO, unlimited()));
        assert!(
            !budget
                .reserve_fallback(None, RUN, 1, 1, &selection(), 21)
                .await
        );
        let requests = owner.requests.lock().unwrap();
        assert_eq!(requests.len(), 5);
        for request in requests.iter() {
            assert_eq!(request.request_id, second);
            assert_eq!(request.est_cost_nanos, 0);
            assert_eq!(request.hold_id, None);
        }
        assert_eq!(requests.last().unwrap().card, Some(CardPolicy::Never));
    } else {
        assert_eq!(result.reason, broca_protocol::RunFinishReason::Completed);
        assert_eq!(result.paused, None);
        assert_eq!(owner.requests.lock().unwrap().len(), 1);
        assert_eq!(provider.calls().len(), 1);
        assert!(store.next_seq() > next);
    }
}

#[tokio::test]
async fn spending_wake_rejects_saved_admission_on_budget_owner_pause() {
    resume_spending_pause(ChangeToPause::MisplacedEvidence(
        SpendLimitQuestion::BudgetOwner,
    ))
    .await;
}

#[tokio::test]
async fn spending_wake_rejects_saved_admission_on_routing_continuation_pause() {
    resume_spending_pause(ChangeToPause::MisplacedEvidence(
        SpendLimitQuestion::RoutingContinuation {
            wall_attempt_seq: 1,
        },
    ))
    .await;
}

#[tokio::test]
async fn spending_wake_resumes_legacy_budget_owner_pause() {
    resume_spending_pause(ChangeToPause::None).await;
}

#[tokio::test]
async fn spending_invalid_placement_stays_waiting_and_makes_no_budget_requests() {
    resume_spending_pause(ChangeToPause::InvalidPlacement).await;
}

#[tokio::test]
async fn spending_marked_wake_without_a_recovered_hold_does_not_send() {
    resume_spending_pause(ChangeToPause::MarkedWithoutHold).await;
}

#[tokio::test]
async fn spending_marked_wake_with_a_recovered_hold_but_missing_price_does_not_send() {
    resume_spending_pause(ChangeToPause::MarkedMissingPrice).await;
}

fn replay_pause(request_id: &str, envelope: Option<Value>) -> Pause {
    Pause {
        run_id: RUN.into(),
        reason: PauseReason::SpendLimit,
        ts_ms: Some(1_001),
        error: None,
        account_limit: None,
        spend_limit: Some(Box::new(SpendLimitPause {
            detail: broca_protocol::SpendLimitReached::new(limit()),
            request_id: request_id.into(),
            question: SpendLimitQuestion::RoutingAdmission,
        })),
        unsettled: None,
        routing_admission: envelope.map(|value| {
            Box::new(RoutingAdmission::read(Raw::Len(value.to_string().as_bytes())).unwrap())
        }),
    }
}

#[tokio::test]
async fn spending_wake_requires_the_marked_pause_evidence_before_budget_access() {
    let id = broca_records::admission_id::second_admission_id(RUN, 2);
    let retired = broca_records::admission_id::second_admission_id(RUN, 1);
    let mut saved = saved_envelope();
    saved["params"]["admission_id"] = json!(id);
    let control = |label| Replay {
        label,
        marker: Some(id.clone()),
        recorded_account: false,
        grant_on_start: false,
        render: None,
        pause: replay_pause(&id, Some(saved.clone())),
        usable: false,
    };
    let mut cases = vec![
        Replay {
            usable: true,
            ..control("current replacement")
        },
        Replay {
            marker: None,
            ..control("no marker")
        },
        Replay {
            marker: None,
            grant_on_start: true,
            ..control("grant is not a marker")
        },
        Replay {
            marker: Some(retired.clone()),
            ..control("different marker")
        },
        Replay {
            pause: replay_pause(&retired, Some(saved.clone())),
            ..control("retired request id")
        },
        Replay {
            pause: replay_pause(RUN, Some(saved_envelope())),
            ..control("bare id")
        },
        Replay {
            pause: replay_pause(&id, None),
            ..control("missing evidence")
        },
        Replay {
            marker: None,
            pause: replay_pause(&id, None),
            ..control("unmarked second id without evidence")
        },
        Replay {
            marker: None,
            pause: replay_pause(RUN, None),
            usable: true,
            ..control("legacy bare pause")
        },
    ];
    let mut different = saved.clone();
    different["params"]["admission_id"] = json!(retired);
    cases.push(Replay {
        pause: replay_pause(&id, Some(different)),
        ..control("retired evidence id")
    });
    let mut queued_only = saved.clone();
    queued_only["params"]["service_tier"] = json!("priority");
    cases.push(Replay {
        pause: replay_pause(&id, Some(queued_only)),
        ..control("queued-only tier")
    });

    let mut wire = saved.clone();
    wire["base_wire_model_id"] = json!("example-wire-model");
    for (label, mode, usable) in [
        ("absent wire mode", None, false),
        ("null wire mode", Some(Value::Null), false),
        ("numeric wire mode", Some(json!(7)), false),
        ("string wire mode", Some(json!("fast")), true),
    ] {
        cases.push(Replay {
            render: Some(mode),
            pause: replay_pause(&id, Some(wire.clone())),
            usable,
            ..control(label)
        });
    }

    let mut changed_decision = saved.clone();
    changed_decision["params"]["decision_id"] = json!("another-decision");
    for (label, render, recorded_account) in [
        ("another decision before approval", None, false),
        ("render-only refreeze", Some(Some(json!("fast"))), false),
        ("after account refreeze", None, true),
    ] {
        cases.push(Replay {
            render,
            recorded_account,
            usable: recorded_account,
            pause: replay_pause(&id, Some(changed_decision.clone())),
            ..control(label)
        });
    }
    for replay in cases {
        resume_spending_pause(ChangeToPause::Replay(replay)).await;
    }
}

fn marked_budget(owner: Arc<Owner>) -> (RunBudget, String) {
    let id = broca_records::admission_id::second_admission_id(RUN, 2);
    let budget = RunBudget::new(owner, session());
    budget
        .placement
        .set(HoldPlacement::Marked(id.clone()))
        .unwrap();
    (budget, id)
}

#[tokio::test(start_paused = true)]
async fn spending_marked_hold_only_authorizes_an_answered_priced_extension() {
    #[derive(Debug, Clone, Copy)]
    enum Send {
        Dispatch,
        Fallback,
        Wake,
    }
    const ESTIMATE: u64 = 31;
    let step_id = priced_step_id(RUN, 1);
    for known in [false, true] {
        for send in [Send::Dispatch, Send::Fallback, Send::Wake] {
            for (answer, delay, allowed) in [
                (BudgetReply::Removed, Duration::ZERO, false),
                (BudgetReply::Unavailable, Duration::ZERO, false),
                (held(), CHECK_BOUND + Duration::from_millis(1), false),
                (held(), Duration::ZERO, true),
                (unlimited(), Duration::ZERO, true),
            ] {
                let owner = Owner::delayed(
                    (!known)
                        .then(|| (Duration::ZERO, held()))
                        .into_iter()
                        .chain([(delay, answer)]),
                );
                let (budget, id) = marked_budget(owner.clone());
                if known {
                    budget.learn_hold(HOLD.into());
                }
                let ready = match send {
                    Send::Dispatch => match budget
                        .check(None, RUN, &selection(), 1, cost(ESTIMATE), None)
                        .await
                    {
                        Ok(None) => true,
                        Err(_) => false,
                        other => panic!("expected a dispatch answer, not {other:?}"),
                    },
                    Send::Fallback => {
                        budget
                            .reserve_fallback(None, RUN, 1, 1, &selection(), ESTIMATE)
                            .await
                    }
                    Send::Wake => matches!(
                        budget
                            .recheck(
                                None,
                                RUN,
                                1,
                                Quote {
                                    request: request(&step_id, &selection(), ESTIMATE),
                                    reprice_usage: None,
                                    unpriced: false,
                                },
                                &CancellationToken::new(),
                                false,
                            )
                            .await,
                        Recheck::Ready
                    ),
                };
                assert_eq!(ready, allowed, "{send:?}, known={known}, delay={delay:?}");
                assert_eq!(
                    budget.is_checked(1),
                    allowed && !matches!(send, Send::Fallback)
                );

                let requests = owner.requests.lock().unwrap();
                assert_eq!(requests.len(), if known { 1 } else { 2 });
                if !known {
                    assert_eq!(requests[0].request_id, id);
                    assert_eq!(requests[0].est_cost_nanos, 0);
                    assert_eq!(requests[0].hold_id, None);
                }
                let extension = requests.last().unwrap();
                let expected_id = match send {
                    Send::Fallback => format!("{step_id}:fallback-1"),
                    Send::Dispatch | Send::Wake => step_id.clone(),
                };
                assert_eq!(extension.request_id, expected_id);
                assert_eq!(extension.est_cost_nanos, ESTIMATE);
                assert_eq!(extension.hold_id.as_deref(), Some(HOLD));
                if matches!(send, Send::Fallback) {
                    assert_eq!(extension.card, Some(CardPolicy::Never));
                }
            }
        }
    }
}

#[tokio::test]
async fn spending_marked_known_hold_cannot_bypass_an_extension_when_the_owner_is_removed() {
    let owner = Owner::new([]);
    owner.removed.store(true, Ordering::Relaxed);
    let (marked, _) = marked_budget(owner.clone());
    marked.learn_hold(HOLD.into());
    assert!(!marked.owner_removed().await);

    let legacy = RunBudget::new(owner, session());
    legacy.learn_hold(HOLD.into());
    assert!(legacy.owner_removed().await);
}
