use super::*;
use crate::account_move::{AccountContinue, Answer, Wall};
use crate::parts::MemoryParts;
use crate::refusal::Route;
use crate::spend_limit::{BudgetOwner, BudgetReply, Question, CHECK_BOUND};
use broca_core::{provider::StubProvider, stub_plane::StubToolPlane, RunControl, RunRequest};
use broca_protocol::spend_budget::{
    self as wire, Period, Scope, SpendLimit, UnpricedVerdictRequest, Verdict, VerdictRequest,
};
use broca_protocol::{RunId, SessionScope, SubmissionId};
use broca_records::record::AuthSelection;
use broca_session_store::{
    backend::{MemoryBackend, SessionAddr},
    head::SessionTriple,
    keys::{Cipher, DeploymentKey},
    session::Session,
};
use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;
use tokio::time::Instant;

const RUN: &str = "example-run";
const SECOND_ADMISSION: &str = "example-run:0123456789abcdef";
const HOLD: &str = "example-hold";
const STEP: u64 = 2;

enum Reply {
    Verdict(Verdict),
    Failed,
    Malformed,
    Removed,
    Delayed(Duration, Verdict),
}

fn held() -> Reply {
    Reply::Verdict(Verdict::allow_with_hold(HOLD, 60_000))
}

fn allow() -> Reply {
    Reply::Verdict(Verdict::allow())
}

fn limit() -> SpendLimit {
    SpendLimit::new(Scope::Overall, Period::Day, 20, 20, 60_000)
}

fn refused() -> Reply {
    Reply::Verdict(Verdict::Refuse { limit: limit() })
}

fn pending() -> Reply {
    Reply::Verdict(Verdict::Pending {
        limit: limit(),
        card_id: "example-card".into(),
    })
}

struct Capture {
    params: Value,
    deadline: Instant,
}

struct Owner {
    priced: bool,
    accelerated: bool,
    takes_unpriced: bool,
    removed: bool,
    exempt: bool,
    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    credit_price: Option<u64>,
    replies: Mutex<VecDeque<Reply>>,
    captures: Mutex<Vec<Capture>>,
    releases: Mutex<Vec<(String, String)>>,
}

impl Owner {
    fn new(replies: impl IntoIterator<Item = Reply>) -> Self {
        Self {
            priced: true,
            accelerated: false,
            takes_unpriced: true,
            removed: false,
            exempt: false,
            #[cfg(all(debug_assertions, feature = "test-hooks"))]
            credit_price: None,
            replies: Mutex::new(replies.into_iter().collect()),
            captures: Mutex::default(),
            releases: Mutex::default(),
        }
    }

    async fn reply(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        params: Value,
        question: Question,
        deadline: Instant,
    ) -> BudgetReply {
        assert_eq!(*session, bind());
        assert_eq!(scope, Some(&test_scope()));
        assert!(question == Question::Dispatch);
        self.captures
            .lock()
            .unwrap()
            .push(Capture { params, deadline });
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted verdict");
        match reply {
            Reply::Verdict(answer) => BudgetReply::answer(answer),
            Reply::Failed => BudgetReply::Unavailable,
            Reply::Malformed => {
                let result =
                    wire::decode_verdict_reply(br#"{"result":{"decision":"allow"},"extra":true}"#);
                assert!(result.is_err());
                BudgetReply::Unavailable
            }
            Reply::Removed => BudgetReply::Removed,
            Reply::Delayed(delay, answer) => {
                tokio::time::sleep(delay).await;
                BudgetReply::answer(answer)
            }
        }
    }

    fn params(&self) -> Vec<Value> {
        self.captures
            .lock()
            .unwrap()
            .iter()
            .map(|capture| capture.params.clone())
            .collect()
    }
}

fn schedule(output: f64) -> CostSchedule {
    CostSchedule {
        input: Some(0.0),
        output: Some(output),
        ..Default::default()
    }
}

#[async_trait::async_trait]
impl BudgetOwner for Owner {
    fn needs_check(&self, selection: &AuthSelection) -> bool {
        assert_eq!(
            selection.resolved_credential_id.as_deref(),
            Some("example-current")
        );
        !self.exempt
    }

    fn rates(&self, provider: &str, model: &str) -> Option<CostSchedule> {
        assert_eq!((provider, model), ("stub", "m"));
        self.priced.then(|| schedule(2.0))
    }

    #[cfg(all(debug_assertions, feature = "test-hooks"))]
    fn credit_price(&self, request: crate::paid_extras::CreditRequest<'_>) -> Option<u64> {
        assert_eq!((request.provider, request.model), ("stub", "fallback"));
        assert_eq!(request.auth_method, Some("oauth"));
        assert_eq!(request.level, Some("fast"));
        assert_eq!(request.at_ms, 1000);
        assert_eq!(request.usage.cached_input_tokens, Some(50));
        assert_eq!(request.usage.output_tokens, Some(11));
        self.credit_price
    }

    fn accelerated_rates(
        &self,
        provider: &str,
        model: &str,
        _: &Value,
        _: u64,
    ) -> Option<CostSchedule> {
        assert_eq!((provider, model), ("stub", "m"));
        self.accelerated.then(|| schedule(3.0))
    }

    async fn removed(&self) -> bool {
        self.removed
    }

    async fn verdict(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: VerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> BudgetReply {
        self.reply(
            session,
            scope,
            serde_json::to_value(request).unwrap(),
            question,
            deadline,
        )
        .await
    }

    async fn unpriced_verdict(
        &self,
        session: &BindIdentity,
        scope: Option<&SessionScope>,
        request: UnpricedVerdictRequest,
        question: Question,
        deadline: Instant,
    ) -> Option<BudgetReply> {
        if !self.takes_unpriced {
            return None;
        }
        Some(
            self.reply(
                session,
                scope,
                serde_json::to_value(request).unwrap(),
                question,
                deadline,
            )
            .await,
        )
    }

    async fn release(&self, release: crate::spend_limit::HoldRelease<'_>) -> bool {
        let run_id = release.run_id;
        let hold_id = release.hold_id.to_owned();
        self.releases.lock().unwrap().push((run_id.into(), hold_id));
        true
    }
}

struct Accounts(Arc<RunBudget>, Option<crate::payer_fence::PayerFence>);

#[cfg(all(debug_assertions, feature = "test-hooks"))]
#[tokio::test]
async fn paid_extras_fallback_asks_for_its_own_model_and_applied_level() {
    crate::paid_extras::CHECK_IN_TEST
        .scope((), async {
            for marked in [false, true] {
                for estimate in [None, Some(501)] {
                    for full in [false, true] {
                        let mut rig = Rig::new(
                            Owner {
                                exempt: true,
                                credit_price: estimate,
                                ..Owner::new([if full { refused() } else { held() }])
                            },
                            false,
                        )
                        .await;
                        let model = broca_protocol::ModelHandle::new("stub", "fallback");
                        rig.admission.render_config = Arc::new(json!({"refusal_fallback": {
                            "model": model, "frozen": {"service_tier_applied": "fast"}
                        }}));
                        rig.accounts.0.learn_hold(HOLD.into());
                        let mut seams = rig.seams();
                        let selection = seams.auth_selection.as_mut().unwrap();
                        selection.auth_method = Some("oauth".into());
                        if marked {
                            selection.account_decision = Some(
                                serde_json::from_value(json!({
                                    "path": "routed", "paid_credits": true,
                                }))
                                .unwrap(),
                            );
                        }
                        let send = crate::run::fallback_send::FallbackSend {
                            step: STEP,
                            nth: 1,
                            model: &model,
                            prompt_tokens: 50,
                            credited: true,
                        };
                        let allowed = send
                            .allowed(&rig.writer, &seams, &rig.admission, &rig.opts)
                            .await;
                        if allowed {
                            let _ = rig
                                .provider
                                .step(broca_protocol::StepId(STEP), &rig.opts)
                                .await;
                        }
                        assert_eq!(rig.provider.calls().len(), usize::from(!(marked && full)));
                        let asks = rig.owner.params();
                        assert_eq!(asks.len(), usize::from(marked));
                        if let Some(ask) = asks.first() {
                            assert_eq!(ask["hold_id"], HOLD);
                            assert_eq!(ask["card"], "never");
                            assert_eq!(ask["est_cost_nanos"].as_u64(), estimate);
                            let id = ask["request_id"].as_str().unwrap();
                            assert_eq!(
                                id,
                                if estimate.is_some() {
                                    "example-run:step-2:fallback-1"
                                } else {
                                    "example-run:step-2:fallback-1:unpriced"
                                }
                            );
                        }
                    }
                }
            }
        })
        .await;
}

#[async_trait::async_trait]
impl AccountContinue<StubProvider> for Accounts {
    async fn ask(&self, _: &Wall<'_>) -> Answer<StubProvider> {
        panic!("the budget check must not move accounts")
    }

    fn adopted(&self, _: &AuthSelection) {
        panic!("the budget check must not move accounts")
    }

    fn spend_budget(&self) -> Option<&RunBudget> {
        Some(&self.0)
    }

    fn payer_fence(&self) -> Option<&crate::payer_fence::PayerFence> {
        self.1.as_ref()
    }
}

fn bind() -> BindIdentity {
    BindIdentity::new("/example", "budget", "session")
}

fn test_scope() -> SessionScope {
    serde_json::from_value(json!({"owner": {"kind": "reserved", "module_id": "example-owner"}, "ref": "example-scope", "scope_epoch": 1})).unwrap()
}

fn selection(resolved: &str) -> AuthSelection {
    serde_json::from_value(json!({
        "credential_id": "example-routing-key", "resolved_credential_id": resolved,
        "auth_method": "apikey", "account_decision": {"path": "routed", "admission_id": SECOND_ADMISSION}
    })).unwrap()
}

pub(in crate::run) struct Rig {
    pub(in crate::run) writer: Session<MemoryBackend>,
    provider: StubProvider,
    tools: StubToolPlane,
    pub(in crate::run) admission: Admission,
    route: Route,
    pub(in crate::run) opts: CallOptions,
    accounts: Accounts,
    owner: Arc<Owner>,
}

impl Rig {
    pub(in crate::run) async fn without_replies() -> Self {
        Self::new(Owner::new([]), false).await
    }

    async fn new(owner: Owner, accelerated: bool) -> Self {
        Self::with_cipher(owner, accelerated, Cipher::None, false).await
    }

    pub(in crate::run) async fn key_search_fixture(cipher: Cipher) -> Self {
        Self::with_cipher(Owner::new([]), false, cipher, false).await
    }

    pub(in crate::run) async fn reopened_key_search(
        &self,
        cipher: Cipher,
    ) -> Session<&MemoryBackend> {
        Session::load(
            self.writer.backend(),
            SessionAddr("0123456789abcdef".into()),
            &SessionTriple {
                project_root: "/example".into(),
                harness: "budget".into(),
                session: "session".into(),
            },
            &DeploymentKey::new(1, &[7; 32]).creating(cipher),
        )
        .await
        .unwrap()
    }

    async fn with_cipher(owner: Owner, accelerated: bool, cipher: Cipher, linked: bool) -> Self {
        let mut writer = Session::create(
            MemoryBackend::default(),
            SessionAddr("0123456789abcdef".into()),
            SessionTriple {
                project_root: "/example".into(),
                harness: "budget".into(),
                session: "session".into(),
            },
            &DeploymentKey::new(1, &[7; 32]).creating(cipher),
            false,
        )
        .await
        .unwrap();
        if linked {
            let binding = broca_session_store::record::BillingBinding::initial(
                true,
                Some("payer".into()),
                Some("project".into()),
                0,
            )
            .unwrap();
            writer
                .append(&[Record::BillingBinding(binding)], true)
                .await
                .unwrap();
        }
        let provider = StubProvider::new(Vec::new());
        let mut request = RunRequest::from_submission(
            serde_json::from_value(json!({
                "model": {"provider_module_id": "stub", "model_id": "m"},
                "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}]
            }))
            .unwrap(),
            RunId(RUN.into()),
            bind(),
            SubmissionId("example-submission".into()),
        );
        let control = RunControl {
            auth_selection: Some(selection("example-at-start")),
            ..Default::default()
        };
        let mut admission = crate::admit::admission(
            &mut request,
            &control,
            &provider,
            writer.operations(),
            Some(1_000),
        )
        .unwrap();
        admission.send.scope = Some(test_scope());
        if accelerated {
            admission.render_config = Arc::new(json!({"service_tier_applied": "priority"}));
        }
        let setup = store_setup(&mut MemoryParts::default(), &mut admission).unwrap();
        crate::run::entry::admit(
            &mut writer,
            &admission,
            setup,
            None,
            crate::run::entry::StartFacts {
                prepaid_continue: false,
                checkpoint: 0,
                abandoned_routing_admission: None,
                spend_budget: None,
            },
            None,
            None,
        )
        .await
        .unwrap();
        let route =
            Route::decide(&writer, &provider, STEP, false, &[], &[], Default::default).unwrap();
        let mut opts = CallOptions::new(Vec::new());
        Arc::make_mut(&mut opts.generation).max_output_tokens = Some(11);
        let owner = Arc::new(owner);
        let accounts = Accounts(
            Arc::new(RunBudget::new(owner.clone(), bind())),
            linked.then(crate::payer_fence::PayerFence::default),
        );
        Self {
            writer,
            provider,
            tools: StubToolPlane::new(),
            admission,
            route,
            opts,
            accounts,
            owner,
        }
    }

    pub(in crate::run) fn seams(&self) -> Seams<'_, StubProvider, StubToolPlane> {
        Self::make_seams(&self.provider, &self.tools, &self.accounts)
    }

    fn make_seams<'a>(
        provider: &'a StubProvider,
        tools: &'a StubToolPlane,
        accounts: &'a Accounts,
    ) -> Seams<'a, StubProvider, StubToolPlane> {
        Seams {
            provider,
            tools,
            bind: bind(),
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
            auth_selection: Some(selection("example-current")),
            step_progress: None,
            model_call_ready: None,
            pause_for_auth_at_start: None,
            account_continue: Some(accounts),
            steer_yields: None,
        }
    }

    async fn optional(&self) -> bool {
        let next = self.writer.next_seq();
        let ready = super::super::check_optional(
            &self.writer,
            &self.seams(),
            &self.admission,
            STEP,
            &self.route,
            &self.opts,
        )
        .await
        .unwrap();
        assert_eq!(self.writer.next_seq(), next);
        assert!(self.provider.calls().is_empty());
        assert!(self.accounts.0.latest().is_none());
        ready
    }

    async fn ordinary(&mut self) -> Option<Box<SpendLimitPause>> {
        check(
            &mut self.writer,
            &Self::make_seams(&self.provider, &self.tools, &self.accounts),
            &self.admission,
            STEP,
            &self.route,
            &self.opts,
        )
        .await
        .unwrap()
        .and_then(|pause| pause.spend_limit)
    }

    async fn cleanup(&self) {
        self.accounts.0.release(RUN, || async { Ok(None) }).await;
    }
}

#[tokio::test]
async fn linked_spend_check_cannot_fall_back_to_an_unchecked_tracker_question() {
    let mut rig = Rig::with_cipher(Owner::new([allow()]), false, Cipher::None, true).await;
    let before = rig.writer.next_seq();
    let result = check(
        &mut rig.writer,
        &Rig::make_seams(&rig.provider, &rig.tools, &rig.accounts),
        &rig.admission,
        STEP,
        &rig.route,
        &rig.opts,
    )
    .await;
    assert!(
        matches!(result, Err(super::super::CheckError::Request(error))
        if error.message == "The budget owner did not confirm spending for this step.")
    );
    assert!(rig.owner.captures.lock().unwrap().is_empty());
    assert!(rig.provider.calls().is_empty());
    assert_eq!(rig.writer.next_seq(), before);

    let mut ordinary = Rig::new(Owner::new([allow()]), false).await;
    assert!(ordinary.ordinary().await.is_none());
    assert_eq!(ordinary.owner.captures.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn linked_spend_check_wake_without_exact_confirmation_ends_instead_of_waiting() {
    let mut rig = Rig::with_cipher(Owner::new([]), false, Cipher::None, true).await;
    rig.writer
        .append(
            &[Record::Pause(*crate::run::spend_check::pause(RUN, 1_000))],
            true,
        )
        .await
        .unwrap();
    let before = rig.writer.next_seq();
    let result = super::super::wake(
        &mut rig.writer,
        &MemoryParts::default(),
        &Rig::make_seams(&rig.provider, &rig.tools, &rig.accounts),
        &rig.admission,
    )
    .await
    .unwrap();
    assert!(matches!(result, super::super::Wake::Ended(error)
        if error.message == "The budget owner did not confirm spending for this step."));
    assert!(rig.owner.captures.lock().unwrap().is_empty());
    assert!(rig.provider.calls().is_empty());
    assert_eq!(rig.writer.next_seq(), before);
}

fn params(id: &str, nanos: Option<u64>, hold: Option<&str>, never: bool) -> Value {
    let mut value = json!({"request_id": id, "kind": "model", "credential_id": "example-current"});
    if let Some(nanos) = nanos {
        value["est_cost_nanos"] = json!(nanos);
    }
    if let Some(hold) = hold {
        value["hold_id"] = json!(hold);
    }
    if never {
        value["card"] = json!("never");
    }
    value
}

#[tokio::test]
async fn optional_step_extends_current_hold_and_leaves_ordinary_card_defaults_alone() {
    let mut rig = Rig::new(Owner::new([held(), held(), held()]), false).await;
    assert!(rig.ordinary().await.is_none());
    // An ordinary allowance, even for this step, is not a current optional permit.
    assert!(rig.optional().await);
    let asks = rig.owner.params();
    assert_eq!(
        asks,
        [
            params(SECOND_ADMISSION, Some(0), None, false),
            params("example-run:step-2", Some(22_000), Some(HOLD), false),
            params("example-run:step-2", Some(22_000), Some(HOLD), true),
        ]
    );
    for (ask, card) in asks.iter().zip([None, None, Some(wire::CardPolicy::Never)]) {
        let wire::VerdictAsk::Priced(decoded) = wire::decode_verdict_ask(ask).unwrap() else {
            panic!("expected a priced ask")
        };
        assert_eq!(decoded.card, card);
    }
    rig.cleanup().await;
    assert_eq!(
        *rig.owner.releases.lock().unwrap(),
        [(RUN.to_owned(), HOLD.to_owned())]
    );
}

#[tokio::test]
async fn optional_step_after_bare_lookup_needs_a_current_verdict_under_its_admission() {
    for (reply, ready, release) in [
        (allow(), true, false),
        (refused(), false, false),
        (held(), true, true),
    ] {
        let rig = Rig::new(Owner::new([allow(), reply]), false).await;
        assert_eq!(rig.optional().await, ready);
        rig.cleanup().await;
        assert_eq!(
            rig.owner.params(),
            [
                params(SECOND_ADMISSION, Some(0), None, true),
                params(SECOND_ADMISSION, Some(22_000), None, true),
            ]
        );
        let released = if release {
            vec![(RUN.to_owned(), HOLD.to_owned())]
        } else {
            Vec::new()
        };
        assert_eq!(*rig.owner.releases.lock().unwrap(), released);
    }
}

#[tokio::test]
async fn optional_step_uses_explicit_unpriced_never_and_never_falls_back_to_zero() {
    for (has_hold, id) in [
        (true, "example-run:step-2:unpriced"),
        (false, SECOND_ADMISSION),
    ] {
        let mut owner = Owner::new([if has_hold { held() } else { allow() }, held()]);
        owner.priced = false;
        let rig = Rig::new(owner, false).await;
        assert!(rig.optional().await);
        let asks = rig.owner.params();
        assert_eq!(
            asks,
            [
                params(SECOND_ADMISSION, Some(0), None, true),
                params(id, None, has_hold.then_some(HOLD), true)
            ]
        );
        let wire::VerdictAsk::Unpriced(decoded) = wire::decode_verdict_ask(&asks[1]).unwrap()
        else {
            panic!("expected an unpriced ask")
        };
        assert_eq!(decoded.card, Some(wire::CardPolicy::Never));
        rig.cleanup().await;
        assert_eq!(
            *rig.owner.releases.lock().unwrap(),
            [(RUN.to_owned(), HOLD.to_owned())]
        );
    }

    let no_support = |lookup| Owner {
        priced: false,
        takes_unpriced: false,
        ..Owner::new([lookup, pending()])
    };
    for lookup in [held(), allow()] {
        let rig = Rig::new(no_support(lookup), false).await;
        assert!(!rig.optional().await);
        assert_eq!(
            rig.owner.params(),
            [params(SECOND_ADMISSION, Some(0), None, true)]
        );
    }

    let mut ordinary = Rig::new(no_support(held()), false).await;
    assert_eq!(
        ordinary.ordinary().await.unwrap().detail.card_id.as_deref(),
        Some("example-card")
    );
    assert_eq!(
        ordinary.owner.params(),
        [
            params(SECOND_ADMISSION, Some(0), None, false),
            params("example-run:step-2", Some(0), Some(HOLD), false),
        ]
    );

    let mut ordinary = Rig::new(
        Owner {
            priced: false,
            ..Owner::new([held(), held()])
        },
        false,
    )
    .await;
    assert!(ordinary.ordinary().await.is_none());
    let ask = &ordinary.owner.params()[1];
    assert_eq!(
        *ask,
        params("example-run:step-2:unpriced", None, Some(HOLD), false)
    );
    let wire::VerdictAsk::Unpriced(decoded) = wire::decode_verdict_ask(ask).unwrap() else {
        panic!("expected an unpriced ask")
    };
    assert_eq!(decoded.card, None);
}

#[tokio::test]
async fn optional_step_refuses_failed_invalid_pending_or_limited_answers_without_parking() {
    let replies = || [Reply::Failed, Reply::Malformed, pending(), refused()];
    for reply in replies() {
        let rig = Rig::new(Owner::new([reply]), false).await;
        assert!(!rig.optional().await);
        assert_eq!(rig.owner.params().len(), 1);
    }
    for reply in replies() {
        let rig = Rig::new(Owner::new([held(), reply]), false).await;
        assert!(!rig.optional().await);
        assert_eq!(rig.owner.params().len(), 2);
        rig.cleanup().await;
        assert_eq!(
            *rig.owner.releases.lock().unwrap(),
            [(RUN.to_owned(), HOLD.to_owned())]
        );
    }
    let mut ordinary = Rig::new(Owner::new([Reply::Failed]), false).await;
    assert!(ordinary.ordinary().await.is_none());
    assert!(ordinary.accounts.0.is_checked(STEP));
}

#[tokio::test]
async fn optional_step_keeps_cardless_mode_when_a_prepaid_hold_refuses_an_extension() {
    let mut rig = Rig::new(Owner::new([held(), refused()]), false).await;
    rig.writer
        .operations
        .run
        .as_mut()
        .unwrap()
        .start
        .as_mut()
        .unwrap()
        .refuse_spend_limit = Some(true);
    assert!(!rig.optional().await);
    assert_eq!(
        rig.owner.params(),
        [
            params(SECOND_ADMISSION, Some(0), None, true),
            params("example-run:step-2", Some(22_000), Some(HOLD), true),
        ]
    );
    rig.cleanup().await;
    assert_eq!(
        *rig.owner.releases.lock().unwrap(),
        [(RUN.to_owned(), HOLD.to_owned())]
    );
}

#[tokio::test(start_paused = true)]
async fn optional_step_times_out_on_the_shared_deadline_and_cleanup_does_not_reask() {
    let rig = Rig::new(
        Owner::new([
            Reply::Delayed(Duration::from_millis(200), Verdict::allow()),
            Reply::Delayed(
                Duration::from_millis(200),
                Verdict::allow_with_hold(HOLD, 60_000),
            ),
        ]),
        false,
    )
    .await;
    let start = Instant::now();
    let optional = rig.optional();
    tokio::pin!(optional);
    assert!(futures::poll!(&mut optional).is_pending());
    tokio::time::advance(Duration::from_millis(200)).await;
    assert!(futures::poll!(&mut optional).is_pending());
    assert_eq!(rig.owner.params().len(), 2);
    tokio::time::advance(Duration::from_millis(100)).await;
    assert_eq!(futures::poll!(&mut optional), std::task::Poll::Ready(false));
    rig.cleanup().await;
    let asks = rig.owner.captures.lock().unwrap();
    assert_eq!(asks.len(), 2);
    assert!(asks.iter().all(|ask| ask.deadline == start + CHECK_BOUND));
    assert!(rig.owner.releases.lock().unwrap().is_empty());
}

#[tokio::test]
async fn optional_step_checks_tier_and_distinguishes_removed_owner_from_absent_seam() {
    let rig = Rig::new(
        Owner {
            accelerated: true,
            ..Owner::new([held(), held()])
        },
        true,
    )
    .await;
    assert!(rig.optional().await);
    assert_eq!(
        rig.owner.params()[1],
        params("example-run:step-2", Some(33_000), Some(HOLD), true)
    );

    for (tier, removed) in [(true, false), (true, true), (false, true)] {
        let replies = if tier { vec![] } else { vec![Reply::Removed] };
        let rig = Rig::new(
            Owner {
                removed,
                ..Owner::new(replies)
            },
            tier,
        )
        .await;
        assert_eq!(rig.optional().await, removed);
        assert_eq!(rig.owner.params().len(), usize::from(!tier));
    }
    let exempt = Rig::new(
        Owner {
            exempt: true,
            ..Owner::new([])
        },
        false,
    )
    .await;
    assert!(exempt.optional().await);
    assert!(exempt.owner.params().is_empty());

    let mut seams = exempt.seams();
    seams.account_continue = None;
    assert!(!super::super::check_optional(
        &exempt.writer,
        &seams,
        &exempt.admission,
        STEP,
        &exempt.route,
        &exempt.opts
    )
    .await
    .unwrap());
}

#[tokio::test]
async fn optional_step_propagates_a_sealed_ledger_read_failure() {
    let mut rig = Rig::new(Owner::new([]), false).await;
    rig.writer.seal(None, 1_000).await.unwrap();
    assert!(rig.writer.open_run_tail(RUN, 0).await.unwrap().is_empty());
    let backend = rig.writer.backend();
    let addr = rig.writer.address();
    let ledger = backend
        .object_names(addr)
        .into_iter()
        .find(|name| name.ends_with("/l"))
        .expect("the seal stored a ledger segment");
    backend.set_object(addr, &ledger, Vec::new());
    let result = super::super::check_optional(
        &rig.writer,
        &rig.seams(),
        &rig.admission,
        STEP,
        &rig.route,
        &rig.opts,
    )
    .await;
    assert!(matches!(result, Err(LoopError::Session(_))), "{result:?}");
    assert!(rig.owner.params().is_empty());
}
