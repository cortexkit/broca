//! Sends whose model list is withdrawn or replaced after they were let in, while they wait for
//! routing or the vault. The list is checked again right before a run starts, and a run that may
//! not start leaves no account taken.

use super::*;
use std::collections::VecDeque;
use std::time::Instant;
use tokio::sync::oneshot;

mod cancelled_card;
mod old_list;
mod queued;
mod recorded;
mod refusals;

/// The members of a `route.account_for` request that routing compares for an admission id on a
/// request with `caller`. Neither `candidates` nor `view_digest` is among them.
const ADMISSION_MEMBERS: [&str; 14] = [
    "provider",
    "model",
    "affinity_model",
    "conversation_key",
    "mode",
    "expected_pin",
    "requested_account",
    "preferred_existing_account",
    "pool",
    "parent_conversation_key",
    "service_tier",
    "warm_credential",
    "fork_of",
    "head_turn",
];

/// Whether routing takes `next` for the admission `first` already has: for a request with
/// `caller` only when no compared member changed, and with `caller` left out only when the whole
/// request is the same.
pub(super) fn same_admission(first: &Value, next: &Value) -> bool {
    if first.get("caller").is_none_or(Value::is_null)
        || next.get("caller").is_none_or(Value::is_null)
    {
        return first == next;
    }
    ADMISSION_MEMBERS.iter().all(|member| {
        first.get(*member).unwrap_or(&Value::Null) == next.get(*member).unwrap_or(&Value::Null)
    })
}

/// A send of `text` whose `service_tier_level` is `level` (`None` leaves it out), which
/// `route.account_for` carries as `service_tier`.
pub(super) fn at_level(text: &str, level: Option<&str>) -> broca_protocol::SubmissionRequest {
    let mut request: broca_protocol::SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "deepseek", "model_id": "listed"},
        "input": [{"role": "user", "content": [{"type": "text", "text": text}]}],
        "auth": {"method": "apikey"},
    }))
    .unwrap();
    request.service_tier_level = level.map(str::to_owned);
    request
}

/// Routing as its contract describes it: an admission id with `caller` gets its first grant again
/// when no member of `ADMISSION_MEMBERS` changed, and `admission_conflict` when one did. Without
/// `caller` any changed request is refused.
#[derive(Default)]
pub(super) struct Router(Mutex<Accounts>);

#[derive(Default)]
struct Accounts {
    /// Which of the offered sign-ins the next admission gets.
    pick: usize,
    granted: Vec<Granted>,
    /// What routing was asked and told, in order.
    log: Vec<String>,
    refusals: VecDeque<Value>,
    cards: std::collections::BTreeSet<String>,
    declares_account_for_card: bool,
    /// Routing takes releases without answering them.
    answers_no_release: bool,
    /// What runs that started are answered when they ask for another account, oldest first. With
    /// none, routing says that it doesn't answer such questions.
    move_refusals: Option<VecDeque<Value>>,
    held: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}

struct Granted {
    id: String,
    request: Value,
    account: String,
    started: bool,
    finished: bool,
}

#[async_trait::async_trait]
impl RoutingTransport for Router {
    async fn capability(
        &self,
        name: &str,
    ) -> broca_module_serve::routing_capabilities::CapabilitySupport {
        use broca_module_serve::routing_capabilities::CapabilitySupport;
        let accounts = self.0.lock().unwrap();
        match accounts.move_refusals {
            _ if name == cortexkit_role_routing::capabilities::ACCOUNT_RELEASE => {
                CapabilitySupport::Declared
            }
            _ if name == cortexkit_role_routing::capabilities::ACCOUNT_FOR_CARD
                && accounts.declares_account_for_card =>
            {
                CapabilitySupport::Declared
            }
            Some(_) if name.starts_with("account_continue") => CapabilitySupport::Declared,
            _ => CapabilitySupport::Unknown,
        }
    }

    async fn observe_backoff_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let params = &request["params"];
        let id = params["admission_id"].as_str().unwrap_or_default();
        if request["method"] == cortexkit_role_routing::ops::ROUTE_ACCOUNT_RELEASE {
            use cortexkit_role_routing::account_release::AccountReleaseAnswer;
            let (answer, silent) = {
                let mut accounts = self.0.lock().unwrap();
                accounts.log.push(format!("released {id}"));
                let mut answer = AccountReleaseAnswer::new(id);
                if accounts.cards.remove(id) {
                    answer = answer.with_released();
                }
                if let Some(grant) = accounts.granted.iter_mut().find(|grant| grant.id == id) {
                    assert!(!grant.started, "a started run must not be released: {id}");
                    answer = if grant.finished {
                        answer.with_state("released")
                    } else {
                        grant.finished = true;
                        answer.with_state("released").with_lease_ended()
                    };
                }
                (answer, accounts.answers_no_release)
            };
            if silent {
                std::future::pending::<()>().await;
            }
            return Ok(Ok(serde_json::to_vec(&json!({"result": answer})).unwrap()));
        }
        if params["kind"] == "admission_started" {
            if let Some(grant) = self
                .0
                .lock()
                .unwrap()
                .granted
                .iter_mut()
                .find(|grant| grant.id == id)
            {
                grant.started = true;
            }
        }
        if params["kind"] == "run_finished" {
            let mut accounts = self.0.lock().unwrap();
            accounts.log.push(format!("finished {id}"));
            for granted in &mut accounts.granted {
                granted.finished |= granted.id == id;
            }
        }
        if params["kind"] == "transient_backoff" {
            let mut accounts = self.0.lock().unwrap();
            accounts.log.push(format!("held back for {id}"));
        }
        if request["method"] != "route.account_for" {
            return Ok(Ok(br#"{"result":{}}"#.to_vec()));
        }
        if params["mode"] == "continue" {
            let run = params["run_id"].as_str().unwrap();
            let mut accounts = self.0.lock().unwrap();
            accounts.log.push(format!("moving {run}"));
            let refusals = accounts.move_refusals.as_mut().unwrap();
            let refusal = refusals.pop_front().expect("a refusal is scripted");
            return Ok(Err(serde_json::to_vec(&refusal).unwrap()));
        }
        let held = {
            let mut accounts = self.0.lock().unwrap();
            accounts.log.push(format!("asked {id}"));
            accounts.held.take()
        };
        if let Some((arrived, resume)) = held {
            arrived.send(()).unwrap();
            let _ = resume.await;
        }
        let mut accounts = self.0.lock().unwrap();
        let refuse = |error: Value| Ok(Err(serde_json::to_vec(&error).unwrap()));
        let known = accounts.granted.iter().find(|granted| granted.id == id);
        let account = match known {
            Some(granted) if same_admission(&granted.request, params) => granted.account.clone(),
            Some(_) => return refuse(json!({"code": "admission_conflict", "detail": {}})),
            None => {
                if let Some(refusal) = accounts.refusals.pop_front() {
                    if refusal["code"] == "spend_limit_reached"
                        && refusal["detail"]["card_id"].is_string()
                    {
                        accounts.cards.insert(id.to_owned());
                    }
                    return refuse(refusal);
                }
                let offered = &params["candidates"]["accounts"][accounts.pick]["account_id"];
                let Some(account) = offered.as_str().map(str::to_owned) else {
                    return refuse(json!({"code": "account_selection_disabled", "detail": {}}));
                };
                accounts.granted.push(Granted {
                    id: id.into(),
                    request: params.clone(),
                    account: account.clone(),
                    started: false,
                    finished: false,
                });
                account
            }
        };
        let method = account.split(':').next().unwrap();
        let mut answer = json!({"result": {"account": {
            "provider": params["provider"], "account_id": account, "credential_id": account,
            "method": method,
        }, "reason": {"decision_id": "decision"}}});
        if let Some(tier) = params.get("service_tier").filter(|tier| !tier.is_null()) {
            answer["result"]["service_tier_chosen"] = tier.clone();
        }
        Ok(Ok(serde_json::to_vec(&answer).unwrap()))
    }
}

impl Router {
    /// The admissions that no run's end has freed yet, with their accounts.
    fn live(&self) -> Vec<(String, String)> {
        let accounts = self.0.lock().unwrap();
        let live = accounts.granted.iter().filter(|granted| !granted.finished);
        live.map(|granted| (granted.id.clone(), granted.account.clone()))
            .collect()
    }

    pub(super) fn log(&self) -> Vec<String> {
        self.0.lock().unwrap().log.clone()
    }

    /// Refuses the next new admission with `refusal`.
    pub(super) fn refuse_next(&self, refusal: Value) {
        self.0.lock().unwrap().refusals.push_back(refusal);
    }

    /// Answers runs that ask for another account from now on, the next one with `refusal` if any.
    pub(super) fn refuse_next_move(&self, refusal: impl IntoIterator<Item = Value>) {
        let mut accounts = self.0.lock().unwrap();
        let refusals = accounts.move_refusals.get_or_insert_default();
        refusals.extend(refusal);
    }

    /// Gives the next admission the offered sign-in at `pick`.
    pub(super) fn pick(&self, pick: usize) {
        self.0.lock().unwrap().pick = pick;
    }

    /// The one live admission is `run`'s, which hasn't started yet.
    pub(super) async fn assert_only_admitted(&self, run: &str, account: &str) {
        let admitted = [(run.to_owned(), account.to_owned())];
        broca_test_support::wait_until("only this run is admitted", || async {
            let live = self.live();
            (live == admitted).then_some(()).ok_or(format!("{live:?}"))
        })
        .await;
    }

    pub(super) fn hold_next_ask(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (arrived, asked) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        self.0.lock().unwrap().held = Some((arrived, resume));
        (asked, release)
    }

    /// The one live admission is the run's own. Once the run has ended, none is left.
    pub(super) async fn assert_only_live(&self, broca: &Broca, run: &str, account: &str) {
        let [(id, live)] = &self.live()[..] else {
            panic!("one admission: {:?}", self.live());
        };
        assert_eq!(live, account);
        let records = broca.records().await;
        let started = records.iter().filter_map(|record| match record {
            Record::RunStart(start) if start.run_id == run => Some(format!("{start:?}")),
            _ => None,
        });
        let [start] = &started.collect::<Vec<_>>()[..] else {
            panic!("{run} started once");
        };
        let admission = format!("\"admission_id\": String(\"{id}\")");
        assert!(start.contains(&admission), "{id}: {start}");
    }

    pub(super) async fn assert_none_live(&self) {
        broca_test_support::wait_until("every admission is released", || async {
            let live = self.live();
            live.is_empty().then_some(()).ok_or(format!("{live:?}"))
        })
        .await;
    }
}

/// [`super::start`], with `router` choosing the accounts.
pub(super) async fn start(
    computer: &Computer,
    url: &str,
    record: CatalogTrust,
    router: &Arc<Router>,
) -> (Arc<Broca>, Arc<Lists>) {
    start_with(computer, url, record, router, |executor| executor).await
}

pub(super) async fn start_with<E: RunExecutor>(
    computer: &Computer,
    url: &str,
    record: CatalogTrust,
    router: &Arc<Router>,
    configure: impl FnOnce(LiveLoopExecutor) -> E,
) -> (Arc<Broca>, Arc<Lists>) {
    let lists = Lists::new();
    let source = Source(lists.clone());
    let routing = RoutingClient::new(router.clone(), Default::default());
    let broca = computer.start_with(url, record, |executor, trust| {
        assert!(lists.trust.set(trust.clone()).is_ok());
        configure(
            executor
                .with_send_list(SendList::new(trust.reader.clone(), source))
                .with_routing(Arc::new(routing)),
        )
    });
    (Arc::new(broca.await), lists)
}

pub(super) fn asking(broca: &Arc<Broca>, id: &str, how: How) -> waits::Asking {
    let (broca, id) = (broca.clone(), id.to_owned());
    tokio::spawn(async move { ask(&broca, &id, "again", how).await })
}

/// Has the trust record read now, as a request of any other session does.
async fn check_now(broca: &Broca) {
    let any = FrozenListId::known(Some(A));
    let _ = broca.trust.reader.request_check(any).check().await;
}

pub(super) async fn stop(broca: Arc<Broca>) {
    let broca = Arc::try_unwrap(broca).unwrap_or_else(|_| panic!("a send still goes on"));
    broca.stop().await;
}

/// Runs `id` to its end, which the model answers with the token limit of its request.
pub(super) async fn runs_to_its_end(broca: &Broca, model: &mut Model, id: &str) -> Value {
    let request = model.next().await;
    let limit = request.body["max_tokens"].clone();
    request.answering().await.finish().await;
    assert_eq!(broca.ended(id).await["state"], "completed");
    limit
}

pub(super) async fn assert_written(broca: &Broca, exists: bool) {
    broca_test_support::wait_until("the refused send's session is gone", || async {
        let written = broca.registry.session_written(&session()).unwrap();
        (written == exists)
            .then_some(())
            .ok_or("not yet".to_owned())
    })
    .await;
}

/// The vault keeps a send waiting until its check has expired. If the list may not be used then,
/// the send is refused for that, whatever kind it is, with no record, no request and no account
/// left taken, and the same send is admitted later under a new admission.
#[tokio::test]
async fn a_list_that_ends_during_the_sign_in_refuses_the_send_and_frees_its_account() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_list_that_ends_during_the_sign_in_refuses_the_send_and_frees_its_account",
    ) {
        return;
    }
    let withdrawn_refusal = json!({"code": "catalog_withdrawn", "detail": {}});
    let unreadable = json!({"code": "catalog_withdrawn",
        "detail": {"cause": "trust_record_unreadable"}});
    let transient = json!({"code": "transient", "detail": {"class": "transient"}});
    let pending = record(CatalogTrustState::FirstReleasePending, B, 4);
    let _list = install_catalog(list(Some(A), 1111));
    for (name, seen, refusal) in [
        ("withdrawn", Some(withdrawn()), withdrawn_refusal),
        ("unreadable", None, unreadable),
        ("pending", Some(pending), transient),
    ] {
        let computer = Computer::new(&format!("final-{name}")).await;
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, lists) = start(&computer, &model.url, verified(A), &router).await;
        for (id, ways) in [
            ("first", &[QUEUE][..]),
            ("later", &[QUEUE, INTERRUPT, STEER]),
        ] {
            let exists = id == "later";
            for how in ways {
                turn(&broca.trust, Some(verified(A)));
                let before = if exists {
                    log(&broca).await
                } else {
                    String::new()
                };
                let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
                let send = asking(&broca, id, *how);
                at_the_vault.await.unwrap();
                assert_eq!(router.live().len(), 1, "{name}, {id}, {how:?}");
                turn(&broca.trust, seen.clone());
                release.send(()).unwrap();
                assert_eq!(
                    refused(send.await.unwrap()),
                    refusal,
                    "{name}, {id}, {how:?}"
                );
                router.assert_none_live().await;
                model.assert_no_request();
                assert_written(&broca, exists).await;
                if exists {
                    assert_eq!(log(&broca).await, before, "{name}, {how:?}");
                }
            }
            turn(&broca.trust, Some(verified(A)));
            let again = ask(&broca, id, "again", QUEUE).await;
            assert!(is_active(&again, id), "{name}, {id}: {again:?}");
            router.assert_only_live(&broca, id, "apikey:deepseek").await;
            assert_eq!(runs_to_its_end(&broca, &mut model, id).await, 1111);
            router.assert_none_live().await;
        }
        assert_eq!(lists.reads(), 0);
        stop(broca).await;
    }
}

/// The check has expired by the time the vault answers, and the list may still be used. The send
/// goes on with the account and the sign-in it has.
#[tokio::test]
async fn an_expired_check_alone_costs_no_second_account_or_sign_in() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::an_expired_check_alone_costs_no_second_account_or_sign_in",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("final-expired").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, lists) = start(&computer, &model.url, verified(A), &router).await;
    let checks = broca.trust.count_checks();
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let send = asking(&broca, "slow", QUEUE);
    at_the_vault.await.unwrap();
    let before = checks.load(Ordering::SeqCst);
    broca.trust.expire_permission();
    release.send(()).unwrap();
    let send = send.await.unwrap();
    assert!(is_active(&send, "slow"), "{send:?}");
    assert!(checks.load(Ordering::SeqCst) > before);
    assert_eq!(router.log(), ["asked slow"]);
    assert_eq!(computer.vault.scoped_reads().len(), 1);
    assert_eq!(runs_to_its_end(&broca, &mut model, "slow").await, 1111);
    assert_eq!(lists.reads(), 0);
    stop(broca).await;
}

pub(super) fn two_keys() -> Arc<broca_module_serve::account_routing::ListingCache> {
    listed_credentials([
        ("apikey:deepseek:a", "apikey:key-a"),
        ("apikey:deepseek:b", "apikey:key-b"),
    ])
}

/// Another list comes into use while a send waits for the vault. The send is admitted wholly under
/// the new one, on the account that routing chooses then. The account it had is given back before
/// routing is asked again.
#[tokio::test]
async fn a_list_replaced_during_the_sign_in_admits_the_send_wholly_under_the_new_one() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_list_replaced_during_the_sign_in_admits_the_send_wholly_under_the_new_one",
    ) {
        return;
    }
    for (installed, id) in [(true, "first"), (true, "later"), (false, "later")] {
        let _list = install_catalog(list(Some(A), 1111));
        let mut computer = Computer::new(&format!("final-replaced-{installed}-{id}")).await;
        computer.sign_ins = two_keys();
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, lists) = start(&computer, &model.url, verified(A), &router).await;
        if id == "later" {
            assert!(is_active(&ask(&broca, "r0", "hello", QUEUE).await, "r0"));
            runs_to_its_end(&broca, &mut model, "r0").await;
            router.assert_none_live().await;
        }
        let logged = router.log().len();
        let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
        let send = asking(&broca, id, QUEUE);
        at_the_vault.await.unwrap();
        assert_eq!(router.live(), [(id.to_owned(), "apikey:key-a".to_owned())]);
        if installed {
            broca_catalog::install_global_catalog_cache(list(Some(B), 2222));
        } else {
            lists.serve(Served::List(list(Some(B), 2222)));
        }
        turn(&broca.trust, Some(verified(B)));
        router.pick(1);
        release.send(()).unwrap();
        let send = send.await.unwrap();
        assert!(is_active(&send, id), "{send:?}");
        router.assert_only_live(&broca, id, "apikey:key-b").await;
        let new = router.live()[0].0.clone();
        assert_ne!(new, id);
        assert_eq!(
            router.log()[logged..],
            [
                format!("asked {id}"),
                format!("released {id}"),
                format!("asked {new}")
            ]
        );
        let read = computer.vault.scoped_reads().pop().unwrap();
        assert_eq!(read["credential_id"], "apikey:key-b");
        assert_eq!(runs_to_its_end(&broca, &mut model, id).await, 2222);
        let run = journal(&broca.records().await, id);
        assert_eq!(run.trust_id.as_deref(), Some(B));
        assert_eq!(lists.reads(), u64::from(!installed));
        router.assert_none_live().await;
        stop(broca).await;
    }
}

/// The list that comes into use doesn't serve the send's model. The send gets the error that any
/// send for the model gets under that list.
#[tokio::test]
async fn a_new_list_without_the_model_gives_the_error_a_direct_send_gets() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_new_list_without_the_model_gives_the_error_a_direct_send_gets",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("final-no-model").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let send = asking(&broca, "gone", QUEUE);
    at_the_vault.await.unwrap();
    let without = list_of(Some(B), "anthropic", "@ai-sdk/anthropic", 2222);
    broca_catalog::install_global_catalog_cache(without);
    turn(&broca.trust, Some(verified(B)));
    release.send(()).unwrap();
    let error = format!("{:?}", send.await.unwrap().unwrap_err());
    let direct = ask(&broca, "direct", "again", QUEUE).await;
    assert_eq!(error, format!("{:?}", direct.unwrap_err()));
    assert!(error.contains("is not in the model catalog"), "{error}");
    assert!(!error.contains("Withdrawn"), "{error}");
    router.assert_none_live().await;
    model.assert_no_request();
    stop(broca).await;
}

/// The vault takes four seconds for the first of two sends. With the list unchanged both get in, in
/// their order. With another list by then, both get in under that one if the vault is quick from
/// then on. The first gets the vault's own refusal if it isn't: only one of its five seconds is
/// left. A send refused that way isn't let in later.
#[tokio::test]
async fn two_sends_behind_a_slow_vault_go_in_order_under_one_list_each() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::two_sends_behind_a_slow_vault_go_in_order_under_one_list_each",
    ) {
        return;
    }
    for (replaced, stays_slow) in [(false, false), (true, false), (true, true)] {
        let _list = install_catalog(list(Some(A), 1111));
        let mut computer = Computer::new(&format!("final-slow-{replaced}-{stays_slow}")).await;
        computer.vault_limit = Duration::from_secs(10);
        let mut model = Model::start().await;
        let router = Arc::<Router>::default();
        let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
        assert!(is_active(&ask(&broca, "r0", "hello", QUEUE).await, "r0"));
        runs_to_its_end(&broca, &mut model, "r0").await;

        let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
        let first = asking(&broca, "first", QUEUE);
        at_the_vault.await.unwrap();
        let second = asking(&broca, "second", QUEUE);
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(!first.is_finished() && !second.is_finished());
        if replaced {
            broca_catalog::install_global_catalog_cache(list(Some(B), 2222));
            turn(&broca.trust, Some(verified(B)));
        }
        let released_at = Instant::now();
        let held = stays_slow.then(|| computer.vault.hold_next_scoped_read());
        release.send(()).unwrap();
        let (list, limit) = if replaced { (B, 2222) } else { (A, 1111) };
        let first = first.await.unwrap();
        let mut runs = vec!["second"];
        if let Some((at_the_vault, release)) = held {
            let transient = json!({"code": "transient", "detail": {"class": "transient"}});
            assert_eq!(refused(first), transient);
            let took = released_at.elapsed();
            assert!(took < Duration::from_secs(2), "{took:?}");
            at_the_vault.await.unwrap();
            release.send(()).unwrap();
            assert!(is_active(&second.await.unwrap(), "second"));
            router
                .assert_only_live(&broca, "second", "apikey:deepseek")
                .await;
        } else {
            assert!(is_active(&first, "first"), "{first:?}");
            let second = second.await.unwrap();
            assert!(is_pending(&second), "{second:?}");
            runs.insert(0, "first");
        }
        assert!(released_at.elapsed() < Duration::from_secs(3));
        for id in &runs {
            assert_eq!(runs_to_its_end(&broca, &mut model, id).await, limit);
            let run = journal(&broca.records().await, id);
            assert_eq!(run.trust_id.as_deref(), Some(list), "{id}");
        }
        let started = broca
            .records()
            .await
            .into_iter()
            .filter_map(|record| match record {
                Record::RunStart(start) if start.run_id != "r0" => Some(start.run_id),
                _ => None,
            });
        assert_eq!(started.collect::<Vec<_>>(), runs);
        model.assert_no_request();
        router.assert_none_live().await;
        stop(broca).await;
    }
}

/// Routing answers late, under a list that is no longer in use, and is slow again when it is asked
/// for the new one. The send is refused as whenever routing gives no answer, within the second and a
/// half that one send waits for routing.
#[tokio::test]
async fn a_repeated_ask_gets_only_what_is_left_of_routings_time() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_repeated_ask_gets_only_what_is_left_of_routings_time",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("final-routing").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let (asked, answer) = router.hold_next_ask();
    let send = asking(&broca, "slow", QUEUE);
    asked.await.unwrap();
    tokio::time::sleep(Duration::from_millis(1000)).await;
    broca_catalog::install_global_catalog_cache(list(Some(B), 2222));
    turn(&broca.trust, Some(verified(B)));
    let (asked, _never) = router.hold_next_ask();
    answer.send(()).unwrap();
    asked.await.unwrap();
    let asked_again = Instant::now();
    let error = refused(send.await.unwrap());
    assert_eq!(error["code"], "account_selection_refused", "{error}");
    // At most half a second is left. An ask with a time of its own would take a second and a half.
    let took = asked_again.elapsed();
    assert!(took < Duration::from_millis(1400), "{took:?}");
    router.assert_none_live().await;
    model.assert_no_request();

    let again = ask(&broca, "slow", "again", QUEUE).await;
    assert!(is_active(&again, "slow"), "{again:?}");
    assert_eq!(runs_to_its_end(&broca, &mut model, "slow").await, 2222);
    stop(broca).await;
}

/// After a restart nobody remembers that an admission was released, so the send asks under its run
/// id again. A member that routing compares (`service_tier` here, `standard` now where the first ask
/// named none) has changed since, and routing refuses it `admission_conflict`. The send gives the
/// earlier admission back and asks once more under a new id, and is not refused for good.
#[tokio::test]
async fn a_send_repeated_after_a_restart_asks_under_a_new_id_when_routing_knows_the_old_one() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_send_repeated_after_a_restart_asks_under_a_new_id_when_routing_knows_the_old_one",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("final-restart").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let send = asking(&broca, "again", QUEUE);
    at_the_vault.await.unwrap();
    turn(&broca.trust, Some(withdrawn()));
    release.send(()).unwrap();
    assert_eq!(refused(send.await.unwrap())["code"], "catalog_withdrawn");
    router.assert_none_live().await;
    stop(broca).await;

    let (broca, _lists) = start(&computer, &model.url, verified(A), &router).await;
    turn(&broca.trust, Some(verified(A)));
    let again = ask_for(&broca, "again", at_level("again", Some("standard")), QUEUE).await;
    assert!(is_active(&again, "again"), "{again:?}");
    router
        .assert_only_live(&broca, "again", "apikey:deepseek")
        .await;
    let new = router.live()[0].0.clone();
    // The earlier admission is given back beside the new ask, which doesn't wait for that.
    broca_test_support::wait_until("the earlier admission is given back again", || async {
        let log = router.log();
        let released = log.iter().filter(|line| *line == "released again");
        (released.count() == 2)
            .then_some(())
            .ok_or(format!("{log:?}"))
    })
    .await;
    let mut asked = router.log();
    asked.retain(|line| line.starts_with("asked"));
    assert_eq!(
        asked[1..],
        ["asked again".to_owned(), format!("asked {new}")]
    );
    assert_eq!(runs_to_its_end(&broca, &mut model, "again").await, 1111);
    router.assert_none_live().await;
    stop(broca).await;
}

/// Routing's refusal at a limit that the person has to raise.
fn at_a_spending_limit() -> Value {
    let limit = json!({"scope": "overall", "period": "day", "limit_nanos": 20,
        "spent_nanos": 20, "resets_at_ms": 4_102_444_800_000_u64});
    json!({"code": "spend_limit_reached", "message": "limit reached",
        "detail": {"limit": limit, "card_id": "card"}})
}

/// A runner that checks what its runs spend.
async fn start_metered(
    computer: &Computer,
    model: &Model,
    router: &Arc<Router>,
) -> (Arc<Broca>, Arc<Lists>) {
    let metered = |executor: LiveLoopExecutor| executor.with_spend_budget(Arc::new(NoVerdicts));
    start_with(computer, &model.url, verified(A), router, metered).await
}

/// Routing refuses an ask under the run id at a spending limit. The run starts paused and waits for
/// the approval.
#[tokio::test]
async fn a_spending_limit_under_the_run_id_pauses_the_run() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_spending_limit_under_the_run_id_pauses_the_run",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("final-spending-pause").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start_metered(&computer, &model, &router).await;
    router.refuse_next(at_a_spending_limit());
    let sent = ask(&broca, "paid", "again", QUEUE).await;
    assert!(is_active(&sent, "paid"), "{sent:?}");
    let status = broca.status_in("paid", &["paused", "error"]).await;
    assert_eq!(status["pause_reason"], "spend_limit", "{status}");
    assert_eq!(router.log(), ["asked paid"]);
    assert!(router.0.lock().unwrap().cards.contains("paid"));
    model.assert_no_request();
    stop(broca).await;
}

#[tokio::test]
async fn direct_refusing_send_gets_the_routing_limit_without_a_run_start() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::direct_refusing_send_gets_the_routing_limit_without_a_run_start",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("direct-refusing-spend-limit").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    router.0.lock().unwrap().declares_account_for_card = true;
    let (broca, _lists) = start_metered(&computer, &model, &router).await;
    let mut refusal = at_a_spending_limit();
    refusal["detail"].as_object_mut().unwrap().remove("card_id");
    router.refuse_next(refusal.clone());
    let mut request = at_level("Don't wait for spending approval.", None);
    request.refuse_spend_limit = true;

    // Queue is the default delivery mode; with no other run, the registry admits this send directly.
    let answer = ask_for(&broca, "paid", request, QUEUE).await;
    let Err(ServeError::AccountSelectionRefused(error)) = answer else {
        panic!("a direct send must return Routing's spending refusal, got {answer:?}");
    };
    assert_eq!(error.routing_code, "spend_limit_reached");
    assert_eq!(error.routing_detail.as_deref(), Some(&refusal["detail"]));
    let log = router.log();
    let admissions: Vec<_> = log
        .iter()
        .filter(|line| line.starts_with("asked "))
        .collect();
    assert_eq!(admissions, ["asked paid"]);
    assert_written(&broca, false).await;
    model.assert_no_request();
    stop(broca).await;
}

/// A send that asks under a new admission id is refused at a spending limit. Its run can't be
/// started paused, because a pause only keeps a request made under the run id. So the sender hears
/// routing's refusal, its card is withdrawn, and another attempt asks with a fresh id.
#[tokio::test]
async fn a_spending_limit_under_a_new_id_withdraws_the_card_and_the_next_send_asks_afresh() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_spending_limit_under_a_new_id_withdraws_the_card_and_the_next_send_asks_afresh",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("final-spending").await;
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (broca, _lists) = start_metered(&computer, &model, &router).await;
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let send = asking(&broca, "paid", QUEUE);
    at_the_vault.await.unwrap();
    broca_catalog::install_global_catalog_cache(list(Some(B), 2222));
    turn(&broca.trust, Some(verified(B)));
    router.refuse_next(at_a_spending_limit());
    release.send(()).unwrap();
    let error = send.await.unwrap().unwrap_err();
    assert!(
        matches!(&error, ServeError::AccountSelectionRefused(refusal)
            if refusal.routing_code == "spend_limit_reached"),
        "{error:?}"
    );
    assert_written(&broca, false).await;
    router.assert_none_live().await;
    model.assert_no_request();

    assert!(router.0.lock().unwrap().cards.is_empty());
    let again = ask(&broca, "paid", "again", QUEUE).await;
    assert!(is_active(&again, "paid"), "{again:?}");
    let log = router.log();
    let [plain, released, new, card, repeated] = &log[..] else {
        panic!("{log:?}");
    };
    assert_eq!(
        (plain.as_str(), released.as_str()),
        ("asked paid", "released paid")
    );
    assert_ne!(new, plain);
    assert_eq!(card.strip_prefix("released "), new.strip_prefix("asked "));
    assert_ne!(repeated, new);
    router
        .assert_only_live(&broca, "paid", "apikey:deepseek")
        .await;
    assert_eq!(runs_to_its_end(&broca, &mut model, "paid").await, 2222);
    assert_eq!(
        journal(&broca.records().await, "paid").attempts,
        [Some(200)]
    );
    stop(broca).await;
}

/// A computer whose vault has a ChatGPT sign-in.
async fn chatgpt_computer(label: &str) -> Computer {
    let root = fresh_vault_root(label);
    broca_owner_only::create_dir(root.join("state")).unwrap();
    broca_owner_only::create_dir(root.join("trust")).unwrap();
    let expiry = ExpiryScript {
        chatgpt_jwt: true,
        account_id: Some("acct-chatgpt"),
        ..Default::default()
    };
    let (accept, reports) = (RouteOpenScript::Accept, ReportScript::MarksStale);
    Computer {
        vault: CapturingVaultDaemon::start_scripted(&root, accept, false, reports, expiry).await,
        root,
        vault_limit: Duration::from_secs(2),
        sign_ins: listed_credentials([]),
        spending: None,
    }
}

/// Sends what a ChatGPT sign-in is used for to `url`.
fn chatgpt_at(url: &str) -> broca_module_serve::provider_overrides::ProviderOverrides {
    let overrides = json!({"providers": {"openai": {"base_url": url}}}).to_string();
    broca_module_serve::provider_overrides::ProviderOverrides::parse(&overrides).unwrap()
}

/// A runner whose sends can sign in with ChatGPT, with `model` as OpenAI.
async fn start_persistent(
    label: &str,
    model: &Model,
    router: &Arc<Router>,
) -> (Computer, Arc<Broca>) {
    let computer = chatgpt_computer(label).await;
    let overrides = chatgpt_at(&model.url);
    let at_the_model = |executor: LiveLoopExecutor| executor.with_provider_overrides(overrides);
    let started = start_with(&computer, &model.url, verified(A), router, at_the_model);
    let (broca, _lists) = started.await;
    (computer, broca)
}

/// A send for a persistent run on the ChatGPT sign-in, going on by itself.
fn ask_persistent(broca: &Arc<Broca>, id: &'static str, how: How) -> waits::Asking {
    let request = json!({
        "model": {"provider_module_id": "openai", "model_id": "listed"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
        "auth": {"method": "chatgpt"},
        "reasoning_mode": "persistent",
    });
    let broca = broca.clone();
    tokio::spawn(
        async move { ask_for(&broca, id, serde_json::from_value(request).unwrap(), how).await },
    )
}

/// A send for a persistent run on a ChatGPT sign-in reads the sign-in's models before the run's
/// settings are recorded. If the list is withdrawn before that read, the read isn't sent, and the
/// send is refused as withdrawn, also when an earlier answer is at hand. Only an endpoint that fails
/// under a list that may be used is named as the missing prerequisite.
#[tokio::test]
async fn a_persistent_send_is_refused_for_its_list_and_not_for_the_models_it_did_not_read() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_persistent_send_is_refused_for_its_list_and_not_for_the_models_it_did_not_read",
    ) {
        return;
    }
    let _list = install_catalog(sites::persistent_list());
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (computer, broca) = start_persistent("final-persistent", &model, &router).await;
    let send = |id| ask_persistent(&broca, id, QUEUE);
    let withdrawn_refusal = json!({"code": "catalog_withdrawn", "detail": {}});

    // Withdrawn before the read, without an earlier answer.
    let withdrawn_before_the_read = |id| {
        let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
        let (send, trust) = (send(id), broca.trust.clone());
        async move {
            at_the_vault.await.unwrap();
            turn(&trust, Some(withdrawn()));
            release.send(()).unwrap();
            refused(send.await.unwrap())
        }
    };
    assert_eq!(withdrawn_before_the_read("unread").await, withdrawn_refusal);
    model.assert_no_request();

    // The endpoint fails while the list may be used.
    turn(&broca.trust, Some(verified(A)));
    let failing = send("failing");
    let read = model.next().await;
    assert!(read.path.contains("/models?"), "{}", read.path);
    read.answer_json(500, json!({})).await;
    let error = failing.await.unwrap().unwrap_err();
    let body = serde_json::to_value(admission_refusal(&error).unwrap()).unwrap();
    assert!(body.to_string().contains("reasoning_mode"), "{body}");
    assert!(
        matches!(error, ServeError::ReasoningModeRefused(_)),
        "{error:?}"
    );

    // Withdrawn while the endpoint answers, which leaves its answer for later sends.
    let answered = send("answered");
    let read = model.next().await;
    turn(&broca.trust, Some(withdrawn()));
    let budget = json!({"instructions": "Check the clock.", "budget_seconds": 86400,
        "deadline_template": "By {{ deadline }}.", "refresh_interval_seconds": 43200});
    let models = json!([{"slug": "listed",
        "model_messages": {"persistent_turn_budget": budget}}]);
    read.answer_json(200, json!({ "models": models })).await;
    assert_eq!(refused(answered.await.unwrap()), withdrawn_refusal);

    turn(&broca.trust, Some(verified(A)));
    assert_eq!(withdrawn_before_the_read("cached").await, withdrawn_refusal);
    model.assert_no_request();
    router.assert_none_live().await;
    assert_written(&broca, false).await;

    // A queued send whose turn has come ends undelivered for the same reason, with that earlier
    // answer at hand.
    turn(&broca.trust, Some(verified(A)));
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let due = ask_persistent(&broca, "due", IDLE_START);
    at_the_vault.await.unwrap();
    turn(&broca.trust, Some(withdrawn()));
    release.send(()).unwrap();
    let due = due.await.unwrap();
    assert!(is_pending(&due), "{due:?}");
    due_turns::undelivered(&broca, &mut model, None).await;
    router.assert_none_live().await;
    stop(broca).await;
}

/// The same for a queued send whose turn has come, when the sign-in's models were never read. The
/// error it ends with names the list and not the reasoning mode.
#[tokio::test]
async fn a_due_persistent_send_ends_for_its_list_without_reading_the_models() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::a_due_persistent_send_ends_for_its_list_without_reading_the_models",
    ) {
        return;
    }
    let _list = install_catalog(sites::persistent_list());
    let mut model = Model::start().await;
    let router = Arc::<Router>::default();
    let (computer, broca) = start_persistent("final-persistent-due", &model, &router).await;
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let due = ask_persistent(&broca, "due", IDLE_START);
    at_the_vault.await.unwrap();
    turn(&broca.trust, Some(withdrawn()));
    release.send(()).unwrap();
    let due = due.await.unwrap();
    assert!(is_pending(&due), "{due:?}");
    due_turns::undelivered(&broca, &mut model, None).await;
    router.assert_none_live().await;
    stop(broca).await;
}
