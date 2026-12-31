//! What a new send is answered while its model list may not be used: refused before anything is
//! written or sent, with its id left free, and admitted under the list a refresh brings.

use super::*;
use broca_catalog::CatalogCache;
use broca_module::serve::admission_refusal::admission_refusal;
use broca_module::serve::{SendRequest, SendResponse, ServeError};
use broca_module_serve::catalog_refresh::PollError;
use broca_module_serve::catalog_trust::{ListSource, SendList};
use broca_protocol::{Delivery, DeliveryOrder};
use tokio::sync::watch;

mod crash_recovery;
mod due_commands;
mod due_turns;
mod final_check;
mod retries;
mod routing;
mod sign_ins;
mod waits;
mod withdrawal_wait;

#[tokio::test]
async fn pending_leaves_new_send_keys_free_even_with_a_saved_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::pending_leaves_new_send_keys_free_even_with_a_saved_list",
    ) {
        return;
    }
    for remembered in [false, true] {
        let _list = install_catalog(list(Some(A), 1111));
        let computer = Computer::new(&format!("pending-new-{remembered}")).await;
        let mut model = Model::start().await;
        let (broca, lists) = start(&computer, &model.url, verified(A)).await;
        broca.start_run("r1", "hello").await;
        final_check::runs_to_its_end(&broca, &mut model, "r1").await;
        let before = broca.records().await;
        if remembered {
            remember_withdrawal(&broca.trust).await;
        }
        turn(&broca.trust, Some(pending_after_reset()));
        let refusal = ask(&broca, "free", "nothing sent", QUEUE).await;
        if !remembered {
            let wire = admission_refusal(refusal.as_ref().unwrap_err()).unwrap();
            capture_sample("pending-new-send", &serde_json::to_value(wire).unwrap());
        }
        let answer = refused(refusal);
        assert_eq!(
            answer,
            json!({"code": "transient", "detail": {"class": "transient"}})
        );
        assert_eq!(lists.reads(), 0);
        assert_eq!(broca.records().await, before);
        model.assert_no_request();

        let _legacy = install_catalog(list(None, 2222));
        assert_downgrade_after_reset(&broca.trust, remembered).await;
        if remembered {
            let answer = refused(ask(&broca, "free", "still nothing", QUEUE).await);
            assert_eq!(answer, json!({"code": "catalog_withdrawn", "detail": {}}));
            assert_eq!(broca.records().await, before);
            model.assert_no_request();
            turn(
                &broca.trust,
                Some(record(CatalogTrustState::Verified, B, 0)),
            );
        }
        assert!(is_active(
            &ask(&broca, "free", "different content", QUEUE).await,
            "free"
        ));
        assert_eq!(
            final_check::runs_to_its_end(&broca, &mut model, "free").await,
            2222
        );
        assert_eq!(journal(&broca.records().await, "free").trust_id, None);
        broca.stop().await;
    }
}

/// What a refresh finds.
#[derive(Clone)]
enum Served {
    /// Nothing yet: the refresh goes on until something else is served.
    Held,
    Nothing,
    Withdrawn,
    List(Arc<CatalogCache>),
}

/// The process's model list, and the Model Catalog that refreshes it.
struct Lists {
    served: watch::Sender<Served>,
    /// The refresh that is going on or went on last, and what it found.
    refresh: Mutex<Option<watch::Receiver<Option<Served>>>>,
    reads: AtomicU64,
    trust: std::sync::OnceLock<Arc<TestTrust>>,
    /// A list to install once the check of new sends has looked this many more times at which list
    /// is installed.
    replaced_after: Mutex<Option<(u32, Arc<CatalogCache>)>>,
}

impl Lists {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            served: watch::channel(Served::Nothing).0,
            refresh: Mutex::default(),
            reads: AtomicU64::new(0),
            trust: Default::default(),
            replaced_after: Mutex::default(),
        })
    }

    fn serve(&self, served: Served) {
        self.served.send_replace(served);
    }

    fn reads(&self) -> u64 {
        self.reads.load(Ordering::SeqCst)
    }

    /// One refresh serves everyone who asks while it goes on, and goes on when nobody waits for it any more.
    fn join_refresh(self: &Arc<Self>) -> watch::Receiver<Option<Served>> {
        let mut refresh = self.refresh.lock().unwrap();
        if let Some(going_on) = refresh.as_ref().filter(|found| found.borrow().is_none()) {
            return going_on.clone();
        }
        self.reads.fetch_add(1, Ordering::SeqCst);
        let (tell, found) = watch::channel(None);
        *refresh = Some(found.clone());
        let lists = self.clone();
        tokio::spawn(async move {
            let mut served = lists.served.subscribe();
            let ready = served.wait_for(|served| !matches!(served, Served::Held));
            let served = ready.await.unwrap().clone();
            match &served {
                Served::Withdrawn => lists.trust.get().unwrap().refuse_as_withdrawn(),
                Served::List(list) => broca_catalog::install_global_catalog_cache(list.clone()),
                Served::Held | Served::Nothing => {}
            }
            tell.send_replace(Some(served));
        });
        found
    }
}

struct Source(Arc<Lists>);

#[async_trait::async_trait]
impl ListSource for Source {
    fn installed(&self) -> Option<Option<String>> {
        let id = broca_catalog::catalog().ok();
        let id = id.map(|list| list.trust_id().map(str::to_owned));
        let mut replaced = self.0.replaced_after.lock().unwrap();
        if let Some((looks, _)) = &mut *replaced {
            *looks -= 1;
        }
        if let Some((_, list)) = replaced.take_if(|(looks, _)| *looks == 0) {
            broca_catalog::install_global_catalog_cache(list);
        }
        id
    }

    async fn refresh(&self) -> Result<(), PollError> {
        let mut found = self.0.join_refresh();
        let found = found.wait_for(Option::is_some).await.unwrap().clone();
        match found.unwrap() {
            Served::Held => unreachable!(),
            Served::Nothing => Err(PollError::Transport("Model Catalog is down".into())),
            Served::Withdrawn => Err(PollError::Withdrawn),
            Served::List(_) => Ok(()),
        }
    }
}

/// The runner with its check of new sends.
async fn start(computer: &Computer, url: &str, record: CatalogTrust) -> (Broca, Arc<Lists>) {
    let lists = Lists::new();
    let source = Source(lists.clone());
    let broca = computer.start_with(url, record, |executor, trust| {
        assert!(lists.trust.set(trust.clone()).is_ok());
        executor.with_send_list(SendList::new(trust.reader.clone(), source))
    });
    (broca.await, lists)
}

/// How a send asks to be delivered.
#[derive(Clone, Copy, Debug)]
enum How {
    Mode(Delivery),
    Ordered(&'static [&'static str]),
}

impl How {
    fn is_interrupt(self) -> bool {
        matches!(self, How::Mode(Delivery::Interrupt))
    }
}

const QUEUE: How = How::Mode(Delivery::Queue);
const INTERRUPT: How = How::Mode(Delivery::Interrupt);
const STEER: How = How::Mode(Delivery::Steer);
const IDLE_START: How = How::Ordered(&["idle_start"]);

/// A send as the serving layer makes it, through everything that comes before the session actor.
async fn ask(broca: &Broca, id: &str, text: &str, how: How) -> Result<SendResponse, ServeError> {
    ask_as(broca, None, id, text, how).await
}

/// [`ask`], from the module `caller`.
async fn ask_as(
    broca: &Broca,
    caller: Option<&str>,
    id: &str,
    text: &str,
    how: How,
) -> Result<SendResponse, ServeError> {
    ask_model(broca, caller, id, text, how, ("deepseek", Some("apikey"))).await
}

/// [`ask_as`], for the model of `provider`, naming a sign-in of the kind `method` if any.
async fn ask_model(
    broca: &Broca,
    caller: Option<&str>,
    id: &str,
    text: &str,
    how: How,
    (provider, method): (&str, Option<&str>),
) -> Result<SendResponse, ServeError> {
    let request = json!({
        "model": {"provider_module_id": provider, "model_id": "listed"},
        "input": [{"role": "user", "content": [{"type": "text", "text": text}]}],
        "auth": method.map(|method| json!({"method": method})),
    });
    let mut request: broca_protocol::SubmissionRequest = serde_json::from_value(request).unwrap();
    request.principal = caller.map(|module| broca_protocol::BindPrincipal::Reserved {
        module_id: module.into(),
    });
    ask_for(broca, id, request, how).await
}

async fn ask_for(
    broca: &Broca,
    id: &str,
    request: broca_protocol::SubmissionRequest,
    how: How,
) -> Result<SendResponse, ServeError> {
    let (delivery, order) = match how {
        How::Mode(delivery) => (delivery, None),
        How::Ordered(modes) => {
            let order: DeliveryOrder = serde_json::from_value(json!({"modes": modes})).unwrap();
            (Delivery::Queue, Some(order))
        }
    };
    let send = broca.registry.send(SendRequest {
        opening_agent_id: None,
        list_wait: Default::default(),
        session_class: None,
        retention: None,
        conversation_key: None,
        session: session(),
        run_id: Some(RunId(id.into())),
        send_id: Some(id.into()),
        title: None,
        request: Box::new(request),
        skip_materialization: false,
        kind: broca_module::executor::RunKind::FreshOrResume,
        delivery,
        stop_sequences_named: false,
        plan: None,
        order,
    });
    send.await
}

/// The refusal of a send as its caller reads it. Only a list that is withdrawn is called that.
fn refused(answer: Result<SendResponse, ServeError>) -> Value {
    let error = answer.unwrap_err();
    let body = serde_json::to_value(admission_refusal(&error).unwrap()).unwrap();
    let says_withdrawn = body["message"].as_str().unwrap().contains("withdrawn");
    let is_withdrawn = body["code"] == "catalog_withdrawn" && body["detail"] == json!({});
    assert_eq!(says_withdrawn, is_withdrawn, "{body}");
    json!({"code": body["code"], "detail": body["detail"]})
}

fn is_active(answer: &Result<SendResponse, ServeError>, run: &str) -> bool {
    matches!(answer, Ok(SendResponse::Active { run_id, .. }) if run_id == run)
}

fn is_pending(answer: &Result<SendResponse, ServeError>) -> bool {
    matches!(answer, Ok(SendResponse::Pending { .. }))
}

async fn log(broca: &Broca) -> String {
    format!("{:?}", broca.records().await)
}

/// A send of each kind that would start a run, first to a session that doesn't exist yet and then
/// to an idle one. Refused, it leaves no session, no record and no request, and the same send is
/// admitted once the list may be used.
#[tokio::test]
async fn a_send_refused_for_its_list_leaves_nothing_and_may_be_sent_again() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_send_refused_for_its_list_leaves_nothing_and_may_be_sent_again",
    ) {
        return;
    }
    struct Case {
        name: &'static str,
        /// `None` for an older Model Catalog, which serves no trust record.
        seen: Option<Option<CatalogTrust>>,
        has_list: bool,
        served: Served,
        reads: bool,
        refusal: Value,
    }
    let withdrawn_refusal = json!({"code": "catalog_withdrawn", "detail": {}});
    let caused = |cause: &str| json!({"code": "catalog_withdrawn", "detail": {"cause": cause}});
    let transient = json!({"code": "transient", "detail": {"class": "transient"}});
    let case = |name, seen, has_list, served, reads, refusal: &Value| Case {
        name,
        seen,
        has_list,
        served,
        reads,
        refusal: refusal.clone(),
    };
    let newer = Some(Some(verified(B)));
    let since_zero = Some(Some(record(CatalogTrustState::Verified, B, 0)));
    let pending = Some(Some(record(CatalogTrustState::FirstReleasePending, B, 4)));
    use Served::{Nothing, Withdrawn};
    for Case {
        name,
        seen,
        has_list,
        served,
        reads,
        refusal,
    } in [
        case(
            "withdrawn",
            Some(Some(withdrawn())),
            true,
            Nothing,
            false,
            &withdrawn_refusal,
        ),
        case(
            "withdrawn-unread",
            newer.clone(),
            true,
            Withdrawn,
            true,
            &withdrawn_refusal,
        ),
        case(
            "replaced",
            newer.clone(),
            true,
            Nothing,
            true,
            &caused("model_list_refresh_failed"),
        ),
        case(
            "unreadable",
            Some(None),
            true,
            Nothing,
            false,
            &caused("trust_record_unreadable"),
        ),
        case("no-list", newer, false, Nothing, true, &transient),
        case("no-list-zero", since_zero, false, Nothing, true, &transient),
        case("older-catalog", None, true, Nothing, true, &transient),
        case("pending", pending, true, Nothing, false, &transient),
    ] {
        let computer = Computer::new(&format!("send-{name}")).await;
        let mut model = Model::start().await;
        let (broca, lists) = start(&computer, &model.url, verified(A)).await;
        for (id, ways) in [
            ("first", &[QUEUE, IDLE_START][..]),
            ("later", &[QUEUE, STEER, INTERRUPT, IDLE_START]),
        ] {
            let exists = broca.registry.session_written(&session()).unwrap();
            assert_eq!(exists, id == "later", "{name}");
            let before = if exists {
                log(&broca).await
            } else {
                String::new()
            };
            let empty = Arc::new(CatalogCache::empty());
            let _held = install_catalog(if has_list { list(Some(A), 1111) } else { empty });
            match &seen {
                Some(record) => broca.trust.answer(record.clone()),
                None => broca.trust.answer_legacy(),
            }
            broca.trust.expire_permission();
            lists.serve(served.clone());
            let read_before = lists.reads();
            for how in ways {
                let answer = refused(ask(&broca, id, "hello", *how).await);
                assert_eq!(answer, refusal, "{name}, {id}, {how:?}");
            }
            assert_eq!(lists.reads() > read_before, reads, "{name}, {id}");
            model.assert_no_request();
            if exists {
                assert_eq!(log(&broca).await, before, "{name}");
            }
            let exists_now = broca.registry.session_written(&session()).unwrap();
            assert_eq!(exists_now, exists, "{name}");

            lists.serve(Served::List(list(Some(A), 2222)));
            turn(&broca.trust, Some(verified(A)));
            let accepted = ask(&broca, id, "hello", QUEUE).await;
            assert!(is_active(&accepted, id), "{name}, {id}: {accepted:?}");
            model.next().await.answering().await.finish().await;
            assert_eq!(broca.ended(id).await["state"], "completed", "{name}");
        }
        broca.stop().await;
    }
}

/// The list is withdrawn while a run is going. What would start another run is refused, and an
/// interrupt refused that way stops nothing. What belongs to the run or the queue already is
/// answered as ever: a message that joins the run, and a send that was accepted before, whose id
/// still can't be used for other words.
#[tokio::test]
async fn a_withdrawn_list_refuses_new_sends_and_leaves_the_running_turn_alone() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_withdrawn_list_refuses_new_sends_and_leaves_the_running_turn_alone",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("send-running").await;
    let mut model = Model::start().await;
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    assert!(is_active(
        &ask(&broca, "running", "hello", QUEUE).await,
        "running"
    ));
    let answer = model.next().await.answering().await;
    assert!(is_pending(&ask(&broca, "queued", "next", QUEUE).await));

    turn(&broca.trust, Some(withdrawn()));
    let before = log(&broca).await;
    for how in [QUEUE, INTERRUPT, IDLE_START] {
        let answer = refused(ask(&broca, "new", "stop", how).await);
        assert_eq!(answer["code"], "catalog_withdrawn", "{how:?}");
    }
    assert!(is_active(
        &ask(&broca, "running", "hello", QUEUE).await,
        "running"
    ));
    assert!(is_pending(&ask(&broca, "queued", "next", QUEUE).await));
    for id in ["running", "queued"] {
        let changed = ask(&broca, id, "other words", QUEUE).await;
        assert!(
            matches!(changed, Err(ServeError::SendIdReuse { .. })),
            "{changed:?}"
        );
    }
    assert_eq!(log(&broca).await, before);

    assert!(is_active(
        &ask(&broca, "steer", "steered", STEER).await,
        "running"
    ));
    let joins = How::Ordered(&["steer", "idle_start"]);
    assert!(is_pending(&ask(&broca, "ordered", "in order", joins).await));
    model.assert_no_request();
    assert_eq!(lists.reads(), 0);

    turn(&broca.trust, Some(verified(A)));
    answer.finish().await;
    let next = model.next().await;
    assert_eq!(next.texts(), ["hello", "done", "steered", "in order"]);
    next.answering().await.finish().await;
    assert_eq!(broca.ended("running").await["state"], "completed");
    model.next().await.answering().await.finish().await;
    assert_eq!(broca.ended("queued").await["state"], "completed");

    // The send that never got in is still free, and a finished one replays without a check.
    turn(&broca.trust, Some(withdrawn()));
    let replayed = ask(&broca, "running", "hello", QUEUE).await;
    assert!(
        matches!(replayed, Ok(SendResponse::Finished { .. })),
        "{replayed:?}"
    );
    turn(&broca.trust, Some(verified(A)));
    assert!(is_active(&ask(&broca, "new", "stop", QUEUE).await, "new"));
    model.next().await.answering().await.finish().await;
    assert_eq!(broca.ended("new").await["state"], "completed");
    broca.stop().await;
}

/// A caller that may not send to the session hears that, whatever became of the list.
#[tokio::test]
async fn a_caller_that_may_not_send_is_told_so_before_the_list_is_asked_about() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_caller_that_may_not_send_is_told_so_before_the_list_is_asked_about",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("send-caller").await;
    let mut model = Model::start().await;
    let (broca, _lists) = start(&computer, &model.url, verified(A)).await;
    let owned = ask_as(&broca, Some("owner"), "first", "hello", QUEUE).await;
    assert!(is_active(&owned, "first"), "{owned:?}");
    model.next().await.answering().await.finish().await;
    broca.ended("first").await;

    let foreign = ask_as(&broca, Some("other"), "foreign", "hello", IDLE_START).await;
    let foreign = format!("{:?}", foreign.unwrap_err());
    turn(&broca.trust, Some(withdrawn()));
    let refused = ask_as(&broca, Some("other"), "foreign", "hello", IDLE_START).await;
    assert_eq!(format!("{:?}", refused.unwrap_err()), foreign);
    let refused = ask_as(&broca, Some("owner"), "owned", "hello", QUEUE).await;
    assert!(
        matches!(refused, Err(ServeError::CatalogWithdrawn(_))),
        "{refused:?}"
    );
    broca.stop().await;
}

/// After a restart, a saved list that the trust record still names serves sends while Model
/// Catalog is down. One that was replaced meanwhile isn't asked about a model it doesn't know: the
/// send is judged by the list that the refresh brings.
#[tokio::test]
async fn a_saved_list_serves_sends_after_a_restart_only_while_it_is_the_one_in_force() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_saved_list_serves_sends_after_a_restart_only_while_it_is_the_one_in_force",
    ) {
        return;
    }
    let computer = Computer::new("send-restart").await;
    let mut model = Model::start().await;
    let without_the_model = || list_of(Some(A), "anthropic", "@ai-sdk/anthropic", 1111);
    for (id, saved, in_force, limit) in [
        ("before", list(Some(A), 1111), A, 1111),
        ("offline", list(Some(A), 1111), A, 1111),
        ("replaced", without_the_model(), B, 2222),
    ] {
        let _saved = install_catalog(saved);
        let (broca, lists) = start(&computer, &model.url, verified(in_force)).await;
        if in_force == B {
            lists.serve(Served::List(list(Some(B), 2222)));
        }
        let sent = ask(&broca, id, "hello", QUEUE).await;
        assert!(is_active(&sent, id), "{id}: {sent:?}");
        let request = model.next().await;
        assert_eq!(request.body["max_tokens"], limit);
        request.answering().await.finish().await;
        assert_eq!(broca.ended(id).await["state"], "completed");
        assert_eq!(
            journal(&broca.records().await, id).trust_id.as_deref(),
            Some(in_force)
        );
        assert_eq!(lists.reads(), u64::from(in_force == B), "{id}");
        broca.stop().await;
    }
}

/// `BROCA_PROVIDER_BASE_URL` puts one test address in place of every provider, also for a model that
/// no list knows. Such a turn takes no settings from the list, but it starts under the one in force
/// and is refused under a withdrawn one, like any other.
#[tokio::test]
async fn an_unlisted_model_at_the_test_address_is_judged_by_the_list_in_force() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::an_unlisted_model_at_the_test_address_is_judged_by_the_list_in_force",
    ) {
        return;
    }
    let computer = Computer::new("send-test-address").await;
    let mut model = Model::start().await;
    let _saved = install_catalog(list(Some(A), 1111));
    let lists = Lists::new();
    let source = Source(lists.clone());
    let url = model.url.clone();
    let broca = computer.start_with(&url, verified(A), |mut executor, trust| {
        assert!(lists.trust.set(trust.clone()).is_ok());
        executor.provider_base_url = Some(url.clone());
        executor.with_send_list(SendList::new(trust.reader.clone(), source))
    });
    let broca = broca.await;
    let unlisted = ("mock", None);

    let sent = ask_model(&broca, None, "one", "hello", QUEUE, unlisted).await;
    assert!(is_active(&sent, "one"), "{sent:?}");
    model.next().await.answering().await.finish().await;
    assert_eq!(broca.ended("one").await["state"], "completed");
    let recorded = journal(&broca.records().await, "one").trust_id.clone();
    assert_eq!(recorded.as_deref(), Some(A));

    turn(&broca.trust, Some(withdrawn()));
    let sent = ask_model(&broca, None, "two", "hello", QUEUE, unlisted).await;
    assert_eq!(refused(sent)["code"], "catalog_withdrawn");
    broca.stop().await;
}

/// Not only sends read the list: the images a model takes, the model a plan names and the one a
/// chat moves to are looked up in it too. They find no list until a check has permitted the one that was read from disk.
#[tokio::test]
async fn a_saved_list_answers_nothing_until_a_check_has_permitted_it() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_saved_list_answers_nothing_until_a_check_has_permitted_it",
    ) {
        return;
    }
    let _saved = install_catalog(list(Some(A), 1111));
    let root = fresh_vault_root("send-first-use");
    let (executor, server) = stand_in_executor(&root).await;
    let trust = trust("trust-first-use", withdrawn());
    let lists = Lists::new();
    assert!(lists.trust.set(trust.clone()).is_ok());
    let mut executor =
        executor.with_send_list(SendList::new(trust.reader.clone(), Source(lists.clone())));
    executor.provider_base_url = Some("http://127.0.0.1:1/v1".into());
    let request: broca_protocol::SubmissionRequest = serde_json::from_value(json!({
        "model": {"provider_module_id": "deepseek", "model_id": "listed"}, "input": [],
    }))
    .unwrap();
    let plan = selection_plan(Some(json!({"provider": "deepseek", "model": "listed"})));
    let moved = serde_json::from_value(json!({
        "reader": "synthetic-compactor", "preset": "head",
        "model": {"provider": "deepseek", "model": "listed"},
    }))
    .unwrap();
    for (seen, served, readable) in [
        (Some(withdrawn()), Served::Nothing, false),
        (Some(verified(B)), Served::Nothing, false),
        (Some(verified(B)), Served::List(list(Some(B), 2222)), true),
        // Only the first use is held back. Sends and requests are checked each time.
        (Some(withdrawn()), Served::Nothing, true),
    ] {
        turn(&trust, seen);
        lists.serve(served);
        let profile = executor.media_profile(&request).await;
        assert_eq!(profile.is_ok(), readable);
        if let Err(error) = profile {
            assert!(matches!(error, RunError::Transient(_)), "{error:?}");
        }
        let setup = executor.move_setup(&moved).await;
        let form = executor.signature_form(&request.model).await;
        assert_eq!((setup.is_ok(), form.is_ok()), (readable, readable));
        for error in [setup.err(), form.err()].into_iter().flatten() {
            assert!(
                matches!(error, broca_module::executor::ModelFactsError::NotYet(_)),
                "{error:?}"
            );
        }
        let selected = executor.check_creating_plan_selection(&plan).await;
        assert_eq!(selected.is_ok_and(|model| model.is_some()), readable);
        assert_eq!(executor.check_plan_selection(&plan).await.is_ok(), readable);
    }
    server.abort();
    std::fs::remove_dir_all(root).unwrap();
}

/// A first send whose plan is checked before the session has an actor asks for the same list,
/// unless its id already belongs to a send of that session.
#[tokio::test]
async fn a_first_sends_plan_is_not_checked_under_a_withdrawn_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_first_sends_plan_is_not_checked_under_a_withdrawn_list",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("send-plan").await;
    let mut model = Model::start().await;
    let (broca, _lists) = start(&computer, &model.url, verified(A)).await;
    let may_plan = |id: &'static str| {
        let registry = broca.registry.clone();
        async move {
            let scope = broca_protocol::SendScope::Unstamped;
            registry
                .check_creating_send_list(&session(), Some(id), None, &scope, &Default::default())
                .await
        }
    };
    assert!(!may_plan("known").await.unwrap());
    turn(&broca.trust, Some(withdrawn()));
    let refusal = may_plan("known").await;
    assert!(
        matches!(refusal, Err(ServeError::CatalogWithdrawn(_))),
        "{refusal:?}"
    );

    turn(&broca.trust, Some(verified(A)));
    assert!(is_active(
        &ask(&broca, "known", "hello", QUEUE).await,
        "known"
    ));
    model.next().await.answering().await.finish().await;
    broca.ended("known").await;
    turn(&broca.trust, Some(withdrawn()));
    assert!(may_plan("known").await.unwrap());
    let refusal = may_plan("new").await;
    assert!(
        matches!(refusal, Err(ServeError::CatalogWithdrawn(_))),
        "{refusal:?}"
    );
    broca.stop().await;
}

/// Whether a first send repeats an earlier one can't be told while its session can't be read. That
/// is its answer, whatever became of the list, which isn't asked about.
#[tokio::test]
async fn a_first_send_to_a_session_that_cannot_be_read_is_told_so_before_the_list_is_asked_about() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_first_send_to_a_session_that_cannot_be_read_is_told_so_before_the_list_is_asked_about",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("send-unread").await;
    let mut model = Model::start().await;
    let (broca, _lists) = start(&computer, &model.url, verified(A)).await;
    assert!(is_active(
        &ask(&broca, "known", "hello", QUEUE).await,
        "known"
    ));
    model.next().await.answering().await.finish().await;
    broca.ended("known").await;
    broca.stop().await;

    let heads = heads(&computer.state());
    assert_eq!(heads.len(), 1);
    std::fs::write(&heads[0], b"not a head").unwrap();

    let (broca, _lists) = start(&computer, &model.url, withdrawn()).await;
    let checks = broca.trust.count_checks();
    let unread = broca.registry.send_status(&session(), "first", None).await;
    let unread = unread.unwrap_err();
    assert!(!matches!(unread, ServeError::UnknownSend), "{unread:?}");
    let refusal = broca
        .registry
        .check_creating_send_list(
            &session(),
            Some("first"),
            None,
            &broca_protocol::SendScope::Unstamped,
            &Default::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(format!("{refusal:?}"), format!("{unread:?}"));
    assert_eq!(checks.load(Ordering::SeqCst), 0);
    broca.stop().await;
}

/// An ordered send whose order can start no run sends no request of its own. It waits for a run
/// that takes it, and whether the list may be used is asked for that run. One that may start a run
/// is asked about.
#[tokio::test]
async fn an_ordered_send_that_starts_no_run_waits_without_a_question_about_the_list() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::an_ordered_send_that_starts_no_run_waits_without_a_question_about_the_list",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("send-order").await;
    let mut model = Model::start().await;
    let (broca, lists) = start(&computer, &model.url, verified(A)).await;
    assert!(is_active(
        &ask(&broca, "first", "hello", QUEUE).await,
        "first"
    ));
    model.next().await.answering().await.finish().await;
    broca.ended("first").await;

    turn(&broca.trust, Some(withdrawn()));
    let checks = broca.trust.count_checks();
    let waits = ask(&broca, "waits", "a note", How::Ordered(&["tool_result"])).await;
    assert!(is_pending(&waits), "{waits:?}");
    assert_eq!(checks.load(Ordering::SeqCst), 0);
    let starts = How::Ordered(&["tool_result", "idle_start"]);
    let refusal = refused(ask(&broca, "starts", "a note", starts).await);
    assert_eq!(refusal, json!({"code": "catalog_withdrawn", "detail": {}}));
    assert!(checks.load(Ordering::SeqCst) > 0);
    model.assert_no_request();
    assert_eq!(lists.reads(), 0);
    broca.stop().await;
}

/// A session that another module's scope reserved refuses anybody else's first send for that,
/// before its plan's model is asked about.
#[tokio::test]
async fn a_first_send_to_a_reserved_session_is_told_so_before_the_list_is_asked_about() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_first_send_to_a_reserved_session_is_told_so_before_the_list_is_asked_about",
    ) {
        return;
    }
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("send-reserved").await;
    let (broca, _lists) = start(&computer, "http://127.0.0.1:1/v1", withdrawn()).await;
    let module = |id: &str| broca_protocol::BindPrincipal::Reserved {
        module_id: id.into(),
    };
    let database = computer.root.join("addresses.db");
    let addresses = Arc::new(broca_store::SqliteStore::open(&database).unwrap());
    let sessions = broca_store::session_refs::StoredSessions::new(&computer.state());
    broca_store::session_refs::migrate(&database, &sessions).unwrap();
    let reservation = broca_store::session_address::ScopeReservation {
        owner: module("owner"),
        scope_ref: "head".into(),
    };
    let session = session();
    addresses
        .resolve_session_address(&session, Some(&session.project_root), Some(&reservation))
        .unwrap();
    broca.registry.set_session_address_inventory(addresses);

    let checks = broca.trust.count_checks();
    let scope = broca_protocol::SendScope::Unstamped;
    let refusal = broca
        .registry
        .check_creating_send_list(
            &session,
            Some("first"),
            Some(&module("other")),
            &scope,
            &Default::default(),
        )
        .await;
    assert!(
        matches!(refusal, Err(ServeError::ScopeRefused(_))),
        "{refusal:?}"
    );
    assert_eq!(checks.load(Ordering::SeqCst), 0);
    broca.stop().await;
}

/// The head file of each session kept under `folder`.
fn heads(folder: &Path) -> Vec<PathBuf> {
    let mut folders = vec![folder.to_owned()];
    let mut heads = Vec::new();
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                folders.push(path);
            } else if path.file_name().is_some_and(|name| name == "head") {
                heads.push(path);
            }
        }
    }
    heads
}

/// A check can run out between the look before a session is created and the one by the session's
/// actor. A session that was opened only for a send refused then goes away at once, with its actor
/// and its files, and the same send starts normally later.
#[tokio::test]
async fn a_session_opened_only_for_a_refused_send_goes_away_with_it() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::a_session_opened_only_for_a_refused_send_goes_away_with_it",
    ) {
        return;
    }
    use broca_module::actor::{SendKey, SendOutcome};
    let _list = install_catalog(list(Some(A), 1111));
    let computer = Computer::new("send-opened").await;
    let mut model = Model::start().await;
    let (broca, _lists) = start(&computer, &model.url, withdrawn()).await;
    let request = json!({
        "model": {"provider_module_id": "deepseek", "model_id": "listed"},
        "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
        "auth": {"method": "apikey"},
    });
    // Straight to the session's actor, without the look before the session is created.
    let answer = broca
        .registry
        .route_submission(
            &session(),
            broca_module::session_cmd::ActorSend {
                opening_agent_id: None,
                list_wait: Default::default(),
                session_class: None,
                retention: None,
                stop_sequences_named: false,
                conversation_key: None,
                title: None,
                run_id: Some(RunId("first".into())),
                request: Box::new(serde_json::from_value(request).unwrap()),
                kind: broca_module::executor::RunKind::FreshOrResume,
                key: SendKey::SendId("first".into()),
                skip_materialization: false,
                delivery: Delivery::Queue,
                plan: None,
                order: None,
            },
        )
        .await;
    assert!(
        matches!(answer, Ok(SendOutcome::CatalogWithdrawn(_))),
        "{answer:?}"
    );
    broca_test_support::wait_until("the session is gone", || async {
        let left = (broca.registry.open_sessions(), heads(&computer.state()));
        let gone = left.0.is_empty() && left.1.is_empty();
        gone.then_some(()).ok_or(format!("{left:?}"))
    })
    .await;
    assert!(!broca.registry.session_written(&session()).unwrap());
    model.assert_no_request();

    turn(&broca.trust, Some(verified(A)));
    assert!(is_active(
        &ask(&broca, "first", "hello", QUEUE).await,
        "first"
    ));
    model.next().await.answering().await.finish().await;
    assert_eq!(broca.ended("first").await["state"], "completed");
    assert_eq!(heads(&computer.state()).len(), 1);
    broca.stop().await;
}
