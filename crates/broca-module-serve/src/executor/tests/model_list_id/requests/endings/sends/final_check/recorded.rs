//! Records what Model Runner tells routing and the spending service about a run that was admitted a
//! second time, and what it writes down as the run's cost, for the owners of those two modules.
//! The set and how to record it again are described in its README.

use super::*;
use broca_module_serve::routing_capabilities::CapabilitySupport;
use broca_protocol::spend_budget::{ReleaseReply, ReleaseRequest, Verdict, VerdictRequest};
use broca_session_loop::spend_limit::{BudgetOwner, BudgetReply, Question};
use cortexkit_role_routing::account::AccountForAnswer;
use cortexkit_role_routing::account_continue::ContinueAnswer;
use cortexkit_role_routing::account_release::AccountReleaseAnswer;
use cortexkit_role_routing::ops::ROUTE_ACCOUNT_RELEASE;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const SET: &str = "tests/samples/broca-second-admission-v3";
const RUN: &str = "example-run";
/// What every recorded second admission is called.
const SECOND: &str = "example-run:00000000000000a1";
const SOURCE_INSTANCE: &str = "00000000-0000-4000-8000-00000000b0a5";
const HOUR_MS: u64 = 3_600_000;

fn now() -> u64 {
    crate::executor::epoch_millis().max(0) as u64
}

fn exchange(request: &str, reply: &str) -> String {
    format!("{{\"request\":{request},\"reply\":{reply}}}")
}

/// The spending service. It keeps one hold for each request id, as its contract says.
#[derive(Default)]
struct Tracker {
    /// Paid keys on which no limit applies: while it holds nothing for `request_id`, it allows
    /// the run on one without placing a hold.
    holdless: BTreeSet<String>,
    holds: Mutex<BTreeMap<String, String>>,
    log: Mutex<Vec<String>>,
}

impl Tracker {
    fn hold(&self, request_id: &str) -> String {
        let mut holds = self.holds.lock().unwrap();
        let next = format!("example-hold-{}", holds.len() + 1);
        holds.entry(request_id.into()).or_insert(next).clone()
    }

    fn note(&self, method: &str, params: impl serde::Serialize, reply: impl serde::Serialize) {
        let request = json!({"method": method, "params": params}).to_string();
        let reply = json!({"result": reply}).to_string();
        self.log.lock().unwrap().push(exchange(&request, &reply));
    }

    /// Every exchange of this scenario's run: this tracker serves no other run, and an
    /// `allow` without a hold names no `hold_id`.
    fn about(&self, _: &str) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
}

fn is_of(admission_id: &str, run: &str) -> bool {
    broca_records::admission_id::is_of_run(admission_id, run)
}

#[async_trait::async_trait]
impl BudgetOwner for Tracker {
    fn needs_check(&self, _: &broca_core::AuthSelection) -> bool {
        true
    }
    fn bound(&self) -> Duration {
        Duration::from_secs(30)
    }
    fn rates(&self, _: &str, _: &str) -> Option<broca_provider::spec::CostSchedule> {
        Some(broca_provider::spec::CostSchedule {
            input: Some(1.0),
            output: Some(2.0),
            ..Default::default()
        })
    }
    async fn verdict(
        &self,
        _: &broca_protocol::BindIdentity,
        _: Option<&broca_protocol::SessionScope>,
        request: VerdictRequest,
        _: Question,
        _: tokio::time::Instant,
    ) -> BudgetReply {
        let hold = match &request.hold_id {
            Some(hold) => hold.clone(),
            None => {
                let existing = self.holds.lock().unwrap().get(&request.request_id).cloned();
                if let Some(hold) = existing {
                    hold
                } else if request
                    .credential_id
                    .as_deref()
                    .is_some_and(|id| self.holdless.contains(id))
                {
                    let verdict = Verdict::allow();
                    self.note("budget.verdict", request, &verdict);
                    return BudgetReply::answer(verdict);
                } else {
                    self.hold(&request.request_id)
                }
            }
        };
        let verdict = Verdict::allow_with_hold(hold, now() + HOUR_MS);
        self.note("budget.verdict", request, &verdict);
        BudgetReply::answer(verdict)
    }
    async fn release(&self, release: broca_session_loop::spend_limit::HoldRelease<'_>) -> bool {
        let hold_id = release.hold_id.to_owned();
        let reply = ReleaseReply::new(true);
        self.note("budget.release", ReleaseRequest::new(hold_id), reply);
        true
    }
}

/// Routing, with the answers that its contract names. On a paid key it asks the spending service
/// for the run's hold under the admission id first, unless this run gets none at admission.
struct Desk {
    tracker: Arc<Tracker>,
    /// The key that every admission gets.
    account: &'static str,
    /// The key that a `continue` offer moves the run to.
    moves_to: &'static str,
    /// Whether an admission's reply names a hold. `moved` has none, because the spending service
    /// gave routing no hold at the admission, so the first hold is placed at the move.
    hold_at_admission: bool,
    granted: Mutex<BTreeMap<String, (Value, Value)>>,
    released: Mutex<BTreeSet<String>>,
    log: Mutex<Vec<(String, String)>>,
    /// A conflict it answered, until it has heard the end of that admission.
    conflict: Mutex<Option<String>>,
    heard: tokio::sync::Notify,
    /// The next answer never arrives.
    loses_an_answer: std::sync::atomic::AtomicBool,
}

impl Desk {
    fn new(
        tracker: &Arc<Tracker>,
        account: &'static str,
        moves_to: &'static str,
        hold_at_admission: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            tracker: tracker.clone(),
            account,
            moves_to,
            hold_at_admission,
            granted: Mutex::default(),
            released: Mutex::default(),
            log: Mutex::default(),
            conflict: Mutex::default(),
            heard: Default::default(),
            loses_an_answer: Default::default(),
        })
    }

    /// Model Runner asks again without waiting for the report. This keeps the two apart, so that
    /// every recording has them in the same order.
    async fn hear_the_end_first(&self) {
        while self.conflict.lock().unwrap().is_some() {
            self.heard.notified().await;
        }
    }

    fn answer(&self, params: &Value) -> Result<Value, Value> {
        let id = params["admission_id"].as_str().unwrap();
        if params["mode"] == "continue" {
            assert_ne!(self.moves_to, self.account);
            let offer = json!({"kind": "offer", "credential_id": self.moves_to,
                "account": self.moves_to, "decision_id": "example-decision-moved",
                "valid_until_ms": now() + HOUR_MS});
            self.tracker.hold(id);
            serde_json::from_value::<ContinueAnswer>(offer.clone()).unwrap();
            return Ok(offer);
        }
        let mut granted = self.granted.lock().unwrap();
        if let Some((request, answer)) = granted.get(id) {
            if same_admission(request, params) {
                return Ok(answer.clone());
            }
            *self.conflict.lock().unwrap() = Some(id.into());
            return Err(json!({"code": "admission_conflict", "detail": {}}));
        }
        let decision = format!("example-decision-{}", granted.len() + 1);
        let mut answer = json!({
            "admission": {"id": id, "state": "admitted"},
            "account": {"provider": params["provider"], "account_id": self.account,
                "credential_id": self.account, "method": "apikey"},
            "pin": {"id": format!("example-pin-{}", granted.len() + 1), "generation": 1,
                "affinity_expires_at_ms": now() + HOUR_MS,
                "admission_valid_until_ms": now() + HOUR_MS,
                "lease_valid_until_ms": now() + HOUR_MS, "mode": "admit"},
            "reason": {"code": "headroom", "decision_id": decision,
                "policy_version": "example-policy", "quota_age_band": "fresh"},
        });
        if self.hold_at_admission {
            answer["budget_hold"] =
                json!({"hold_id": self.tracker.hold(id), "expires_at_ms": now() + HOUR_MS});
        }
        if let Some(tier) = params.get("service_tier").filter(|tier| !tier.is_null()) {
            answer["service_tier_chosen"] = tier.clone();
        }
        serde_json::from_value::<AccountForAnswer>(answer.clone()).unwrap();
        granted.insert(id.into(), (params.clone(), answer.clone()));
        Ok(answer)
    }

    fn log_of(&self, run: &str) -> Vec<String> {
        let log = self.log.lock().unwrap();
        let of_run = log.iter().filter(|(id, _)| is_of(id, run));
        of_run.map(|(_, line)| line.clone()).collect()
    }

    /// The second admission's id, as routing first saw it.
    fn second(&self) -> String {
        let granted = self.granted.lock().unwrap();
        let mut second = granted.keys().filter(|id| *id != RUN && is_of(id, RUN));
        let id = second.next().expect("a second admission").clone();
        assert_eq!(second.next(), None);
        id
    }

    /// Waits for the first admission's release and the started run's end.
    async fn heard_both_ends(&self) {
        broca_test_support::wait_until("both admissions are reported as ended", || async {
            let log = self.log_of(RUN);
            let finished = log.iter().filter(|line| line.contains("\"run_finished\""));
            let released = log.iter().any(|line| line.contains(ROUTE_ACCOUNT_RELEASE));
            (released && finished.count() == 1)
                .then_some(())
                .ok_or(format!("{log:#?}"))
        })
        .await;
    }
}

#[async_trait::async_trait]
impl RoutingTransport for Desk {
    async fn capability(&self, _: &str) -> CapabilitySupport {
        CapabilitySupport::Declared
    }

    async fn service_tier_supported(&self) -> Result<bool, String> {
        Ok(true)
    }

    async fn request(&self, body: Vec<u8>) -> RoutingReply {
        let text = String::from_utf8(body).unwrap();
        let request: Value = serde_json::from_str(&text).unwrap();
        let params = &request["params"];
        let id = params["admission_id"].as_str().unwrap().to_owned();
        let answer = match request["method"].as_str().unwrap() {
            "route.account_for" => {
                self.hear_the_end_first().await;
                self.answer(params).map(|answer| json!({"result": answer}))
            }
            "route.account_observe" => Ok(json!({"result": {}})),
            ROUTE_ACCOUNT_RELEASE => {
                let mut answer = AccountReleaseAnswer::new(&id);
                if self.granted.lock().unwrap().contains_key(&id) {
                    answer = if self.released.lock().unwrap().insert(id.clone()) {
                        answer.with_state("released").with_lease_ended()
                    } else {
                        answer.with_state("released")
                    };
                }
                Ok(json!({"result": answer}))
            }
            other => panic!("{other}"),
        };
        let reply = answer.clone().unwrap_or_else(|refusal| refusal);
        let line = exchange(&text, &reply.to_string());
        self.log.lock().unwrap().push((id.clone(), line));
        if request["method"] == ROUTE_ACCOUNT_RELEASE {
            self.conflict.lock().unwrap().take_if(|known| *known == id);
            self.heard.notify_one();
        }
        if self.loses_an_answer.swap(false, Ordering::SeqCst) {
            return std::future::pending().await;
        }
        let bytes = |value: Value| serde_json::to_vec(&value).unwrap();
        Ok(answer.map(bytes).map_err(bytes))
    }
}

/// The export of [`Computer`]'s runs, whose fact ids don't depend on when it was made.
fn usage_export(computer: &mut Computer) {
    let path = computer.root.join("run-index.db");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(&format!(
        "CREATE TABLE export_meta (
             id                 INTEGER PRIMARY KEY CHECK (id = 1),
             source_epoch       INTEGER NOT NULL DEFAULT 1,
             source_instance_id TEXT NOT NULL,
             high_water         INTEGER NOT NULL DEFAULT 0
         );
         INSERT INTO export_meta VALUES (1, 1, '{SOURCE_INSTANCE}', 0);"
    ))
    .unwrap();
    let export = broca_store::SqliteStore::open(&path).unwrap();
    computer.spending = Some(Arc::new(export));
}

/// The run's facts as the export stores them: its segments, then its attempts.
async fn facts(computer: &Computer) -> Vec<String> {
    let db = rusqlite::Connection::open(computer.root.join("run-index.db")).unwrap();
    broca_test_support::wait_until("the run is billed", || async {
        let mut rows = db
            .prepare("SELECT segment_json FROM export_facts WHERE run_id = ?1")
            .unwrap();
        let rows = rows
            .query_map([RUN], |row| row.get::<_, String>(0))
            .unwrap();
        let mut facts: Vec<String> = rows.collect::<Result<_, _>>().unwrap();
        facts.sort_by_key(|fact| {
            let fact: Value = serde_json::from_str(fact).unwrap();
            let at = |name: &str| fact[name].as_u64().unwrap_or_default();
            (
                at("step_id"),
                at("segment_ordinal"),
                at("attempt"),
                at("recorded_at_ms"),
            )
        });
        // The segments are written with the run's end, after its attempts.
        let first: Value = serde_json::from_str(facts.first().ok_or("no facts")?).unwrap();
        if first.get("kind").is_none() {
            Ok(facts)
        } else {
            Err(format!("{facts:#?}"))
        }
    })
    .await
}

/// The recorded text with what differs from one recording to the next made the same.
struct Fixed {
    replace: Vec<(String, String)>,
}

impl Fixed {
    /// Finds those ids in what routing heard and in the run's facts.
    fn new(second: &str, routing: &[String], facts: &[String]) -> Self {
        let mut replace = vec![(second.to_owned(), SECOND.to_owned())];
        // A report about a record names the stored session and the record's number.
        for line in routing {
            let line: Value = serde_json::from_str(line).unwrap();
            let event = line["request"]["params"]["event_id"].as_str();
            let stored_in = event.and_then(|event| event.split_once(':'));
            if let Some((session, _)) = stored_in.filter(|(id, _)| *id != RUN) {
                replace.push((session.to_owned(), "example-session".into()));
            }
        }
        let facts = facts.iter().map(|fact| serde_json::from_str(fact).unwrap());
        for (nth, fact) in facts.enumerate() {
            let fact: Value = fact;
            if let Some(id) = fact["attempt_id"].as_str() {
                replace.push((id.to_owned(), format!("example-attempt-{nth}")));
            }
            let reply = fact["reply_mid"].as_str().and_then(|id| id.split_once('.'));
            if let Some((stored_in, _)) = reply {
                replace.push((stored_in.to_owned(), "example-entry".into()));
            }
        }
        Self { replace }
    }

    fn text(&self, lines: &[String]) -> String {
        let mut text = lines.join("\n") + "\n";
        for (from, to) in &self.replace {
            text = text.replace(from, to);
        }
        // Every time is a number of 13 digits.
        let mut fixed = String::new();
        let mut rest = text.as_str();
        while let Some(at) = rest.find(|c: char| c.is_ascii_alphanumeric()) {
            let word = &rest[at..];
            let end = word.find(|c: char| !c.is_ascii_alphanumeric());
            let (word, after) = word.split_at(end.unwrap_or(word.len()));
            fixed.push_str(&rest[..at]);
            let is_time = word.len() == 13 && word.bytes().all(|byte| byte.is_ascii_digit());
            fixed.push_str(if is_time { "1800000000000" } else { word });
            rest = after;
        }
        fixed + rest
    }
}

fn folder() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join(SET)
}

fn updating() -> bool {
    std::env::var_os("BROCA_UPDATE_GOLDEN").is_some()
}

/// Writes one file of the set, or checks that Model Runner still writes the same.
fn capture(name: &str, text: &str) {
    let path = folder().join(name);
    if updating() {
        std::fs::write(path, text).unwrap();
    } else {
        assert_eq!(text, std::fs::read_to_string(path).unwrap(), "{name}");
    }
}

/// Saves one scenario, whose spending exchanges are `spending`.
async fn save(name: &str, desk: &Desk, spending: &[String], computer: &Computer) {
    desk.heard_both_ends().await;
    let facts = facts(computer).await;
    let routing = desk.log_of(RUN);
    let fixed = Fixed::new(&desk.second(), &routing, &facts);
    let facts = fixed.text(&facts);
    for fact in facts.lines() {
        let fact: Value = serde_json::from_str(fact).unwrap();
        assert_eq!(fact["run_id"], RUN);
        assert_eq!(fact["admission_id"], SECOND, "{fact}");
    }
    capture(&format!("{name}.routing.jsonl"), &fixed.text(&routing));
    capture(&format!("{name}.spending.jsonl"), &fixed.text(spending));
    capture(&format!("{name}.usage.jsonl"), &facts);
}

/// What each exchange with the spending service was about: the id that a question went out under,
/// or the hold that was given back.
fn subjects(spending: &[String], second: &str) -> Vec<String> {
    let subject = |line: &String| {
        let line: Value = serde_json::from_str(line).unwrap();
        let params = &line["request"]["params"];
        let subject = params.get("request_id").unwrap_or(&params["hold_id"]);
        subject.as_str().unwrap().replace(second, SECOND)
    };
    spending.iter().map(subject).collect()
}

async fn started_with(
    computer: &Computer,
    model: &Model,
    record: CatalogTrust,
    desk: &Arc<Desk>,
) -> Arc<Broca> {
    let lists = Lists::new();
    let source = Source(lists.clone());
    let routing = RoutingClient::new(desk.clone(), Default::default());
    let tracker = desk.tracker.clone();
    let broca = computer.start_with(&model.url, record, |executor, trust| {
        assert!(lists.trust.set(trust.clone()).is_ok());
        executor
            .with_send_list(SendList::new(trust.reader.clone(), source))
            .with_routing(Arc::new(routing))
            .with_spend_budget(tracker)
    });
    Arc::new(broca.await)
}

/// Sends the run's message on `provider`. While the vault reads the key that routing chose, `next`
/// becomes the model list, so the admission is given back and routing is asked anew.
async fn sent_while_the_list_changes(
    broca: &Arc<Broca>,
    computer: &Computer,
    provider: &'static str,
    next: Arc<CatalogCache>,
) {
    let (at_the_vault, release) = computer.vault.hold_next_scoped_read();
    let sending = broca.clone();
    let send = tokio::spawn(async move {
        let paid_by = (provider, Some("apikey"));
        ask_model(&sending, None, RUN, "hello", QUEUE, paid_by).await
    });
    at_the_vault.await.unwrap();
    broca_catalog::install_global_catalog_cache(next);
    turn(&broca.trust, Some(verified(B)));
    release.send(()).unwrap();
    let sent = send.await.unwrap();
    assert!(is_active(&sent, RUN), "{sent:?}");
}

/// A run on a paid key is admitted twice, answers one step, and goes on after a restart.
async fn record_asked_again() {
    let _list = install_catalog(list(Some(A), 1111));
    let mut computer = Computer::new("recorded-asked-again").await;
    computer.sign_ins = listed_credentials([("apikey:deepseek:paid", "apikey:example-paid")]);
    usage_export(&mut computer);
    let mut model = Model::start().await;
    let tracker = Arc::<Tracker>::default();
    let desk = Desk::new(&tracker, "apikey:example-paid", "apikey:example-paid", true);
    let broca = started_with(&computer, &model, verified(A), &desk).await;
    sent_while_the_list_changes(&broca, &computer, "deepseek", list(Some(B), 2222)).await;
    model.next().await.calling_a_tool().await.finish().await;
    let cut = model.next().await;
    stop(broca).await;
    drop(cut);

    let broca = started_with(&computer, &model, verified(B), &desk).await;
    broca.registry.actor_for(&session()).await.unwrap();
    model.next().await.answering().await.finish().await;
    assert_eq!(broca.ended(RUN).await["state"], "completed");
    let own_hold = tracker.hold(&desk.second());
    broca_test_support::wait_until("the run's hold is given back", || async {
        let asked = subjects(&tracker.about(RUN), &desk.second());
        (asked.last() == Some(&own_hold))
            .then_some(())
            .ok_or(format!("{asked:?}"))
    })
    .await;
    let spending = tracker.about(RUN);
    assert_eq!(
        subjects(&spending, &desk.second()),
        [
            "example-hold-1",
            "example-run:step-1",
            "example-run:step-2",
            SECOND,
            "example-run:step-2",
            "example-hold-2",
        ]
    );
    save("asked-again", &desk, &spending, &computer).await;
    stop(broca).await;
}

/// A key's usage window limit, reported as an Anthropic 429 that classifies as an account limit
/// with a five-hour window, so broca asks routing to continue on another key.
async fn refuse_at_a_limit(mut request: Request) {
    let body = r#"{"type":"error","error":{"type":"rate_limit_error","message":"limit reached"}}"#;
    let answer = format!(
        "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\n\
         anthropic-ratelimit-unified-status: rejected\r\n\
         anthropic-ratelimit-unified-representative-claim: five_hour\r\n\
         anthropic-ratelimit-unified-reset: 4102444800\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    request.stream.write_all(answer.as_bytes()).await.unwrap();
    request.stream.shutdown().await.unwrap();
}

/// A run that was admitted twice starts on paid key A, on which no limit applies, so it has no
/// hold. A's own key limit is reached (a rate or usage limit upstream of the spending limit), and
/// routing moves the run to paid key B, on which a spending limit applies, and places the first
/// hold there under the admission id the run started with. Broca asks nothing more for the moved
/// step; on step 2 it finds routing's hold by that admission id and extends it.
async fn record_moved() {
    const PAID_A: &str = "apikey:example-paid-a";
    const PAID_B: &str = "apikey:example-paid-b";
    let messages = |id, output| list_of(Some(id), "anthropic", "@ai-sdk/anthropic", output);
    let _list = install_catalog(messages(A, 1111));
    let mut computer = Computer::new("recorded-moved").await;
    computer.sign_ins = listed_credentials([
        ("apikey:anthropic:a", PAID_A),
        ("apikey:anthropic:b", PAID_B),
    ]);
    // A run can move only when the vault names the account of its key.
    for key in [PAID_A, PAID_B] {
        let reply = json!({"result": {"payload": stand_in_token(1).into_bytes(),
            "record_version": 1, "credential_id": key, "account_id": key,
            "hosts": ["127.0.0.1"]}});
        let mut vault = computer.vault.record.lock().unwrap();
        vault.credential_replies.insert(key.into(), [reply].into());
    }
    usage_export(&mut computer);
    let mut model = Model::start().await;
    let tracker = Arc::new(Tracker {
        holdless: [PAID_A.to_owned()].into(),
        ..Default::default()
    });
    let desk = Desk::new(&tracker, PAID_A, PAID_B, false);
    let broca = started_with(&computer, &model, verified(A), &desk).await;
    sent_while_the_list_changes(&broca, &computer, "anthropic", messages(B, 2222)).await;
    refuse_at_a_limit(model.next().await).await;
    // Step 1 on paid key B calls a tool the run doesn't have, so broca answers it at once and
    // goes on to step 2 on key B.
    super::super::routing::calls_a_tool(model.next().await).await;
    let answer = sites::success("/messages");
    model.next().await.open(answer).await.finish().await;
    assert_eq!(broca.ended(RUN).await["state"], "completed");
    let spending = up_to_the_last_question(&tracker);
    assert_eq!(
        subjects(&spending, &desk.second()),
        [SECOND, SECOND, "example-run:step-2"],
        "{spending:#?}"
    );
    save("moved", &desk, &spending, &computer).await;
    stop(broca).await;
}

/// Routing's first answer gets lost, so the send is refused for the moment. The runner restarts,
/// losing the fresh id it would have used. A member that routing compares changes before the
/// same send comes again: its service level, which was omitted first
/// and is `standard` now. Routing refuses that id `admission_conflict`, not a second grant. A
/// changed `candidates` or `view_digest` alone would get the first grant again.
async fn record_conflict() {
    let _list = install_catalog(list(Some(A), 1111));
    let mut computer = Computer::new("recorded-conflict").await;
    usage_export(&mut computer);
    let mut model = Model::start().await;
    let tracker = Arc::<Tracker>::default();
    let desk = Desk::new(&tracker, "apikey:deepseek", "apikey:deepseek", true);
    let broca = started_with(&computer, &model, verified(A), &desk).await;
    desk.loses_an_answer.store(true, Ordering::SeqCst);
    let lost = refused(ask(&broca, RUN, "hello", QUEUE).await);
    assert_eq!(lost["code"], "account_selection_refused", "{lost}");
    broca_test_support::wait_until("both releases of the unanswered question", || async {
        let log = desk.log_of(RUN);
        (log.iter()
            .filter(|line| line.contains(ROUTE_ACCOUNT_RELEASE))
            .count()
            == 2)
            .then_some(())
            .ok_or(format!("{log:#?}"))
    })
    .await;
    stop(broca).await;
    let broca = started_with(&computer, &model, verified(A), &desk).await;
    let sent = ask_for(&broca, RUN, at_level("hello", Some("standard")), QUEUE).await;
    assert!(is_active(&sent, RUN), "{sent:?}");
    model.next().await.answering().await.finish().await;
    assert_eq!(broca.ended(RUN).await["state"], "completed");
    let spending = up_to_the_last_question(&tracker);
    assert_eq!(
        subjects(&spending, &desk.second()),
        ["example-run:step-1"],
        "{spending:#?}"
    );
    save("conflict", &desk, &spending, &computer).await;
    stop(broca).await;
}

/// What a run's end gives back is recorded once, in `asked-again`.
fn up_to_the_last_question(tracker: &Tracker) -> Vec<String> {
    let mut spending = tracker.about(RUN);
    let last = spending
        .iter()
        .rposition(|line| line.contains("\"budget.verdict\""));
    spending.truncate(last.map_or(0, |last| last + 1));
    spending
}

#[tokio::test]
async fn second_admission_samples() {
    if !run_catalog_drift_child(
        "model_list_id::requests::endings::sends::final_check::recorded::second_admission_samples",
    ) {
        return;
    }
    record_asked_again().await;
    record_moved().await;
    record_conflict().await;

    let mut names: Vec<_> = std::fs::read_dir(folder())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name != "SHA256SUMS")
        .collect();
    names.sort();
    assert_eq!(names.len(), 10, "nine files and the README: {names:?}");
    let sum = |name: &String| {
        let bytes = std::fs::read(folder().join(name)).unwrap();
        format!("{:x}  {name}\n", Sha256::digest(bytes))
    };
    capture("SHA256SUMS", &names.iter().map(sum).collect::<String>());
}
