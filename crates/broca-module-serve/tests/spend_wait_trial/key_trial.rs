use std::path::Path;
use std::sync::Arc;

use broca_test_support::{wait_until, EVENT_HANG_GUARD};
use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Value};

use super::model::{Reply, MODEL, TOOL};
use super::programs::Programs;
use super::rig::{Rig, RUNNER, TRACKER};
use super::{Chat, Sandbox};

pub(super) const ROUTING: &str = "striatum";
pub(super) const KEYS: [&str; 3] = ["trial-key-1", "trial-key-2", "trial-key-3"];

fn credential(key: &str) -> String {
    format!("apikey:openai:{key}")
}

pub(super) struct KeyVault {
    keys: &'static [&'static str],
}

impl KeyVault {
    fn new(count: usize) -> Self {
        Self {
            keys: &KEYS[..count],
        }
    }

    pub(super) async fn watch(
        &self,
        context: subc_client_rs::RequestCtx,
    ) -> subc_client_rs::HandlerOutcome {
        let notice = json!({"kind":"changed","epoch":"00000000000000000000000000000000",
            "seq":1,"view":"ZSnKeFO9otC4nyI/vOOzIzXIH7iQVF/J9gW8YRvrTjU=",
            "keys":"gWYprQh+NPmmtg2ZrKBrOv9X/F9BYAiK+6rtaHR2xxA="});
        if context
            .emit(serde_json::to_vec(&notice).unwrap())
            .await
            .is_ok()
        {
            context.cancelled().await;
        }
        subc_client_rs::HandlerOutcome::Streamed
    }

    pub(super) fn reply(&self, request: &Value) -> Value {
        match request["method"].as_str() {
            Some("credential.list_scoped") => {
                let credentials: Vec<_> = self
                    .keys
                    .iter()
                    .map(|key| {
                        json!({
                            "id":credential(key),"type":"apikey","categories":["llm-provider"],
                            "serves":["openai"],"provider_ids":["openai"],"auth_method":"apikey",
                            "state":"active","record_version":1,"operations":["get","read"],
                            "charge_basis":"metered_api","charge_basis_source":"override"
                        })
                    })
                    .collect();
                json!({"result":{"credentials":credentials,"grants":1,"grant_tuples":[],
                    "view":format!("key-trial-{}",self.keys.len())}})
            }
            Some("credential.get_scoped") => self
                .keys
                .iter()
                .find_map(|key| {
                    let id = credential(key);
                    (request["params"]["credential_id"] == id).then(|| {
                        json!({"result":{
                            "payload":key.as_bytes(),"expires_at_ms":null,"record_version":1,
                            "credential_id":id,"hosts":["127.0.0.1"]
                        }})
                    })
                })
                .unwrap_or_else(
                    || json!({"error":{"code":"not_found","message":"not a trial key"}}),
                ),
            _ => json!({"error":{"code":"unknown_method","message":"not a trial vault operation"}}),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    NextKey,
    ThirdKey,
    AllLimited,
    Wider,
    Cut(Cut),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Cut {
    Routing,
    Refrozen,
    Started,
    Dispatch,
}

pub(super) struct KeyTrial {
    case: Case,
    pub vault: Arc<KeyVault>,
}

impl KeyTrial {
    fn new(case: Case) -> Self {
        // Routing limits the search to candidates from the original question.
        let count = if matches!(case, Case::NextKey | Case::Cut(_)) {
            2
        } else {
            3
        };
        Self {
            case,
            vault: Arc::new(KeyVault::new(count)),
        }
    }

    pub(super) fn limits(&self) -> Value {
        let mut sign_in = serde_json::Map::new();
        // The first quote fits under one cent, but the provider reports just over one cent.
        sign_in.insert(
            credential(KEYS[0]),
            json!({"day_usd":if self.case == Case::Wider { 1.0 } else { 0.01 }}),
        );
        sign_in.insert(credential(KEYS[1]), json!({"day_usd":if matches!(self.case, Case::ThirdKey | Case::AllLimited) { 0.0 } else { 1.0 }}));
        sign_in.insert(
            credential(KEYS[2]),
            json!({"day_usd":if self.case == Case::AllLimited { 0.0 } else { 1.0 }}),
        );
        let mut limits = json!({"sign_in":sign_in,"time_zone":"UTC","at_limit":"refuse"});
        if self.case == Case::Wider {
            limits["overall"] = json!({"day_usd":0.01});
        }
        limits
    }

    pub(super) fn routing_settings(&self) -> Value {
        let order: Vec<_> = self.vault.keys.iter().map(|key| credential(key)).collect();
        json!({"runners":[{"module":RUNNER,"via_vault":true}],"consumers":{"core":{}},
            "accounts":{"strategy":"ordered","order": order,"ordered":"main-first"}})
    }

    pub(super) fn cut_env(&self) -> Option<&'static str> {
        match self.case {
            Case::Cut(Cut::Routing) => Some("BROCA_TEST_HOOKS_KEY_SEARCH_ROUTING_CUT_V1"),
            Case::Cut(Cut::Refrozen) => Some("BROCA_TEST_HOOKS_KEY_SEARCH_REFROZEN_CUT_V1"),
            Case::Cut(Cut::Started) => Some("BROCA_TEST_HOOKS_KEY_SEARCH_STARTED_CUT_V1"),
            Case::Cut(Cut::Dispatch) => Some("BROCA_TEST_HOOKS_KEY_SEARCH_DISPATCH_CUT_V1"),
            _ => None,
        }
    }

    pub(super) fn observes_start_replay(&self) -> bool {
        self.case == Case::Cut(Cut::Started)
    }

    pub(super) async fn ready(&self, rig: &Rig) {
        wait_until("real Routing reaches vault and catalog", || async {
            let health = rig.health(ROUTING).await?;
            let metrics = &health["metrics"];
            if metrics["serving"] == true
                && metrics["pricingReady"] == true
                && metrics["brocaReachability"]["activeCredentials"] == self.vault.keys.len()
            {
                Ok(())
            } else {
                Err(health.to_string())
            }
        })
        .await;
        wait_until("real Tracker declares strict placement", || async {
            if rig
                .has_running_capability(TRACKER, "budget-strict-placement/v1")
                .await?
            {
                Ok(())
            } else {
                Err("no running Tracker with budget-strict-placement/v1".to_owned())
            }
        })
        .await;
    }
}

#[derive(Debug)]
struct Admission {
    id: String,
    credential: Option<String>,
    state: Option<String>,
    body: Value,
    answer: Value,
}

fn admissions(root: &Path) -> rusqlite::Result<Vec<Admission>> {
    let db = Connection::open_with_flags(
        root.join("data/cortexkit/striatum/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let mut statement = db.prepare(
        "SELECT a.admission_id, a.credential_id, a.state,
                coalesce(r.body_json, a.request_fingerprint), coalesce(r.answer_json, a.reply_json)
         FROM account_admission a LEFT JOIN routing_v1_admission r
         ON r.admission_id = a.admission_id
         ORDER BY a.committed_at, a.rowid",
    )?;
    let rows = statement.query_map([], |row| {
        let body: String = row.get(3)?;
        let answer: String = row.get(4)?;
        Ok(Admission {
            id: row.get(0)?,
            credential: row.get(1)?,
            state: row.get(2)?,
            body: serde_json::from_str(&body).unwrap_or(Value::String(body)),
            answer: serde_json::from_str(&answer).unwrap(),
        })
    })?;
    rows.collect()
}

fn owner_searches(root: &Path) -> rusqlite::Result<Vec<Value>> {
    let db = Connection::open_with_flags(
        root.join("data/cortexkit/striatum/store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    let mut statement = db.prepare(
        "SELECT admission_id, body_json FROM spending_key_search ORDER BY touched_at_ms, rowid",
    )?;
    let rows = statement.query_map([], |row| {
        let body: String = row.get(1)?;
        Ok(json!({"admission_id":row.get::<_, String>(0)?, "entry":serde_json::from_str::<Value>(&body).unwrap()}))
    })?;
    rows.collect()
}

fn routing_exchanges(root: &Path) -> Result<Vec<Value>, String> {
    let wire = std::fs::read_to_string(root.join("key-trial-routing-wire"))
        .map_err(|error| error.to_string())?
        .replace(r#"\""#, "\"");
    let mut exchanges = Vec::new();
    for line in wire.lines().filter(|line| wire_socket(line)) {
        for (start, _) in line.match_indices('{') {
            let Some(Ok(message)) = serde_json::Deserializer::from_str(&line[start..])
                .into_iter::<Value>()
                .next()
            else {
                continue;
            };
            if message["method"] == "route.account_for"
                || message["method"] == "routing/v1"
                || message["admission"].is_object()
                || message["result"]["admission"].is_object()
                || [&message["error"]["code"], &message["code"]]
                    .into_iter()
                    .any(|code| {
                        matches!(
                            code.as_str(),
                            Some("no_other_key" | "auth_required" | "spend_check_unavailable")
                        )
                    })
            {
                exchanges.push(message);
                break;
            }
        }
    }
    Ok(exchanges)
}

fn search_bodies_on_wire(root: &Path) -> Vec<String> {
    #[derive(serde::Deserialize)]
    struct Request<'a> {
        method: &'a str,
        #[serde(borrow)]
        params: &'a serde_json::value::RawValue,
    }
    let wire = std::fs::read_to_string(root.join("key-trial-routing-wire"))
        .unwrap()
        .replace(r#"\""#, "\"");
    wire.lines()
        .filter(|line| wire_socket(line))
        .filter_map(|line| {
            let request = line.match_indices('{').find_map(|(start, _)| {
                serde_json::Deserializer::from_str(&line[start..])
                    .into_iter::<Request<'_>>()
                    .next()?
                    .ok()
            })?;
            let body = request.params.get();
            (request.method == "route.account_for" && body.contains(r#""other_key""#))
                .then(|| body.to_owned())
        })
        .collect()
}

#[derive(Debug)]
struct Billing {
    // Admission ID, credential, whether the reservation was closed, number of measured bills.
    holds: Vec<(String, Option<String>, bool, i64)>,
    cards: i64,
}

fn billing(ledger: &Path) -> rusqlite::Result<Billing> {
    let db = Connection::open_with_flags(ledger, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let mut statement = db.prepare(
        "SELECT h.request_id, h.credential_id, h.released_at_ms IS NOT NULL,
         (SELECT count(*) FROM budget_event_link e WHERE e.request_id = h.request_id
          AND EXISTS (SELECT 1 FROM measurement m WHERE m.event_key = e.event_id
                      AND m.quantity_units > 0))
         FROM budget_hold h ORDER BY h.placed_at_ms, h.rowid",
    )?;
    let holds = statement
        .query_map([], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let cards = db.query_row("SELECT count(*) FROM budget_card", [], |row| row.get(0))?;
    Ok(Billing { holds, cards })
}

macro_rules! key_trial {
    ($name:ident, $root:literal, $case:expr, $next:expr) => {
        #[tokio::test]
        #[ignore = "requires the public Linux x64 daemon, Routing and Tracker packages"]
        async fn $name() {
            exercise($root, $case, $next).await;
        }
    };
}

key_trial!(
    real_key_trial_next_key,
    "ks-a",
    Case::NextKey,
    Some(KEYS[1])
);
key_trial!(
    real_key_trial_third_key,
    "ks-b",
    Case::ThirdKey,
    Some(KEYS[2])
);
key_trial!(real_key_trial_all_limited, "ks-c", Case::AllLimited, None);
key_trial!(real_key_trial_wider_limit, "ks-d", Case::Wider, None);
key_trial!(
    real_key_trial_cut_at_routing,
    "ks-er",
    Case::Cut(Cut::Routing),
    Some(KEYS[1])
);
key_trial!(
    real_key_trial_cut_after_refreeze,
    "ks-ek",
    Case::Cut(Cut::Refrozen),
    Some(KEYS[1])
);
key_trial!(
    real_key_trial_cut_after_started,
    "ks-es",
    Case::Cut(Cut::Started),
    Some(KEYS[1])
);
key_trial!(
    real_key_trial_cut_after_dispatch_boundary,
    "ks-ed",
    Case::Cut(Cut::Dispatch),
    Some(KEYS[1])
);

async fn exercise(name: &str, case: Case, next: Option<&str>) {
    let sandbox = Sandbox::new(name);
    let programs = Programs::stage_key_trial(&sandbox.0);
    let trial = KeyTrial::new(case);
    let rig = Rig::start_key_trial(sandbox.0.clone(), &programs, &trial).await;
    let chat = Chat::main(&rig);
    rig.model.script([Reply::LargeTool, Reply::Text]);
    let params = json!({"send_id":"key-trial","prompt":"Call the tool and report back.",
        "model":{"provider":"openai","model":MODEL},"auth":{"method":"apikey"},
        "on_spend_limit":"refuse","on_restart":"resume","tools":[{"name":TOOL,"description":"Wait in the tool.",
            "input_schema":{"type":"object"}}]});
    let (receipt, startup_pending) = send_after_routing_is_ready(&chat, &params).await;
    let (receipt, accepted_wait_ms) =
        follow_initial_receipt(&chat, &params["send_id"], receipt).await;
    let run = receipt["run_id"]
        .as_str()
        .unwrap_or_else(|| panic!("initial send: {receipt}"));
    tokio::time::timeout(EVENT_HANG_GUARD, rig.tool.arrived.notified())
        .await
        .unwrap_or_else(|_| {
            panic!(
                "first model step did not enter the tool: routing={:?}, billing={:?}, keys={:?}",
                admissions(&rig.root),
                billing(&rig.ledger),
                rig.model.credentials()
            )
        });
    assert_eq!(rig.model.credentials(), vec![Some(KEYS[0].to_owned())]);
    wait_until("first model usage arrives at Tracker", || async {
        if super::books::has_usage(&rig.ledger, run).map_err(|e| e.to_string())? {
            Ok(())
        } else {
            Err("first bill not recorded".to_owned())
        }
    })
    .await;
    rig.tool.release.notify_one();
    if let Case::Cut(cut) = case {
        crash_at(&rig, cut).await;
    }
    let status = wait_until("trial run finishes", || async {
        let status = chat.status(run).await?;
        if matches!(
            status["state"].as_str(),
            Some("completed" | "error" | "cancelled" | "interrupted")
        ) || (!matches!(case, Case::Cut(_)) && status["state"] == "paused")
        {
            Ok(status)
        } else {
            Err(status.to_string())
        }
    })
    .await;
    let sent = rig.model.credentials();
    let stored = super::stored_log::stored_records(&rig.state, &rig.identity).await;
    let questions: Vec<_> = stored
        .iter()
        .filter_map(|row| match row {
            super::Record::KeySearch(row) => row
                .question
                .as_ref()
                .map(|question| question.validated_key_search().unwrap().params_json()),
            _ => None,
        })
        .collect();
    let expected: Vec<_> = std::iter::once(KEYS[0])
        .chain(next)
        .map(|key| Some(key.to_owned()))
        .collect();
    let diagnostics = || {
        format!(
            "{case:?}: run={run}; status={status}; keys={sent:?}; Tracker={:?}; Routing={:?}; Routing search journal={:?}; exact questions={questions:?}; wire={:?}",
            billing(&rig.ledger),
            admissions(&rig.root), owner_searches(&rig.root), routing_exchanges(&rig.root)
        )
    };
    assert_eq!(sent, expected, "{}", diagnostics());
    assert_eq!(
        status["state"],
        if next.is_some() { "completed" } else { "error" },
        "{}",
        diagnostics()
    );
    let expected_bills =
        |key: &str| 1 + i64::from(case == Case::Cut(Cut::Dispatch) && key == KEYS[1]);
    let (budget, routes) = wait_until("real services settle reservations and usage", || async {
        let budget = billing(&rig.ledger).map_err(|e| e.to_string())?;
        let routes = admissions(&rig.root).map_err(|e| e.to_string())?;
        if budget.holds.iter().all(|hold| hold.2)
            && expected.iter().all(|key| {
                key.as_ref().is_some_and(|key| {
                    budget.holds.iter().any(|hold| {
                        hold.1.as_deref() == Some(credential(key).as_str())
                            && hold.3 == expected_bills(key)
                    })
                })
            })
            && routes
                .iter()
                .all(|row| matches!(row.state.as_deref(), None | Some("finished" | "released")))
        {
            Ok((budget, routes))
        } else {
            Err(diagnostics())
        }
    })
    .await;
    eprintln!("{case:?}: run={run}; routing_waits_before_admission={startup_pending}; accepted_wait_ms={accepted_wait_ms:?}; state={status}; keys={sent:?}; Tracker={budget:?}; Routing={routes:?}");
    if trial.observes_start_replay() {
        assert_replayed_start(&rig.root, &routes[1].id).await;
    }
    assert_eq!(budget.cards, 0);
    let expected_finished: Vec<_> = expected
        .iter()
        .flatten()
        .map(|key| credential(key))
        .collect();
    let finished: Vec<_> = routes
        .iter()
        .filter(|row| row.state.as_deref() == Some("finished"))
        .map(|row| {
            row.credential
                .clone()
                .expect("finished admission has a key")
        })
        .collect();
    assert_eq!(finished, expected_finished, "{routes:?}");
    assert_eq!(questions.len(), usize::from(case != Case::Wider));
    if case == Case::Cut(Cut::Routing) {
        let bodies = search_bodies_on_wire(&rig.root);
        assert_eq!(bodies.len(), 2, "{}", diagnostics());
        assert_eq!(bodies[0].as_bytes(), bodies[1].as_bytes());
        assert_eq!(
            serde_json::from_str::<Value>(&bodies[0]).unwrap(),
            questions[0]
        );
    }
    let stopped: Vec<_> = stored
        .iter()
        .filter_map(|row| match row {
            super::Record::Attempt(row) if row.stopped_after_start == Some(true) => Some(row),
            _ => None,
        })
        .collect();
    if case == Case::Cut(Cut::Dispatch) {
        assert_eq!(stopped.len(), 1);
        assert_eq!((stopped[0].step_id, stopped[0].attempt), (2, 0));
        assert_eq!(stopped[0].estimated, ["input_tokens"]);
    } else {
        assert!(
            stopped.is_empty(),
            "a step billed as sent before its dispatch: {stopped:?}"
        );
    }
    for hold in budget.holds {
        assert!(hold.2, "unclosed Tracker hold: {hold:?}");
        assert!(routes
            .iter()
            .any(|row| row.id == hold.0 && row.credential == hold.1));
        let count = expected
            .iter()
            .flatten()
            .find(|key| hold.1.as_deref() == Some(credential(key).as_str()))
            .map_or(0, |key| expected_bills(key));
        assert_eq!(hold.3, count, "unexpected bills for reservation: {hold:?}");
    }
    for row in routes {
        assert!(
            matches!(row.state.as_deref(), None | Some("finished" | "released")),
            "open admission: {row:?}"
        );
        assert!(
            row.answer.is_object() && !row.body.is_null(),
            "malformed Routing entry: {row:?}"
        );
    }
}

async fn send_after_routing_is_ready(chat: &Chat<'_>, params: &Value) -> (Value, usize) {
    // When admission must include a priced spending reservation, Routing needs its first
    // task-profile snapshot. Its health does not show that snapshot or whether its account
    // classes are ready. Retry only Routing's documented startup replies, with the same send.
    let pending = std::sync::atomic::AtomicUsize::new(0);
    let receipt = wait_until(
        "Routing can price and select the initial account",
        || async {
            match chat.call("session.send", params.clone()).await {
                Ok(receipt) => Ok(receipt),
                Err(error) => {
                    let retry = routing_startup_wait(&error).unwrap_or_else(|| {
                        for message in routing_exchanges(&chat.rig.root).unwrap_or_default() {
                            eprintln!("Routing's initial exchange: {message}");
                        }
                        panic!("initial send: {error}");
                    });
                    eprintln!("Routing startup wait ({} ms): {error}", retry.as_millis());
                    pending.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tokio::time::sleep(retry).await;
                    Err(error)
                }
            }
        },
    )
    .await;
    (receipt, pending.into_inner())
}

async fn follow_initial_receipt(
    chat: &Chat<'_>,
    send_id: &Value,
    receipt: Value,
) -> (Value, Option<u128>) {
    if receipt["state"] != "pending" {
        return (receipt, None);
    }
    assert_eq!(receipt["send_awaits"]["reason"], "spend_check", "{receipt}");
    let submission = receipt["submission_id"]
        .as_str()
        .expect("pending receipt names the send");
    let started = tokio::time::Instant::now();
    // Broca already owns this send. Follow its receipt while Broca reasks Routing, rather
    // than submitting the accepted message another time.
    let active = wait_until("the already-accepted initial send starts", || async {
        let current = chat
            .call("session.send_status", json!({"send_id":send_id}))
            .await
            .expect("read the existing send receipt");
        match current["state"].as_str() {
            Some("pending") => {
                assert_eq!(current["submission_id"], submission, "{current}");
                Err(current.to_string())
            }
            Some("active") if current["run_id"].is_string() => Ok(current),
            _ => panic!("the accepted spend-check receipt did not start: {current}"),
        }
    })
    .await;
    (active, Some(started.elapsed().as_millis()))
}

fn routing_startup_wait(error: &str) -> Option<std::time::Duration> {
    let response: Value = serde_json::from_str(error.strip_prefix("session.send: ")?).ok()?;
    let detail = &response["detail"];
    let owner = &detail["routing_detail"];
    if response["code"] != "account_selection_refused"
        || detail["routing_code"] != "account_selection_unavailable"
    {
        return None;
    }
    let retry_ms = owner["retry_after_ms"].as_u64()?;
    (owner["cause"] == "prices_pending" || retry_ms == 3_000)
        .then_some(std::time::Duration::from_millis(retry_ms))
}

async fn crash_at(rig: &Rig, cut: Cut) {
    wait_until("Runner stops at its armed boundary", || async {
        if rig.root.join("key-trial-cut").is_file() {
            Ok(())
        } else {
            Err(format!(
                "cut marker has not appeared: keys={:?}; Routing={:?}; Tracker={:?}; search journal={:?}; wire={:?}",
                rig.model.credentials(),
                admissions(&rig.root),
                billing(&rig.ledger), owner_searches(&rig.root), routing_exchanges(&rig.root)
            ))
        }
    })
    .await;
    assert_eq!(rig.model.credentials(), vec![Some(KEYS[0].to_owned())]);
    // The Routing marker follows enqueue. Wait for Routing to record the admission too, so the cut
    // cannot succeed by merely interrupting before the request left the process.
    let rows = wait_until("real Routing recorded the alternate request", || async {
        let rows = admissions(&rig.root).map_err(|e| e.to_string())?;
        if rows.len() == 2 && rows[1].credential.as_deref() == Some(credential(KEYS[1]).as_str()) {
            Ok(rows)
        } else {
            Err(format!(
                "{rows:?}; search journal={:?}; wire={:?}",
                owner_searches(&rig.root),
                routing_exchanges(&rig.root)
            ))
        }
    })
    .await;
    assert_eq!(
        rows[1].state.as_deref(),
        Some(if matches!(cut, Cut::Started | Cut::Dispatch) {
            "started"
        } else {
            "reserved"
        }),
        "{rows:?}"
    );
    let stored = super::stored_log::stored_records(&rig.state, &rig.identity).await;
    let refrozen = stored.iter().any(|row| matches!(row,
        super::Record::AuthRefrozen(row) if row.replaces.is_some() && row.auth_selection["account_decision"]["admission_id"] == rows[1].id));
    assert_eq!(refrozen, cut != Cut::Routing);
    let starts: Vec<_> = stored
        .iter()
        .filter_map(|row| match row {
            super::Record::StepStart(row) if row.step_id == 2 => Some(row),
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), if cut == Cut::Dispatch { 2 } else { 1 });
    if cut == Cut::Dispatch {
        assert_eq!(starts[0].mid, starts[1].mid);
        assert!(starts[1].mid.is_some());
    }
    eprintln!(
        "{cut:?} cut before attempt two: keys={:?}; Routing={rows:?}; Tracker={:?}",
        rig.model.credentials(),
        billing(&rig.ledger)
    );
    rig.crash_runner().await;
}

async fn assert_replayed_start(root: &Path, admission: &str) {
    let (observed, event) = wait_until("Routing returned the duplicate acknowledgement", || async {
        let db = Connection::open_with_flags(root.join("data/cortexkit/striatum/store.db"), OpenFlags::SQLITE_OPEN_READ_ONLY)
            .map_err(|e| e.to_string())?;
        let mut statement = db.prepare("SELECT observation_id, event_id FROM account_observation WHERE admission_id = ?1 AND kind = 'admission_started'")
            .map_err(|e| e.to_string())?;
        let rows: Vec<(String, String)> = statement.query_map([admission], |row| Ok((row.get(0)?, row.get(1)?)))
            .and_then(Iterator::collect).map_err(|e| e.to_string())?;
        if rows.len() != 1 { return Err(format!("expected one durable start, saw {rows:?}")); }
        let (observation, event) = rows.into_iter().next().unwrap();
        let wire = std::fs::read_to_string(root.join("key-trial-routing-wire"))
            .map_err(|e| e.to_string())?;
        let wire = wire.replace(r#"\""#, "\"");
        let starts: Vec<_> = wire.lines().filter(|line| wire_socket(line) &&
            line.contains(r#""method":"route.account_observe""#) &&
            line.contains(r#""kind":"admission_started""#) && line.contains(admission)).collect();
        if starts.len() != 2 || starts.iter().any(|line| !line.contains(&event)) {
            return Err(format!("expected two wire starts under {event}, got {starts:?}"));
        }
        if !wire.lines().any(|line| wire_socket(line) && line.contains(&observation) && line.contains(r#""duplicate":true"#)) {
            return Err(format!("no duplicate acknowledgement for {observation}"));
        }
        Ok((observation, event))
    }).await;
    eprintln!("Started: two admission_started exchanges for {admission}, event_id={event}; one applied observation {observed}; duplicate=true on replay");
}

fn wire_socket(line: &str) -> bool {
    line.contains("<socket:[") || line.contains("<TCP:[")
}
