use super::*;
use cortexkit_role_llm_runner_conformance::CardWithdrawalBudgetPeer;
use std::future::Future;
use std::sync::{OnceLock, Weak};
use subc_client_rs::HandlerOutcome;
use subc_protocol::manifest::{CapabilityDeclarations, ModuleManifest};

const PRIVATE_RUNNERS: &str = "card-withdrawal";
const RESTART: &str = "card_withdrawal_restart";
pub(super) const ROUTING: &str = "card_withdrawal_routing";
/// What the kit says about the restart case when this adapter can't kill the runner.
pub(super) const NO_KILL: (&str, &str) = (
    RESTART,
    "adapter does not support a crash cut after the terminal event and before withdrawal",
);

/// Every case passes. A build that leaves ended cards open doesn't declare the group, and the kit
/// skips it.
pub(super) fn pins() -> impl Iterator<Item = (&'static str, CaseOutcome)> {
    [
        "card_withdrawal_budget",
        "card_withdrawal_retry",
        RESTART,
        "card_withdrawal_late_yes",
        "card_withdrawal_next_run",
        "card_withdrawal_interrupt",
        ROUTING,
    ]
    .into_iter()
    .filter(|_| broca_module::spend_card::closes_ended_cards())
    .map(|name| (name, CaseOutcome::Passed))
}
const IN_FLIGHT: &str = "card_withdrawal_late_yes_in_flight";
const PROVIDER: &str = "openai";
const MODEL: &str = "conformance-withdrawal-budget";
const NEXT_MODEL: &str = "conformance-withdrawal-next";

/// Sessions whose owner picked the second model for the next send. This runner has no
/// interface of its own where a person could pick one, so the send names it.
static SWITCHED: Mutex<Vec<String>> = Mutex::new(Vec::new());

pub(super) fn switch_model(session: &str) -> Option<cortexkit_role_llm_runner::read::HeadModel> {
    budget_session(session).then(|| {
        SWITCHED.lock().unwrap().push(session.into());
        cortexkit_role_llm_runner::read::HeadModel::new(PROVIDER, NEXT_MODEL)
    })
}

fn model_of(session: &str) -> &'static str {
    if SWITCHED.lock().unwrap().iter().any(|name| name == session) {
        NEXT_MODEL
    } else {
        MODEL
    }
}
const KEY: &str = "fixture-withdrawal-key";
const OWNER: &str = "astrocyte";
const METHODS: &[&str] = &["budget.verdict", "budget.release", "budget.withdraw"];

#[cfg(all(debug_assertions, feature = "test-clock"))]
const CUT: &str = "first-withdrawal-held";

#[cfg(all(debug_assertions, feature = "test-clock"))]
pub(super) fn gate_first_generation(root: &Path, state: &Path, config: &mut Value) {
    let env = &mut config["modules"]["broca"]["env"];
    let Some(location) = location(root) else {
        return;
    };
    let marker = state.join(CUT);
    if matches!(location, Location::Driver) && !marker.exists() {
        let place = std::env::var("CARD_CUT").unwrap_or_else(|_| "transport".into());
        env["BROCA_TEST_WITHDRAWAL_CUT_AT"] = json!(place);
        env["BROCA_TEST_WITHDRAWAL_CUT"] = json!(marker);
    }
}

#[cfg(all(debug_assertions, feature = "test-clock"))]
impl BrocaSubject {
    pub(super) async fn kill_before_withdrawal(
        &self,
        mut live: Live,
        point: &KillPoint,
        trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        let session = live
            .card_budget
            .as_ref()
            .and_then(|b| b.session.get())
            .filter(|s| label(s) == Some(RESTART))
            .cloned()
            .ok_or_else(|| HarnessError::new("no bound restart card"))?;
        let marker = live.state_root.join(CUT);
        if marker.exists() {
            return Err(HarnessError::new("withdrawal started before cancellation"));
        }
        let status = self
            .session_route(&live, &session, &self.owner_stamp())
            .await?;
        if before_end() {
            return self
                .kill_before_end(live, &session, &marker, point, trigger)
                .await;
        }
        trigger.await;
        tokio::time::timeout(Duration::from_secs(15), async {
            while !marker.is_file() {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| HarnessError::new("no withdrawal reached the pre-transport gate"))?;
        self.holds_point(&live, &session, points::TERMINAL)
            .await
            .map_err(HarnessError::new)?;
        let records = self.records(&live, &session).await;
        let run = records
            .iter()
            .rev()
            .find_map(|r| match r {
                Record::RunEnd(end) if end.reason == broca_protocol::RunFinishReason::Cancelled => {
                    Some(&end.run_id)
                }
                _ => None,
            })
            .ok_or_else(|| HarnessError::new("the durable run did not end cancelled"))?;
        let reply = status
            .request("run.status", json!({"run_id": run}))
            .await
            .map_err(|_| HarnessError::new("could not read the cancelled run"))?;
        if !matches!(reply, Reply::Response(body) if body["state"] == "cancelled") {
            return Err(HarnessError::new("cancelled state was not published"));
        }
        drop(status);
        if !live.kill_all() {
            return Err(HarnessError::new(
                "the spending-card fixture did not kill a runner",
            ));
        }
        eprintln!("withdrawal cut: cancelled in log and status, transport held, runner killed");
        self.shared.release_killed(&live.state_root);
        Ok(KillReport {
            point: point.clone(),
            mechanism: KillMechanism::ProcessSignal,
        })
    }
}

/// Withdrawals that reached the budget owner in this process.
pub(super) static WITHDRAWN: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

#[cfg(all(debug_assertions, feature = "test-clock"))]
fn withdrawn() -> usize {
    WITHDRAWN.load(std::sync::atomic::Ordering::SeqCst)
}

/// The cut between the prepared row and the turn's end: nothing ended, so the turn has to wait at
/// its card again after the restart, and only a second stop closes that card.
#[cfg(all(debug_assertions, feature = "test-clock"))]
pub(super) fn before_end() -> bool {
    std::env::var("CARD_CUT").as_deref() == Ok("prepare")
}

#[cfg(all(debug_assertions, feature = "test-clock"))]
impl BrocaSubject {
    async fn kill_before_end(
        &self,
        mut live: Live,
        session: &str,
        marker: &Path,
        point: &KillPoint,
        trigger: Trigger<'_>,
    ) -> Result<KillReport, HarnessError> {
        let reached = async {
            while !marker.is_file() {
                sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(15), async {
            // The stop is acknowledged at once; its end is written later.
            tokio::select! {
                () = reached => {}
                () = async {
                    trigger.await;
                    std::future::pending::<()>().await
                } => {}
            }
        })
        .await
        .map_err(|_| HarnessError::new("no stop reached the prepared cut"))?;
        if self
            .records(&live, session)
            .await
            .iter()
            .any(|r| matches!(r, Record::RunEnd(_)))
        {
            return Err(HarnessError::new("the turn's end was already written"));
        }
        if withdrawn() != 0 || !live.kill_all() {
            return Err(HarnessError::new("withdrawn too early, or nothing to kill"));
        }
        eprintln!("withdrawal cut: prepared, no end in the log, runner killed");
        self.shared.release_killed(&live.state_root);
        Ok(KillReport {
            point: point.clone(),
            mechanism: KillMechanism::ProcessSignal,
        })
    }

    /// After the restart: the turn is paused at its card, no card is withdrawn, and a second
    /// stop is sent. The shared case then waits for the end and the withdrawal.
    pub(super) async fn stop_again_after_restart(&self, live: &Live) -> Result<(), HarnessError> {
        let Some(session) = live
            .card_budget
            .as_ref()
            .and_then(|b| b.session.get())
            .cloned()
        else {
            return Ok(());
        };
        let records = self.records(live, &session).await;
        let run = records
            .iter()
            .rev()
            .find_map(|r| match r {
                Record::RunStart(start) => Some(start.run_id.clone()),
                _ => None,
            })
            .ok_or_else(|| HarnessError::new("no run in the reopened chat"))?;
        let route = self
            .session_route(live, &session, &self.owner_stamp())
            .await?;
        let mut state = Value::Null;
        for _ in 0..60 {
            if let Ok(Reply::Response(body)) =
                route.request("run.status", json!({"run_id": run})).await
            {
                state = body;
            }
            sleep(Duration::from_millis(50)).await;
        }
        eprintln!(
            "after the restart: {} with {} withdrawals",
            state,
            withdrawn()
        );
        // The stop was acknowledged, so its request is in the log: the start ends the turn and
        // closes its card, once, without a second stop.
        if state["state"] != "cancelled" || withdrawn() != 1 {
            return Err(HarnessError::new(
                "the acknowledged stop was not carried out once after the restart",
            ));
        }
        let kinds: Vec<_> = self
            .records(live, &session)
            .await
            .iter()
            .map(|record| record.name().to_string())
            .collect();
        eprintln!("records after the restart: {}", kinds.join(" "));
        Ok(())
    }
}

fn label(session: &str) -> Option<&str> {
    let (label, counter) = session.strip_prefix("cf-")?.rsplit_once('-')?;
    counter
        .parse::<u64>()
        .is_ok_and(|number| number > 0 && number.to_string() == counter)
        .then_some(label)
}

pub(super) fn routing_session(session: &str) -> bool {
    label(session) == Some(ROUTING)
}

fn private_budget_label(label: &str) -> bool {
    matches!(
        label,
        "card_withdrawal_budget"
            | "card_withdrawal_retry"
            | "card_withdrawal_late_yes"
            | IN_FLIGHT
            | "card_withdrawal_next_run"
            | "card_withdrawal_interrupt"
    )
}

fn budget_session(session: &str) -> bool {
    label(session).is_some_and(|label| label == RESTART || private_budget_label(label))
}

enum Location {
    Private,
    Driver,
}

fn location(root: &Path) -> Option<Location> {
    let name = root.file_name()?.to_str()?;
    if name == RESTART {
        Some(Location::Driver)
    } else if root.parent()?.file_name()?.to_str()? == PRIVATE_RUNNERS
        && label(name).is_some_and(private_budget_label)
    {
        Some(Location::Private)
    } else {
        None
    }
}

pub(super) struct BudgetSlot<P = CardWithdrawalBudgetPeer> {
    session: OnceLock<String>,
    peer: OnceLock<P>,
}

impl<P> Default for BudgetSlot<P> {
    fn default() -> Self {
        Self {
            session: OnceLock::new(),
            peer: OnceLock::new(),
        }
    }
}

impl<P> BudgetSlot<P> {
    fn bind(&self, session: &str) -> Result<(), HarnessError> {
        if self.session.get_or_init(|| session.to_owned()) != session {
            return Err(HarnessError::new(
                "withdrawal budget rig already bound to another session",
            ));
        }
        Ok(())
    }

    fn install(&self, session: &str, peer: P) -> Result<(), HarnessError> {
        if self.session.get().map(String::as_str) != Some(session) {
            return Err(HarnessError::new(
                "withdrawal budget peer does not own this session",
            ));
        }
        self.peer
            .set(peer)
            .map_err(|_| HarnessError::new("withdrawal budget peer already installed"))
    }
}

struct RestartSlots<P>(Mutex<HashMap<PathBuf, Arc<BudgetSlot<P>>>>);

impl<P> Default for RestartSlots<P> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<P> RestartSlots<P> {
    fn budget(&self, root: &Path) -> Option<Arc<BudgetSlot<P>>> {
        match location(root)? {
            Location::Private => Some(Arc::default()),
            // The crash driver owns this runner. Keep its peer alive outside either generation.
            Location::Driver => Some(
                self.0
                    .lock()
                    .unwrap()
                    .entry(root.to_owned())
                    .or_default()
                    .clone(),
            ),
        }
    }
}

#[derive(Default)]
pub(super) struct Fixtures {
    private: tokio::sync::Mutex<HashMap<PathBuf, Weak<Live>>>,
    restart: RestartSlots<CardWithdrawalBudgetPeer>,
    sessions: Mutex<HashMap<String, Weak<BudgetSlot>>>,
}

impl Fixtures {
    pub(super) fn budget(&self, root: &Path) -> Option<Arc<BudgetSlot>> {
        self.restart.budget(root)
    }

    pub(super) async fn private_live(
        &self,
        subject: &BrocaSubject,
        main: &Live,
        session: &str,
    ) -> Result<Option<Arc<Live>>, HarnessError> {
        if !label(session).is_some_and(private_budget_label) {
            return Ok(None);
        }
        let root = main
            .state_root
            .parent()
            .ok_or_else(|| HarnessError::new("withdrawal budget rig has no parent"))?
            .join(PRIVATE_RUNNERS)
            .join(session);
        let mut private = self.private.lock().await;
        if let Some(live) = private.get(&root).and_then(Weak::upgrade) {
            return Ok(Some(live));
        }
        let live = Arc::new(subject.start_configured(&root, None).await?);
        private.insert(root, Arc::downgrade(&live));
        Ok(Some(live))
    }

    pub(super) fn bind(&self, live: &Live, session: &str) -> Result<(), HarnessError> {
        if budget_session(session) {
            let slot = live.card_budget.as_ref().ok_or_else(|| {
                HarnessError::new("withdrawal budget session has no dedicated runner")
            })?;
            slot.bind(session)?;
            self.sessions
                .lock()
                .unwrap()
                .insert(session.into(), Arc::downgrade(slot));
        }
        Ok(())
    }

    pub(super) fn install(
        &self,
        session: &str,
        peer: CardWithdrawalBudgetPeer,
    ) -> Result<bool, HarnessError> {
        if !budget_session(session) {
            return Ok(false);
        }
        let slot = self
            .sessions
            .lock()
            .unwrap()
            .get(session)
            .and_then(Weak::upgrade)
            .ok_or_else(|| {
                HarnessError::new("withdrawal budget route must open before installing its peer")
            })?;
        slot.install(session, peer)?;
        Ok(true)
    }

    pub(super) async fn pause(&self) {
        let late_route_live = self.private.lock().await.iter().any(|(root, live)| {
            live.strong_count() != 0
                && root
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(late_in_flight)
        });
        sleep(poll_interval(late_route_live)).await;
    }
}

fn late_in_flight(session: &str) -> bool {
    label(session) == Some(IN_FLIGHT)
}

fn poll_interval(late_route_live: bool) -> Duration {
    // The harness polls 400 times. Only the in-flight approval needs the real minute-long recheck.
    Duration::from_millis(if late_route_live { 200 } else { 50 })
}

pub(super) fn seed_catalog(root: &Path, model_url: &str) -> std::io::Result<()> {
    let path = root.join("catalog/fusiform-lkg.json");
    let mut catalog: Value = serde_json::from_slice(&std::fs::read(&path)?)?;
    let rate = |units: u64| json!({"currency":"USD","exponent":9,"state":"priced","units":units});
    catalog["models"][format!("{PROVIDER}/{MODEL}")] = json!({
        "existence":"present", "limit.context":128000, "capability.tool_call":true,
        "capability.reasoning":false, "capability.attachment":false,
        "wire.npm":{"value":"@ai-sdk/openai","from":"fixture"},
        "wire.shape":{"value":"completions","from":"fixture"},
        "wire.api":{"value":model_url,"from":"fixture"},
        "rate.input":rate(2_000_000_000), "rate.output":rate(4_000_000_000)
    });
    let same = catalog["models"][format!("{PROVIDER}/{MODEL}")].clone();
    catalog["models"][format!("{PROVIDER}/{NEXT_MODEL}")] = same;
    std::fs::write(path, serde_json::to_vec(&catalog)?)
}

pub(super) fn budget_credential() -> Value {
    json!({"id":format!("apikey:{PROVIDER}:{KEY}"), "categories":["llm-provider"], "type":"apikey",
        "serves":[PROVIDER], "provider_ids":[PROVIDER], "auth_method":"apikey", "state":"active",
        "charge_basis":"metered_api", "charge_basis_source":"method", "record_version":1,
        "operations":["read"]})
}

pub(super) fn send_fields(session: &str, first: bool) -> Option<Map<String, Value>> {
    if !budget_session(session) {
        return None;
    }
    // The owner pins an exact paid key, so normal admission asks the budget owner directly.
    let mut fields = json!({"model":{"provider":PROVIDER,"model":model_of(session)}, "auth":{"method":"apikey", "account":KEY}});
    if first {
        fields["system"] = json!(format!("{SESSION_MARKER}{session}"));
        fields["tools"] = json!([{"name":SCRIPTED_TOOL, "module":TOOL_MODULE,
            "description":"Answers each call with its scripted result.", "input_schema":{"type":"object"}}]);
    }
    Some(fields.as_object().unwrap().clone())
}

pub(super) fn observed_model(
    session: &str,
    request: &Value,
) -> Option<cortexkit_role_llm_runner::read::HeadModel> {
    if !budget_session(session) {
        return None;
    }
    let model = request.get("model")?.as_str()?;
    Some(cortexkit_role_llm_runner::read::HeadModel::new(
        PROVIDER, model,
    ))
}

pub(super) fn budget_manifest() -> ModuleManifest {
    ModuleManifest::builder(OWNER, env!("CARGO_PKG_VERSION"))
        .capabilities(Some(CapabilityDeclarations {
            provides: ["budget/v1", "budget-card-wait/v1", "budget-unpriced/v1"]
                .map(str::to_owned)
                .into(),
            requires: vec![],
            must_never_reach: vec![],
        }))
        .provides(vec![routed_accounts::management_role(METHODS)])
        .build()
}

pub(super) struct BudgetOwner(pub(super) Arc<BudgetSlot>);

pub(super) fn is_runner(principal: Option<&subc_protocol::Principal>) -> bool {
    matches!(principal, Some(subc_protocol::Principal::Reserved { module_id }) if module_id == "broca")
}

async fn forward_budget<F: Future<Output = Result<Value, HarnessError>>>(
    body: &[u8],
    request: impl FnOnce(String, Value) -> F,
) -> HandlerOutcome {
    let answer = async {
        let body: Value =
            serde_json::from_slice(body).map_err(|error| HarnessError::new(error.to_string()))?;
        let method = body["method"]
            .as_str()
            .filter(|method| METHODS.contains(method))
            .ok_or_else(|| HarnessError::new("unsupported withdrawal budget method"))?;
        let params = body
            .get("params")
            .ok_or_else(|| HarnessError::new("budget request has no params"))?;
        request(method.into(), params.clone()).await
    }
    .await;
    match answer {
        Ok(body) => HandlerOutcome::Response(serde_json::to_vec(&body).unwrap()),
        Err(error) => HandlerOutcome::Error {
            code: "fixture_budget".into(),
            message: error.message,
        },
    }
}

#[async_trait]
impl subc_client_rs::ModuleHandler for BudgetOwner {
    async fn on_bind(
        &self,
        req: &subc_client_rs::RouteBindRequest,
    ) -> subc_client_rs::BindDecision {
        if is_runner(req.principal.as_ref()) {
            subc_client_rs::BindDecision::accept()
        } else {
            subc_client_rs::BindDecision::reject(
                "not_permitted",
                "withdrawal budget fixture requires the authenticated runner",
            )
        }
    }

    async fn handle(&self, _: subc_client_rs::RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        // The SDK polls each call in its own handler slot. Never hold a fixture lock across a reply.
        forward_budget(&body, |method, params| async move {
            if method == "budget.withdraw" {
                WITHDRAWN.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
            self.0
                .peer
                .get()
                .ok_or_else(|| HarnessError::new("withdrawal budget peer is not installed"))?
                .request(&method, params)
                .await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn withdrawal_adapter_selects_only_exact_kit_sessions() {
        for session in [
            "cf-card_withdrawal_budget-15",
            "cf-card_withdrawal_retry-16",
            "cf-card_withdrawal_restart-17",
            "cf-card_withdrawal_late_yes-18",
            "cf-card_withdrawal_late_yes_in_flight-19",
            "cf-card_withdrawal_next_run-20",
            "cf-card_withdrawal_interrupt-21",
        ] {
            assert!(budget_session(session), "{session}");
            assert!(!routing_session(session), "{session}");
            assert!(send_fields(session, true).is_some());
            let slow = late_in_flight(session);
            assert_eq!(slow, session == "cf-card_withdrawal_late_yes_in_flight-19");
            assert_eq!(
                poll_interval(slow) * 400,
                Duration::from_secs(if slow { 80 } else { 20 })
            );
        }
        let routing = "cf-card_withdrawal_routing-2";
        assert!(routing_session(routing));
        assert!(routed_accounts::needs_vault_runner(routing));
        assert!(send_fields(routing, true).is_none());
        for unrelated in [
            "conformance-default",
            "cf-card_withdrawal_budget-01",
            "cf-other-card_withdrawal_routing-2",
            "cf-card_withdrawal_late_yes_in_flight-extra-10",
            "cf-card_withdrawal_retry-1/elsewhere",
        ] {
            assert!(!budget_session(unrelated), "{unrelated}");
            assert!(
                !routed_accounts::needs_vault_runner(unrelated),
                "{unrelated}"
            );
            assert!(!late_in_flight(unrelated), "{unrelated}");
        }
        let request = json!({"model":"wire-model-from-http"});
        let observation = observed_model("cf-card_withdrawal_next_run-20", &request).unwrap();
        assert_eq!(observation.provider, "openai");
        assert_eq!(observation.model, "wire-model-from-http");
        assert!(observed_model("conformance-default", &request).is_none());
    }

    #[test]
    fn withdrawal_adapter_advertises_the_owner_and_uses_an_exact_metered_pin() {
        let manifest = serde_json::to_value(budget_manifest()).unwrap();
        assert_eq!(manifest["module_id"], "astrocyte");
        assert_eq!(
            manifest["capabilities"]["provides"],
            json!(["budget/v1", "budget-card-wait/v1", "budget-unpriced/v1"])
        );
        assert_eq!(
            manifest["provides"][0]["operations"]
                .as_array()
                .unwrap()
                .iter()
                .map(|op| op["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["budget.verdict", "budget.release", "budget.withdraw"]
        );
        let reserved = |id: &str| subc_protocol::Principal::Reserved {
            module_id: id.into(),
        };
        assert!(is_runner(Some(&reserved("broca"))));
        assert!(!is_runner(Some(&reserved("not-broca"))));
        assert!(!is_runner(None));
        let fields = send_fields("cf-card_withdrawal_budget-15", true).unwrap();
        let credential = budget_credential();
        assert_eq!(credential["charge_basis"], "metered_api");
        assert_eq!(
            credential["id"],
            format!(
                "{}:{}:{}",
                fields["auth"]["method"].as_str().unwrap(),
                fields["model"]["provider"].as_str().unwrap(),
                fields["auth"]["account"].as_str().unwrap()
            )
        );
    }

    #[test]
    fn withdrawal_adapter_retains_only_the_driver_roots_budget_slot_on_restart() {
        let slots = RestartSlots::default();
        let root = Path::new("suite/card_withdrawal_restart");
        let session = "cf-card_withdrawal_restart-7";
        let first = slots.budget(root).unwrap();
        assert!(first.install(session, Arc::new(vec!["early"])).is_err());
        first.bind(session).unwrap();
        let journal = Arc::new(vec!["budget.verdict"]);
        first.install(session, journal.clone()).unwrap();
        let first_generation = Arc::downgrade(&first);
        drop(first);

        let reopened = slots.budget(root).unwrap();
        assert!(Arc::ptr_eq(&reopened, &first_generation.upgrade().unwrap()));
        reopened.bind(session).unwrap();
        assert!(Arc::ptr_eq(reopened.peer.get().unwrap(), &journal));
        assert!(reopened.bind("cf-card_withdrawal_restart-8").is_err());
        assert!(reopened.install(session, Arc::new(vec![])).is_err());
        let other = slots
            .budget(Path::new("other/card_withdrawal_restart"))
            .unwrap();
        assert!(other.peer.get().is_none());
        let private = Path::new("suite/card-withdrawal/cf-card_withdrawal_budget-5");
        let one = slots.budget(private).unwrap();
        let another = slots.budget(private).unwrap();
        assert!(!Arc::ptr_eq(&one, &another));
        assert!(slots
            .budget(Path::new(
                "suite/card-withdrawal/cf-card_withdrawal_restart-7"
            ))
            .is_none());
        assert!(slots.budget(Path::new("suite")).is_none());
    }

    #[tokio::test]
    async fn withdrawal_adapter_forwards_raw_params_and_replies_without_serializing_requests() {
        let (waiting, arrived) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let withdraw = forward_budget(
            br#"{"method":"budget.withdraw","params":{"request_id":"q","unknown":[null,7]}}"#,
            |method, params| async move {
                assert_eq!(method, "budget.withdraw");
                assert_eq!(params, json!({"request_id":"q","unknown":[null,7]}));
                waiting.send(()).unwrap();
                released.await.unwrap();
                Ok(json!({"result":{"withdrawn":"unreadable"},"other":null}))
            },
        );
        let independent = async {
            arrived.await.unwrap();
            for (method, params, answer) in [
                (
                    "budget.verdict",
                    json!({"request_id":"new","hold_id":null}),
                    json!({"result":false}),
                ),
                (
                    "budget.release",
                    json!("malformed-params"),
                    json!({"result":{"released":true}}),
                ),
            ] {
                let body = serde_json::to_vec(&json!({"method":method,"params":params})).unwrap();
                let reply = forward_budget(&body, |actual_method, actual_params| {
                    assert_eq!(actual_method, method);
                    assert_eq!(actual_params, params);
                    std::future::ready(Ok(answer.clone()))
                })
                .await;
                assert_eq!(
                    reply,
                    HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
                );
            }
            release.send(()).unwrap();
        };
        let (reply, ()) = tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
            tokio::join!(withdraw, independent)
        })
        .await
        .expect("a held withdrawal must not block other requests");
        let HandlerOutcome::Response(body) = reply else {
            panic!("expected a raw RESPONSE")
        };
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"result":{"withdrawn":"unreadable"},"other":null})
        );
    }
}
