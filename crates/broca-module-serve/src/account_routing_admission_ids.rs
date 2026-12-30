//! The admission ids this process gives routing.
//!
//! A run's admission id is its run id. For a request with `caller`, routing answers the same id
//! with its first grant, with its hold, again unless one of the members it compares for an
//! admission changed: `provider`, `model`, `affinity_model`, `conversation_key`, `mode`,
//! `expected_pin`, `requested_account`, `preferred_existing_account`, `pool`,
//! `parent_conversation_key`, `service_tier`, `warm_credential`, `fork_of` or `head_turn`. Only a
//! changed member of that list brings `admission_conflict`. `candidates` and `view_digest` are
//! not in it, so a changed list of keys alone gets the first grant again, not a conflict. An
//! admission that was released, because the send it was granted for started no run, is not asked
//! for again under that id: routing would repeat an admission already reported ended, and no
//! longer counts the run against an account for it. So a released admission's next ask gets a
//! new id. The id that a run started with is part of its account decision, which every later
//! report and question reads it from.
//!
//! Routing can also know the id of a run that hasn't started when this process doesn't: its answer
//! came too late, or the process restarted since. When the send asks again, a member routing
//! compares can have changed: `service_tier`, for one, is resolved anew from the session's model
//! selection on each fresh try when the caller omitted it. Then routing answers
//! `admission_conflict`. No run uses the earlier admission, so it's given back, and the same ask
//! goes out once more under a new id. Routing takes the admission id alone for that: the run never
//! reported its start, and this process doesn't know what the admission granted.
//!
//! A first grant that routing repeats can name an account that broca doesn't offer any more, when
//! its answer was lost and the account left the list before the send asked again. The run is
//! refused, and under the same id routing would repeat that grant for as long as it remembers it.
//! So the admission is given back, and the send's next try asks under a new id.
//!
//! New ids are remembered in memory only. After a restart a repeated send asks under its run id
//! again. If a compared member changed since, that is such a conflict. If only an uncompared one
//! did, routing repeats its first answer, which names an admission that may be finished already:
//! routing then doesn't count the run against its account.
//!
//! On a paid key, routing places the run's spending hold under the admission id. So the run's own
//! questions about the hold and its usage facts name that id, too (`broca_records::admission_id`).
//!
//! At a spending limit, a run pauses until the person approves the spending. The pause can only
//! keep a request made under the run id (`RoutingAdmission`). So a run that asked under a new id
//! doesn't pause. It is refused, and a queued send ends with that refusal.

use super::*;

use std::collections::VecDeque;

use broca_records::admission_id::{is_of_run, second_admission_id};

/// How many runs' new ids are kept, more than enough for the sends that a caller may repeat.
const REMEMBERED: usize = 256;

/// Each run id with the new id that its next ask uses, oldest first.
#[derive(Default)]
pub(super) struct NewAdmissionIds(Mutex<VecDeque<(String, String)>>);

impl NewAdmissionIds {
    fn get(&self, run_id: &str) -> Option<String> {
        let ids = self.0.lock().unwrap();
        ids.iter()
            .find(|(run, _)| run == run_id)
            .map(|(_, id)| id.clone())
    }

    /// Gives the next ask for `run_id` an id that was never used.
    pub(super) fn renew(&self, run_id: &str) -> String {
        let id = new_id(run_id);
        let mut ids = self.0.lock().unwrap();
        ids.retain(|(run, _)| run != run_id);
        ids.push_back((run_id.to_owned(), id.clone()));
        if ids.len() > REMEMBERED {
            ids.pop_front();
        }
        id
    }
}

fn new_id(run_id: &str) -> String {
    let mut bytes = [0_u8; 8];
    getrandom::fill(&mut bytes).expect("the system gives random bytes");
    second_admission_id(run_id, u64::from_be_bytes(bytes))
}

/// What a client asks routing for accounts for.
#[derive(Clone, Default)]
pub(super) enum AsksFor {
    #[default]
    AnyRun,
    /// A run that hasn't started. `reports` tells routing about an admission it leaves unused. That
    /// can take longer than the session whose route the ask itself uses.
    Unstarted { reports: Arc<dyn RoutingTransport> },
    /// A run that started under this admission id.
    Started(String),
}

impl RoutingClient {
    /// This client for a run that hasn't started. Reports go out on this client's own transport,
    /// also when the ask goes out on a session's ([`Self::for_session`]).
    pub fn for_unstarted_run(&self) -> Self {
        Self {
            asks_for: AsksFor::Unstarted {
                reports: Arc::clone(&self.transport),
            },
            ..self.clone()
        }
    }

    /// This client for run `run_id`, which started under `admission_id`.
    pub fn for_started_run(&self, run_id: &str, admission_id: Option<&str>) -> Cow<'_, Self> {
        match admission_id.filter(|id| *id != run_id && is_of_run(id, run_id)) {
            Some(id) => Cow::Owned(Self {
                asks_for: AsksFor::Started(id.to_owned()),
                ..self.clone()
            }),
            None => Cow::Borrowed(self),
        }
    }

    pub(super) fn admission_id_of(&self, run_id: &str) -> String {
        match &self.asks_for {
            AsksFor::AnyRun => None,
            AsksFor::Unstarted { .. } => self.new_ids.get(run_id),
            AsksFor::Started(id) => Some(id.clone()),
        }
        .unwrap_or_else(|| admission_id(run_id))
    }

    /// A new id to ask under once more after `outcome`, the answer to an ask under `admission_id`,
    /// or `None` to keep that answer. Gives back what routing granted under `admission_id` before.
    /// The caller asks this once for each ask, so a conflict under an id made a moment ago is an
    /// answer.
    pub(super) fn id_after_conflict(
        &self,
        run_id: &str,
        admission_id: &str,
        outcome: &AccountForOutcome,
    ) -> Option<String> {
        let conflict = matches!(outcome, AccountForOutcome::Refused(refusal)
            if refusal.routing_code == "admission_conflict");
        if !conflict || !matches!(self.asks_for, AsksFor::Unstarted { .. }) {
            return None;
        }
        tracing::info!(
            target: "accounts",
            run_id,
            "routing knows the run's admission id with another request; asking under a new id"
        );
        self.leave_unused(run_id, admission_id)
    }

    /// Gives back `admission_id`, whose grant the run can't use, and returns the new id that the
    /// run's next ask goes out under. Leaves the admission of a run that has started alone: that
    /// run goes on under it.
    pub(super) fn leave_unused(&self, run_id: &str, admission_id: &str) -> Option<String> {
        let AsksFor::Unstarted { reports } = &self.asks_for else {
            return None;
        };
        // The report must still arrive after the session's own route, which carried the ask,
        // has closed, so it goes on the client's own transport.
        let reporting = Self {
            transport: Arc::clone(reports),
            ..self.clone()
        };
        reporting.give_back(run_id, admission_id);
        Some(self.new_ids.renew(run_id))
    }

    /// Releases `admission_id`, which routing granted for a send that started no run. The report
    /// goes on by itself when the caller stops waiting for it.
    pub fn release_unstarted(
        &self,
        run_id: &str,
        admission_id: &str,
    ) -> tokio::task::JoinHandle<()> {
        self.new_ids.renew(run_id);
        self.give_back(run_id, admission_id)
    }

    /// Reports the end of `admission_id`, under which nothing was sent, from a task of its own.
    fn give_back(&self, run_id: &str, admission_id: &str) -> tokio::task::JoinHandle<()> {
        let event_id = format!("{admission_id}:run_finished");
        let mut body = report("run_finished", &event_id, admission_id);
        body.insert("run_id".into(), json!(run_id));
        let client = self.clone();
        tokio::spawn(async move {
            client
                .observe_until_taken(Value::Object(body), &mut None)
                .await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn each_new_id_names_its_run_and_was_never_used() {
        let ids = NewAdmissionIds::default();
        assert_eq!(ids.get("run"), None);
        let first = ids.renew("run");
        assert!(is_of_run(&first, "run"));
        let second = ids.renew("run");
        assert_ne!(second, first);
        assert_eq!(ids.get("run"), Some(second));
    }

    #[test]
    fn only_the_latest_new_ids_are_kept() {
        let ids = NewAdmissionIds::default();
        for run in 0..=REMEMBERED {
            ids.renew(&run.to_string());
        }
        assert_eq!(ids.get("0"), None);
        assert!(ids.get("1").is_some());
        assert_eq!(ids.0.lock().unwrap().len(), REMEMBERED);
    }

    #[derive(Default)]
    struct Seen {
        own: Mutex<Vec<Value>>,
        session: Mutex<Vec<Value>>,
        session_gone: AtomicBool,
    }

    fn reply_body(value: Value) -> Vec<u8> {
        serde_json::to_vec(&value).unwrap()
    }

    /// The client's own transport, which never closes with a session scope.
    struct OwnRouting(Arc<Seen>);

    #[async_trait::async_trait]
    impl RoutingTransport for OwnRouting {
        fn for_scope(
            &self,
            _: &Arc<broca_subc::SubcToolPlane>,
            _: &BindIdentity,
            _: &SessionScope,
            _: bool,
        ) -> Option<Arc<dyn RoutingTransport>> {
            Some(Arc::new(SessionRouting(self.0.clone())))
        }

        async fn request(&self, body: Vec<u8>) -> RoutingReply {
            let request: Value = serde_json::from_slice(&body).unwrap();
            self.0.own.lock().unwrap().push(request);
            Ok(Ok(reply_body(json!({"result": {}}))))
        }
    }

    /// The session's scoped transport. It answers `admission_conflict` under `run`, answers the
    /// next ask (under the new id) with a grant, and closes with that answer: from then on every
    /// request to it fails, as a session route that is already closed does.
    struct SessionRouting(Arc<Seen>);

    #[async_trait::async_trait]
    impl RoutingTransport for SessionRouting {
        async fn request(&self, body: Vec<u8>) -> RoutingReply {
            let request: Value = serde_json::from_slice(&body).unwrap();
            self.0.session.lock().unwrap().push(request.clone());
            if self.0.session_gone.load(Ordering::SeqCst) {
                return Err("the session's route is closed".into());
            }
            if request["method"] == ACCOUNT_OBSERVE_OP {
                return Ok(Ok(reply_body(json!({"result": {}}))));
            }
            assert_eq!(request["method"], ACCOUNT_FOR_OP);
            if request["params"]["admission_id"] == "run" {
                return Ok(Err(reply_body(
                    json!({"code": "admission_conflict", "message": "conflict", "detail": {}}),
                )));
            }
            // The new ask is answered, and the session's route is gone from then on.
            self.0.session_gone.store(true, Ordering::SeqCst);
            Ok(Ok(reply_body(json!({"result": {
                "account": {"provider": "deepseek", "account_id": "apikey:deepseek",
                    "credential_id": "apikey:deepseek", "method": "apikey"},
                "reason": {"decision_id": "decision-2"},
            }}))))
        }
    }

    async fn stand_in_plane(
        root: &std::path::Path,
    ) -> (Arc<broca_subc::SubcToolPlane>, tokio::task::JoinHandle<()>) {
        use subc_transport::connection_file::{ConnectionInfo, Endpoint, SCHEMA_VERSION};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let key = vec![0x5d; 32];
        let connection_file = root.join("connection.json");
        subc_transport::connection_file::write_atomic(
            &connection_file,
            &ConnectionInfo {
                schema: SCHEMA_VERSION,
                wire_version: None,
                endpoints: vec![Endpoint {
                    host: "127.0.0.1".into(),
                    port,
                }],
                key: key.clone(),
                daemon_id: [0xd5; 16],
                pid: std::process::id(),
                daemon_ver: "test".into(),
            },
        )
        .unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            subc_transport::authenticate_server(
                &mut stream,
                &key,
                &[0xd5; 16],
                "test",
                broca_test_support::STAND_IN_AUTH_DEADLINE,
            )
            .await
            .unwrap();
            std::future::pending::<()>().await;
        });
        let connection = broca_subc::SubcConnection::connect(&connection_file)
            .await
            .unwrap();
        (
            Arc::new(broca_subc::SubcToolPlane::new(connection, "unused")),
            server,
        )
    }

    /// A send on a session scope asks routing on the session's scoped transport, so an
    /// `admission_conflict` there is answered on that transport too. The give-back of the
    /// refused admission is a report that may outlive the session's route: it must go out on the
    /// client's own transport (`reports`). Here the session's route closes with the new ask's
    /// answer, and the report of the first admission's end still reaches routing on `reports`.
    #[tokio::test]
    async fn a_conflicted_first_admission_is_given_back_on_the_clients_own_transport() {
        let root = broca_test_support::scratch_root()
            .join(format!("admission-ids-transport-{}", std::process::id()));
        broca_owner_only::create_dir(&root).unwrap();
        let (plane, server) = stand_in_plane(&root).await;

        let seen = Arc::new(Seen::default());
        let client = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        let scoped = client
            .for_unstarted_run()
            .for_session(
                &plane,
                &BindIdentity::new("/example", "budget", "session"),
                Some(&SessionScope {
                    owner: broca_protocol::BindPrincipal::Reserved {
                        module_id: "prefrontal-core".into(),
                    },
                    scope_ref: "scope".into(),
                    scope_epoch: 1,
                    flow_id: None,
                    sender: None,
                    agent_id: None,
                    run_id: None,
                    agent_id_frozen: false,
                }),
            )
            .into_owned();

        let credential = serde_json::from_value(json!({
            "id": "apikey:deepseek", "account_id": "apikey:deepseek", "type": "apikey",
            "categories": ["llm"], "serves": ["deepseek"], "state": "active",
            "record_version": 1, "operations": ["read"], "auth_method": "apikey",
            "provider_ids": ["deepseek"],
        }))
        .unwrap();
        let listing = Arc::new(ScopedList {
            credentials: vec![credential],
            grants: 1,
            grant_tuples: vec![],
            view: "view-1".into(),
        });
        let session = BindIdentity::new("/example", "budget", "session");
        let chosen = choose_account(
            &scoped,
            ChoiceInputs {
                account_route: None,
                decision_id: None,
                service_tier: None,
                pool: None,
                credential_id: None,
                catalog_serves: &|_: &str| true,
                conversation_key: Some("conversation"),
                inherited_conversation_key: None,
                static_credential: &CredentialId::parse("apikey:deepseek").unwrap(),
                caller_named_account: false,
                model: "listed",
                session: &session,
                send_id: None,
                run_id: "run",
                initial_input_bytes: 42,
                hold_cap: Default::default(),
                head_turn: false,
                warm_credential: None,
            },
            async { Some(listing) },
            tokio::time::Instant::now() + Duration::from_secs(5),
        )
        .await;
        server.abort();

        assert!(
            matches!(&chosen, Ok(AccountChoice::Routed { decision, .. })
                if decision.admission_id.as_deref().is_some_and(|id| id != "run" && is_of_run(id, "run"))),
            "{chosen:?}"
        );

        // Either the report arrives on the client's own transport, or a broken implementation
        // tries the session's transport; stop waiting as soon as one of them happens.
        broca_test_support::wait_until("the first admission is reported ended", || async {
            let own = seen.own.lock().unwrap();
            let session = seen.session.lock().unwrap();
            let on_own = own.iter().any(|line| line["method"] == ACCOUNT_OBSERVE_OP);
            let on_session = session
                .iter()
                .any(|line| line["method"] == ACCOUNT_OBSERVE_OP);
            (on_own || on_session)
                .then_some(())
                .ok_or_else(|| "report not sent yet".to_owned())
        })
        .await;

        {
            let session = seen.session.lock().unwrap();
            assert!(
                !session
                    .iter()
                    .any(|line| line["method"] == ACCOUNT_OBSERVE_OP),
                "no report on the session's transport: {session:?}"
            );
        }
        let own = seen.own.lock().unwrap();
        let reports: Vec<&Value> = own
            .iter()
            .filter(|line| line["method"] == ACCOUNT_OBSERVE_OP)
            .collect();
        assert_eq!(reports.len(), 1, "one report on own transport: {own:?}");
        let params = &reports[0]["params"];
        assert_eq!(params["kind"], "run_finished");
        assert_eq!(params["admission_id"], "run");
        assert_eq!(params["run_id"], "run");
        assert!(params.get("account").is_none());
    }
}
