//! The admission ids this process gives routing.
//!
//! A run's admission id is its run id. For a request with `caller`, routing answers the same id
//! with its first grant, with its hold, again unless one of the members it compares for an
//! admission changed: `provider`, `model`, `affinity_model`, `conversation_key`, `mode`,
//! `expected_pin`, `requested_account`, `preferred_existing_account`, `pool`,
//! `parent_conversation_key`, `service_tier`, `warm_credential`, `fork_of` or `head_turn`. Only a
//! changed member of that list brings `admission_conflict`. `candidates` and `view_digest` are
//! not in it, so a changed list of keys alone gets the first grant again, not a conflict. An
//! admission taken back because its send started no run is not asked for again under that id:
//! routing could repeat its first answer without counting the run against its account. The next
//! ask gets a new id. The id that a run started with is part of its account decision, which every later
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
//! doesn't pause. It is refused, and its spending question is taken back.

use super::*;

use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;

use broca_records::admission_id::{is_of_run, second_admission_id};
use cortexkit_role_routing::account_release::{
    check_account_release, parse_account_release_request, AccountReleaseAnswer,
    AccountReleaseRequest,
};
use cortexkit_role_routing::{capabilities::ACCOUNT_RELEASE, ops::ROUTE_ACCOUNT_RELEASE};

enum ReleaseStatus {
    Answered,
    Unanswered,
    NotSupported,
    Refused,
}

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

pub(super) fn new_id(run_id: &str) -> String {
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
    Unstarted {
        reports: Arc<dyn RoutingTransport>,
        question: Option<Arc<UnstartedQuestion>>,
    },
    /// After an account change the same admission can have a new serving decision.
    Started { admission_id: String, moved: bool },
}

/// A fresh send's question, before ownership passes to a durable run or spending pause.
/// The executor decides when the send cannot start. A missing reply alone does not release it.
#[derive(Default)]
pub struct UnstartedQuestion(Mutex<Option<Question>>);

struct Question {
    admission_id: String,
    unanswered_until: Option<tokio::time::Instant>,
}

impl UnstartedQuestion {
    pub(super) fn asking(&self, admission_id: &str, deadline: tokio::time::Instant) {
        *self.0.lock().unwrap() = Some(Question {
            admission_id: admission_id.to_owned(),
            unanswered_until: Some(deadline),
        });
    }

    pub(super) fn answered(&self, outcome: &AccountForOutcome) {
        let mut question = self.0.lock().unwrap();
        match outcome {
            AccountForOutcome::Chosen { .. } => {}
            // A daemon error or undecodable answer does not settle whether routing saw the ask.
            AccountForOutcome::Unreachable(_) => return,
            AccountForOutcome::Refused(refusal) if refusal.routing_code == SPEND_LIMIT_REACHED => {}
            _ => {
                *question = None;
                return;
            }
        }
        if let Some(question) = question.as_mut() {
            question.unanswered_until = None;
        }
    }

    pub(super) fn forget(&self, admission_id: &str) {
        let mut question = self.0.lock().unwrap();
        if question
            .as_ref()
            .is_some_and(|q| q.admission_id == admission_id)
        {
            *question = None;
        }
    }

    /// Take back this send's question only after the executor knows that it will not be used.
    pub fn abandon(
        &self,
        routing: &RoutingClient,
        run_id: &str,
    ) -> Option<tokio::task::JoinHandle<()>> {
        let question = self.0.lock().unwrap().take()?;
        routing.new_ids.renew(run_id);
        Some(routing.give_back(question.admission_id, question.unanswered_until))
    }
}

impl RoutingClient {
    /// This client for a run that hasn't started. Reports go out on this client's own transport,
    /// also when the ask goes out on a session's ([`Self::for_session`]).
    pub fn for_unstarted_run(&self) -> Self {
        self.unstarted_run(None)
    }

    /// The client for a fresh send whose executor owns cleanup until its durable handoff.
    pub fn for_unstarted_question(&self, question: Arc<UnstartedQuestion>) -> Self {
        self.unstarted_run(Some(question))
    }

    fn unstarted_run(&self, question: Option<Arc<UnstartedQuestion>>) -> Self {
        Self {
            asks_for: AsksFor::Unstarted {
                reports: Arc::clone(&self.transport),
                question,
            },
            ..self.clone()
        }
    }

    pub(super) fn unstarted_question(&self) -> Option<&UnstartedQuestion> {
        match &self.asks_for {
            AsksFor::Unstarted { question, .. } => question.as_deref(),
            _ => None,
        }
    }

    /// This client for run `run_id`, which started under `admission_id`.
    pub fn for_started_run(&self, run_id: &str, admission_id: &str, moved: bool) -> Cow<'_, Self> {
        if !is_of_run(admission_id, run_id) || (!moved && admission_id == run_id) {
            return Cow::Borrowed(self);
        }
        Cow::Owned(Self {
            asks_for: AsksFor::Started {
                admission_id: admission_id.to_owned(),
                moved,
            },
            ..self.clone()
        })
    }

    pub(super) fn admission_id_of(&self, run_id: &str) -> String {
        match &self.asks_for {
            AsksFor::AnyRun => None,
            AsksFor::Unstarted { .. } => self.new_ids.get(run_id),
            AsksFor::Started { admission_id, .. } => Some(admission_id.clone()),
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
        let AsksFor::Unstarted { reports, question } = &self.asks_for else {
            return None;
        };
        // The report must still arrive after the session's own route, which carried the ask,
        // has closed, so it goes on the client's own transport.
        let reporting = Self {
            transport: Arc::clone(reports),
            ..self.clone()
        };
        if let Some(question) = question {
            question.forget(admission_id);
        }
        let next = self.new_ids.renew(run_id);
        reporting.give_back(admission_id.to_owned(), None);
        Some(next)
    }

    /// Cleanup of an unstarted admission is best effort. An older router or an explicit
    /// refusal ends that attempt. Neither confirms that the user no longer sees a
    /// spending approval request for a turn that ended.
    async fn release_spend_limit(&self, admission_id: &str) -> bool {
        !matches!(
            self.release_attempt(admission_id).await,
            ReleaseStatus::Unanswered
        )
    }

    /// Stop retrying an ended turn's cleanup only when Routing confirms this admission
    /// has nothing left to release. It may have already closed the spending request.
    pub async fn withdraw_ended_admission(&self, admission_id: &str) -> bool {
        matches!(
            self.release_attempt(admission_id).await,
            ReleaseStatus::Answered
        )
    }

    async fn release_attempt(&self, admission_id: &str) -> ReleaseStatus {
        #[derive(serde::Deserialize)]
        struct Response {
            result: AccountReleaseAnswer,
        }

        let params = json!(AccountReleaseRequest::new(admission_id));
        let Ok(request) = parse_account_release_request(&params) else {
            return ReleaseStatus::Unanswered;
        };
        let body = json!({"method": ROUTE_ACCOUNT_RELEASE, "params": params});
        let started = AtomicBool::new(false);
        match self
            .transport
            .request_where_declared(body.to_string().into_bytes(), &[ACCOUNT_RELEASE], &started)
            .await
        {
            // An unreadable description is not an older router. Leave the caller its retry
            // unless the router explicitly lacks the operation.
            None if self.capability(ACCOUNT_RELEASE).await
                == crate::routing_capabilities::CapabilitySupport::NotDeclared =>
            {
                ReleaseStatus::NotSupported
            }
            Some(Ok(Ok(reply)))
                if serde_json::from_slice::<Response>(&reply)
                    .is_ok_and(|reply| check_account_release(&request, &reply.result).is_ok()) =>
            {
                ReleaseStatus::Answered
            }
            Some(Ok(Err(reply)))
                if serde_json::from_slice::<ErrorBodyView>(&reply)
                    .is_ok_and(|error| !is_message_plane_code(&error.code)) =>
            {
                ReleaseStatus::Refused
            }
            _ => ReleaseStatus::Unanswered,
        }
    }

    /// Cleanup outlives the sender's remaining budget and the scoped route. If we gave up on the
    /// question, even a successful release may have reached routing before it saw the question.
    pub(super) fn give_back(
        &self,
        admission_id: String,
        unanswered_until: Option<tokio::time::Instant>,
    ) -> tokio::task::JoinHandle<()> {
        let client = self.clone();
        tokio::spawn(async move {
            client.release_with_retry(&admission_id).await;
            if let Some(deadline) = unanswered_until {
                tokio::time::sleep_until(deadline).await;
                client.release_with_retry(&admission_id).await;
            }
        })
    }

    /// Also used when the actor takes back the card of a paused turn. A failed description is
    /// cached, so a last attempt within that interval would never reach a recovered router.
    pub async fn release_with_retry(&self, admission_id: &str) {
        self.release_answered_with_retry(admission_id).await;
    }

    /// Only a final answer allows a reader to forget the saved question.
    pub async fn release_answered_with_retry(&self, admission_id: &str) -> bool {
        for delay in [
            Duration::ZERO,
            Duration::from_millis(100),
            crate::routing_capabilities::UNKNOWN_MAX_AGE,
        ] {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if matches!(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    self.release_spend_limit(admission_id)
                )
                .await,
                Ok(true)
            ) {
                return true;
            }
        }
        tracing::warn!(target: "accounts", admission_id, "account release did not receive a valid answer");
        false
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

    #[tokio::test]
    async fn spending_card_release_accepts_no_admission_and_sends_only_the_recorded_id() {
        let seen = Arc::new(Seen::default());
        let client = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        let continuation = second_admission_id("another-run", 2);
        for id in ["run", &continuation] {
            let answer = AccountReleaseAnswer::new(id).with_released();
            *seen.release_reply.lock().unwrap() = Some(json!({"result": answer}));
            assert!(client.release_spend_limit(id).await);
        }
        assert_eq!(
            *seen.own.lock().unwrap(),
            [
                json!({"method": "route.account_release", "params": {"admission_id": "run"}}),
                json!({"method": "route.account_release", "params": {"admission_id": continuation}}),
            ]
        );
    }

    #[tokio::test]
    async fn ended_card_requires_a_readable_routing_answer() {
        let older = Arc::new(Seen {
            older: true,
            ..Seen::default()
        });
        let silent = RoutingClient::new(Arc::new(OwnRouting(older.clone())), Default::default());
        let seen = Arc::new(Seen::default());
        let client = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        let mut results = vec![silent.withdraw_ended_admission("run").await];
        assert!(older.own.lock().unwrap().is_empty());
        for reply in [
            json!({"code":"account_not_authorized","message":"refused"}),
            json!({"result": AccountReleaseAnswer::new("other")}),
            json!({"result": AccountReleaseAnswer::new("run")}),
            json!({"result": AccountReleaseAnswer::new("run").with_released()}),
        ] {
            *seen.release_reply.lock().unwrap() = Some(reply);
            results.push(client.withdraw_ended_admission("run").await);
        }
        let expected = json!({"method":ROUTE_ACCOUNT_RELEASE,"params":{"admission_id":"run"}});
        assert_eq!(*seen.own.lock().unwrap(), vec![expected; 4]);
        assert_eq!(results, [false, false, false, true, true]);
    }

    #[tokio::test]
    async fn release_is_not_sent_without_the_outgoing_routes_declaration() {
        let seen = Arc::new(Seen {
            older: true,
            ..Seen::default()
        });
        let client = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        assert!(client.release_spend_limit("run").await);
        assert!(seen.own.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn release_is_still_owed_when_the_router_could_not_be_described() {
        let seen = Arc::new(Seen::default());
        let client = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        seen.unavailable.store(true, Ordering::SeqCst);
        assert!(!client.release_spend_limit("run").await);
        assert!(seen.own.lock().unwrap().is_empty());
        seen.unavailable.store(false, Ordering::SeqCst);
        assert!(client.release_spend_limit("run").await);
        assert_eq!(seen.own.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn release_rejects_malformed_answers_including_a_wrong_id_or_lease_flag() {
        let seen = Arc::new(Seen::default());
        let client = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        for release in [
            json!({"state": null}),
            json!({"admission_id": "other", "state": null, "released": true, "lease_ended": false}),
            json!({"admission_id": "run", "state": null, "released": true, "lease_ended": true}),
            json!({"admission_id": "run", "state": "admitted", "released": false, "lease_ended": true}),
        ] {
            *seen.release_reply.lock().unwrap() = Some(json!({"result": {"release": release}}));
            assert!(!client.release_spend_limit("run").await, "{release}");
        }
        assert_eq!(seen.own.lock().unwrap().len(), 4);
        assert!(!client.release_spend_limit("").await);
        assert_eq!(seen.own.lock().unwrap().len(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn release_reaches_a_router_after_its_description_becomes_available() {
        let seen = Arc::new(Seen::default());
        let client = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        seen.unavailable.store(true, Ordering::SeqCst);
        let later = async {
            tokio::time::sleep(crate::routing_capabilities::UNKNOWN_MAX_AGE).await;
            seen.unavailable.store(false, Ordering::SeqCst);
        };
        tokio::join!(client.release_with_retry("run"), later);
        assert_eq!(seen.own.lock().unwrap().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn an_abandoned_unanswered_question_is_released_again_at_its_original_deadline() {
        let seen = Arc::new(Seen::default());
        let routing = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        let question = UnstartedQuestion::default();
        let deadline = tokio::time::Instant::now() + ADMISSION_BUDGET;
        question.asking("run", deadline);
        assert!(seen.own.lock().unwrap().is_empty());
        let released = question.abandon(&routing, "run").unwrap();
        assert_ne!(routing.for_unstarted_run().admission_id_of("run"), "run");
        tokio::task::yield_now().await;
        assert_eq!(seen.own.lock().unwrap().len(), 1);
        // The first acknowledgement found nothing. The delayed admission arrives after it.
        let answer = AccountReleaseAnswer::new("run")
            .with_state("released")
            .with_lease_ended();
        *seen.release_reply.lock().unwrap() = Some(json!({"result": answer}));
        tokio::time::advance(ADMISSION_BUDGET - Duration::from_millis(1)).await;
        assert_eq!(seen.own.lock().unwrap().len(), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        released.await.unwrap();
        let expected = json!({"method": ROUTE_ACCOUNT_RELEASE, "params": {"admission_id": "run"}});
        assert_eq!(*seen.own.lock().unwrap(), [expected.clone(), expected]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_answered_question_with_bad_release_acks_gets_only_three_attempts() {
        let seen = Arc::new(Seen::default());
        let wrong_echo = AccountReleaseAnswer::new("other").with_released();
        *seen.release_reply.lock().unwrap() = Some(json!({"result": wrong_echo}));
        let routing = RoutingClient::new(Arc::new(OwnRouting(seen.clone())), Default::default());
        let question = UnstartedQuestion::default();
        question.asking("run", tokio::time::Instant::now() + ADMISSION_BUDGET);
        question.answered(&AccountForOutcome::Chosen {
            account_id: "account".into(),
            credential_id: "credential".into(),
            method: None,
            decision_id: None,
            service_tier_chosen: None,
            paid_credits: false,
            budget_hold: None,
            limits: None,
        });
        question.abandon(&routing, "run").unwrap().await.unwrap();
        let expected = json!({"method": ROUTE_ACCOUNT_RELEASE, "params": {"admission_id": "run"}});
        assert_eq!(*seen.own.lock().unwrap(), vec![expected; 3]);
    }

    #[derive(Default)]
    struct Seen {
        own: Mutex<Vec<Value>>,
        session: Mutex<Vec<Value>>,
        session_gone: AtomicBool,
        unavailable: AtomicBool,
        older: bool,
        release_reply: Mutex<Option<Value>>,
    }

    fn reply_body(value: Value) -> Vec<u8> {
        serde_json::to_vec(&value).unwrap()
    }

    /// The client's own transport, which never closes with a session scope.
    struct OwnRouting(Arc<Seen>);

    #[async_trait::async_trait]
    impl RoutingTransport for OwnRouting {
        async fn capability(&self, name: &str) -> crate::routing_capabilities::CapabilitySupport {
            use crate::routing_capabilities::CapabilitySupport;
            match name {
                ACCOUNT_RELEASE if self.0.unavailable.load(Ordering::SeqCst) => {
                    CapabilitySupport::Unknown
                }
                ACCOUNT_RELEASE if self.0.older => CapabilitySupport::NotDeclared,
                ACCOUNT_RELEASE => CapabilitySupport::Declared,
                _ => CapabilitySupport::Unknown,
            }
        }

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
            let reply = if request["method"] == ROUTE_ACCOUNT_RELEASE {
                let id = request["params"]["admission_id"].as_str().unwrap();
                self.0
                    .release_reply
                    .lock()
                    .unwrap()
                    .clone()
                    .unwrap_or_else(|| json!({"result": AccountReleaseAnswer::new(id)}))
            } else {
                json!({"result": {}})
            };
            self.0.own.lock().unwrap().push(request);
            if reply.get("code").is_some() {
                return Ok(Err(reply_body(reply)));
            }
            Ok(Ok(reply_body(reply)))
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
            let on_own = own
                .iter()
                .any(|line| line["method"] == ROUTE_ACCOUNT_RELEASE);
            let on_session = session
                .iter()
                .any(|line| line["method"] == ROUTE_ACCOUNT_RELEASE);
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
                    .any(|line| line["method"] == ROUTE_ACCOUNT_RELEASE),
                "no report on the session's transport: {session:?}"
            );
        }
        let own = seen.own.lock().unwrap();
        let reports: Vec<&Value> = own
            .iter()
            .filter(|line| line["method"] == ROUTE_ACCOUNT_RELEASE)
            .collect();
        assert_eq!(reports.len(), 1, "one report on own transport: {own:?}");
        assert_eq!(reports[0]["params"], json!({"admission_id": "run"}));
        assert!(!own.iter().any(|line| line["method"] == ACCOUNT_OBSERVE_OP));
    }
}
