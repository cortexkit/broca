//! Every request of a step is recorded under its own ordinal, also when the step is sent again in
//! another form or to another model, and when a restart comes in between.

use std::collections::VecDeque;
use std::sync::Mutex;

use broca_core::provider::StepRuntime;
use broca_core::stub_plane::StubToolPlane;
use broca_protocol::content::{AssistantMessage, ContentBlock};
use broca_protocol::provider::{AttemptOutcome, NormalizedEvent, ProviderControl};
use broca_protocol::request::{CallOptions, ModelHandle};
use broca_protocol::{
    AttemptTierObservation, BindIdentity, FinishReason, MessageId, RunFinishReason,
    SubmissionRequest, Usage,
};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::head::SessionTriple;
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::session::Session;
use serde_json::json;
use tokio::sync::mpsc;

use super::*;
use crate::parts::MemoryParts;

const NOW: u64 = 1_800_000_000_000;
const RUN: &str = "r1";

mod credits;

/// What the provider answers to one call of the loop. Each call sends two requests: the first
/// fails, and the second gets this answer.
#[derive(Clone, Copy)]
enum Reply {
    /// The strict form of the request is refused, so the loop sends another form.
    FormRefused,
    /// The model refuses, so the loop sends the step to the fallback model.
    Refused,
    Answer,
    CreditReports(Option<bool>, Option<bool>),
}

struct Model {
    replies: Mutex<VecDeque<Reply>>,
    has_fallback: bool,
}

#[async_trait::async_trait]
impl Provider for Model {
    async fn step(&self, _: StepId, _: &CallOptions) -> mpsc::Receiver<NormalizedEvent> {
        unreachable!("the loop calls step_with_runtime")
    }

    async fn step_with_runtime(
        &self,
        _: StepId,
        _: Arc<CallOptions>,
        runtime: StepRuntime,
    ) -> mpsc::Receiver<NormalizedEvent> {
        let reply = self.replies.lock().unwrap().pop_front().expect("a reply");
        let failed = matches!(reply, Reply::FormRefused);
        let last = match reply {
            Reply::FormRefused => ProviderControl::Error {
                error: serde_json::from_value(json!({
                    "class": "permanent", "message": "refused form", "status": 400,
                }))
                .unwrap(),
                retries_used: 1,
            },
            Reply::Refused | Reply::Answer | Reply::CreditReports(..) => {
                ProviderControl::Finished {
                    usage: Usage {
                        input_tokens: matches!(reply, Reply::CreditReports(..)).then_some(21),
                        ..Default::default()
                    },
                    finish_reason: match reply {
                        Reply::Refused => FinishReason::ContentFilter,
                        _ => FinishReason::Stop,
                    },
                    retries_used: 1,
                }
            }
        };
        let message = AssistantMessage {
            message_id: MessageId("m".into()),
            content: vec![ContentBlock::Text {
                text: "Words.".into(),
            }],
        };
        let sent = |nth: u32, outcome| {
            let mut attempt = attempt(runtime.first_attempt + nth, outcome);
            if let Reply::CreditReports(first, last) = reply {
                let statement = if nth == 0 { first } else { last };
                attempt.tier_observation = statement.map(|value| {
                    Box::new(AttemptTierObservation {
                        service_tier_used: None,
                        speed_used: None,
                        provider_paid_credits: Some(value),
                    })
                });
                if nth == 1 {
                    attempt.cache_evidence = Some(Box::new(json!({"provider_paid_credits": true})));
                }
            }
            ProviderControl::AttemptFinished { attempt }
        };
        let events = [
            Some(sent(0, AttemptOutcome::HttpError)),
            Some(sent(
                1,
                if failed {
                    AttemptOutcome::HttpError
                } else {
                    AttemptOutcome::Complete
                },
            )),
            (!failed).then_some(ProviderControl::AssistantMessage { message }),
            Some(last),
        ];
        let (tx, rx) = mpsc::channel(4);
        for event in events.into_iter().flatten() {
            tx.try_send(NormalizedEvent::Control(event)).unwrap();
        }
        rx
    }

    fn reports_attempt_evidence(&self) -> bool {
        true
    }

    fn render_config_blob(&self) -> Value {
        serde_json::to_value(broca_provider::families::openai_responses_chatgpt_frozen_config("m"))
            .unwrap()
    }

    fn structured_output_grammar_rejection(&self, _: &broca_protocol::ProviderError) -> bool {
        true
    }

    fn refusal_fallback_model(&self) -> Option<ModelHandle> {
        self.has_fallback
            .then(|| ModelHandle::new("stub", "fallback"))
    }
}

fn attempt(ordinal: u32, outcome: AttemptOutcome) -> ModelAttempt {
    ModelAttempt {
        attempt: ordinal,
        outcome,
        sent_at_ms: Some(NOW),
        ..super::tests::model_attempt(None, false)
    }
}

/// One stored chat.
struct Chat<'a> {
    session: Session<&'a MemoryBackend>,
    parts: MemoryParts,
}

fn address() -> SessionAddr {
    SessionAddr("5e55105e55105e55".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/synthetic".into(),
        harness: "ordinals".into(),
        session: "s1".into(),
    }
}

fn key() -> DeploymentKey {
    DeploymentKey::new(1, &[7; 32]).creating(Cipher::None)
}

impl<'a> Chat<'a> {
    async fn new(backend: &'a MemoryBackend, parts: MemoryParts) -> Self {
        let session = Session::create(backend, address(), triple(), &key(), false)
            .await
            .unwrap();
        Self { session, parts }
    }

    /// Runs the chat's turn on a provider with `replies`: a new one, or the one the chat holds.
    async fn run(&mut self, has_fallback: bool, replies: &[Reply], auth: Option<AuthSelection>) {
        let model = Model {
            replies: Mutex::new(replies.iter().copied().collect()),
            has_fallback,
        };
        let bind = BindIdentity::new("/synthetic", "ordinals", "s1");
        let seams = Seams {
            ordered: None,
            steer_yields: None,
            provider: &model,
            tools: &StubToolPlane::new(),
            bind: bind.clone(),
            out: None,
            cancel: Default::default(),
            stop: Default::default(),
            held: None,
            approval: &broca_core::capability::AllowAll,
            hook_plane: None,
            now_ms: &|| NOW,
            session_address: None,
            compaction_plane: None,
            compaction_session: None,
            compaction_changes: false,
            keep_warm: None,
            account_reports: None,
            max_same_account_wait: Default::default(),
            auth_selection: None,
            step_progress: None,
            accepting_drain: None,
            model_call_ready: None,
            shutdown_seal: None,
            pause_for_auth_at_start: None,
            account_continue: None,
        };
        let finished = if Writer::operations(&self.session).run.is_some() {
            crate::run::resume(&mut self.session, &self.parts, &seams).await
        } else {
            let request: SubmissionRequest = serde_json::from_value(json!({
                "model": {"provider_module_id": "stub", "model_id": "m"},
                "input": [{"role": "user", "content": [{"type": "text", "text": "hello"}]}],
            }))
            .unwrap();
            let mut request = broca_core::RunRequest::from_submission(
                request,
                RunId(RUN.into()),
                bind,
                broca_protocol::SubmissionId(String::new()),
            );
            let control = broca_core::RunControl {
                cancel: Some(Default::default()),
                auth_selection: auth,
                ..Default::default()
            };
            let operations = Writer::operations(&self.session);
            let admission =
                crate::admit::admission(&mut request, &control, &model, operations, Some(NOW))
                    .unwrap();
            crate::run::run(&mut self.session, &mut self.parts, admission, &seams).await
        };
        assert_eq!(finished.unwrap().reason, RunFinishReason::Completed);
        assert!(model.replies.lock().unwrap().is_empty());
    }

    async fn records(&self) -> Vec<Record> {
        let records = self.session.open_log_records().await.unwrap();
        records.into_iter().map(|(_, record)| record).collect()
    }

    async fn ordinals(&self) -> Vec<u32> {
        let records = self.records().await;
        let attempts = records.iter().filter_map(|record| match record {
            Record::Attempt(attempt) => Some(attempt.attempt),
            _ => None,
        });
        attempts.collect()
    }

    /// The chat as the next process finds it when this one ended right after its last request.
    async fn cut_after_its_last_request(self, backend: &'a MemoryBackend) -> Self {
        let mut records = self.records().await;
        let last = records
            .iter()
            .rposition(|record| matches!(record, Record::Attempt(_)))
            .expect("a request was sent");
        records.truncate(last + 1);
        let mut cut = Self::new(backend, self.parts).await;
        cut.session.append(&records, true).await.unwrap();
        cut
    }
}

#[tokio::test]
async fn a_step_sent_again_in_another_form_or_to_a_fallback_counts_its_requests_on() {
    for (has_fallback, first) in [(false, Reply::FormRefused), (true, Reply::Refused)] {
        let (backend, cut) = (MemoryBackend::default(), MemoryBackend::default());
        let mut chat = Chat::new(&backend, MemoryParts::default()).await;
        chat.run(has_fallback, &[first, Reply::Answer], None).await;
        assert_eq!(chat.ordinals().await, [0, 1, 2, 3], "{has_fallback}");

        let mut chat = chat.cut_after_its_last_request(&cut).await;
        chat.run(has_fallback, &[Reply::Answer], None).await;
        assert_eq!(chat.ordinals().await, [0, 1, 2, 3, 4, 5], "{has_fallback}");
    }
}

/// A log of an earlier version can hold the ordinals of a step out of order.
#[test]
fn the_next_ordinal_follows_the_highest_recorded_one() {
    let record = |ordinal| {
        let attempt = attempt(ordinal, AttemptOutcome::HttpError);
        attempt_record(RUN, 1, attempt, &AttemptContext::default()).unwrap()
    };
    let records: Vec<(u64, Record)> = (0..).zip([0, 1, 2, 0].map(record)).collect();
    assert_eq!(next_attempt(&records, RUN, 1), 3);
    assert_eq!(next_attempt(&records, RUN, 2), 0);
}
