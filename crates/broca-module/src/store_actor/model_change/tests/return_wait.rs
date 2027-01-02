use super::*;
use crate::executor::{StoreRunError, StoreRunMode};
use broca_protocol::PauseReason;
use broca_session_loop::Writer;
use broca_session_store::record::{Pause, RunSettings};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};

async fn waiting_return(
    cipher: Cipher,
) -> (
    StoreActor<&'static MemoryBackend>,
    &'static MemoryBackend,
    Arc<Releases>,
    String,
) {
    let (mut actor, backend, routing, _, trial_id) = opened_with_cipher(cipher).await;
    let run = actor.session.operations().run.as_ref().unwrap();
    let asked = run.model_change().unwrap().clone();
    let mut model = run.start.as_ref().unwrap().model.clone();
    let old_model = model.model_id.clone();
    model.model_id = "other".into();
    actor
        .append_own(Record::ModelChange(Box::new(ModelChange {
            phase: ModelChangePhase::Sending,
            question: None,
            settings: Some(Box::new(RunSettings {
                model,
                setup: Vec::new(),
                renderer_version: 2,
                render_identity: None,
                context_limit: None,
                service_tier: None,
                auth_selection: None,
                refusal_schedule: None,
                choices: None,
                admission_id: Some(trial_id),
                render_key: broca_session_store::codec::Digest([7; 32]),
            })),
            ..asked.clone()
        })))
        .await
        .unwrap();
    let id = broca_records::admission_id::second_admission_id("r", 10);
    let mut question: Value = serde_json::from_str(include_str!(
        "../../../../../broca-session-store/src/record/account_question/account_question.golden.json"
    )).unwrap();
    question["model"] = json!(old_model);
    question["admission"]["params"]["admission_id"] = json!(id);
    question["admission"]["params"]["run_id"] = json!("r");
    question["admission"]["params"]["request_input_tokens"] = json!(100);
    question["admission"]["params"]["card"] = json!("never");
    let question = AccountQuestion::read(Raw::Len(question.to_string().as_bytes())).unwrap();
    actor.append_own(Record::ModelChange(Box::new(ModelChange {
        phase: ModelChangePhase::Failed,
        question: Some(Box::new(question)),
        causes: vec![json!({"module":"broca","group":"account","code":"account_limit_exhausted","values":{}})],
        ..asked
    }))).await.unwrap();
    (actor, backend, routing, id)
}

fn pause(error: Value) -> Record {
    Record::Pause(Pause {
        run_id: "r".into(),
        reason: PauseReason::AccountLimit,
        ts_ms: Some(50),
        error: Some(error.into()),
        account_limit: None,
        spend_limit: None,
        unsettled: None,
        routing_admission: None,
    })
}

fn wait(id: &str) -> Value {
    json!({"class":"transient","message":"waiting for an account","provider_code":"model_return_wait","resets_at_ms":120000,"admission_id":id})
}

#[tokio::test]
async fn mid_run_model_return_wait_reopens_without_enabling_the_writer() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let (mut actor, backend, routing, id) = waiting_return(cipher).await;
        assert!(actor.current_account_limit().await.unwrap().is_none());
        actor.append_own(pause(wait(&id))).await.unwrap();
        let expected = actor.current_account_limit().await.unwrap().unwrap();
        assert_eq!(expected.resume_not_before_ms, 120_000);
        actor.session.close().await.unwrap();
        let session = Session::load(
            backend,
            SessionAddr(fixture::ADDR.into()),
            &fixture::triple(),
            &fixture::deployment().creating(cipher),
        )
        .await
        .unwrap();
        let reopened = StoreActor::new(
            fixture::bind(),
            session,
            routing,
            Box::new(MemoryParts::default()),
        );
        assert_eq!(
            reopened.current_account_limit().await.unwrap(),
            Some(expected)
        );
    }
}

#[tokio::test]
async fn mid_run_model_return_wait_refuses_missing_or_mismatched_evidence() {
    let (mut actor, _, _, id) = waiting_return(Cipher::None).await;
    for key in ["class", "provider_code", "resets_at_ms", "admission_id"] {
        let mut malformed = wait(&id);
        malformed.as_object_mut().unwrap().remove(key);
        actor.append_own(pause(malformed)).await.unwrap();
        assert!(
            actor.current_account_limit().await.is_err(),
            "missing {key}"
        );
    }
    actor
        .append_own(pause(wait("another admission")))
        .await
        .unwrap();
    assert!(actor.current_account_limit().await.is_err());
}

#[tokio::test]
async fn mid_run_model_return_wait_requires_a_question_and_no_later_step() {
    let (mut actor, _, _, _, id) = opened().await;
    actor.append_own(pause(wait(&id))).await.unwrap();
    assert!(
        actor.current_account_limit().await.is_err(),
        "Asked is not a return"
    );

    let (mut actor, _, _, id) = waiting_return(Cipher::None).await;
    let mut runs = Runs::new(&Shape::production(2), 0);
    let step = runs
        .finish("r", 1)
        .into_iter()
        .flatten()
        .find(|record| matches!(record, Record::StepStart(_)))
        .unwrap();
    actor.append_own(step).await.unwrap();
    actor.append_own(pause(wait(&id))).await.unwrap();
    assert!(
        actor.current_account_limit().await.is_err(),
        "the return already started"
    );
}

struct ReadmissionWake(
    mpsc::UnboundedSender<(StoreRunMode, broca_protocol::ModelHandle, AccountQuestion)>,
);

#[async_trait::async_trait]
impl RunExecutor for ReadmissionWake {
    async fn execute_on_store(
        &self,
        job: StoreRunJob,
        _: mpsc::Sender<OutputEvent>,
    ) -> StoreRunEnd {
        let run = job.writer.operations().run.as_ref().unwrap();
        let question = run
            .pending_model_readmission()
            .unwrap()
            .question
            .as_deref()
            .unwrap();
        self.0
            .send((job.mode, job.req.model, question.clone()))
            .unwrap();
        StoreRunEnd {
            parts: job.parts,
            result: Err(StoreRunError::Loop(broca_session_loop::LoopError::Held)),
        }
    }
}

#[tokio::test]
async fn mid_run_model_return_wait_wakes_the_same_question_after_a_cut() {
    for cipher in [Cipher::None, Cipher::XChaCha20Poly1305] {
        let wake_ms = 120_000;
        let (mut original, backend, _, id) = waiting_return(cipher).await;
        original.append_own(pause(wait(&id))).await.unwrap();
        let run = original.session.operations().run.as_ref().unwrap();
        let model = run.start.as_ref().unwrap().model.clone();
        let question = run
            .pending_model_readmission()
            .unwrap()
            .question
            .as_deref()
            .unwrap()
            .clone();
        let mut cut = backend.power_loss();
        let (calls, mut received) = mpsc::unbounded_channel();
        let executor = Arc::new(ReadmissionWake(calls));
        let clock = Arc::new(AtomicU64::new(wake_ms - 1));
        for copy in 0..2 {
            let backend: &'static MemoryBackend = Box::leak(Box::new(cut));
            let session = Session::load(
                backend,
                SessionAddr(fixture::ADDR.into()),
                &fixture::triple(),
                &fixture::deployment().creating(cipher),
            )
            .await
            .unwrap();
            let mut actor = StoreActor::new(
                fixture::bind(),
                session,
                executor.clone(),
                Box::new(MemoryParts::default()),
            )
            .with_clock(Arc::new({
                let clock = clock.clone();
                move || clock.load(Ordering::Relaxed)
            }));
            let timer = actor.current_account_limit().await.unwrap().unwrap();
            if copy == 0 {
                actor.wake_account_limit(timer.clone()).await.unwrap();
                assert!(actor.run.is_none());
                assert!(received.try_recv().is_err());
                clock.store(wake_ms, Ordering::Relaxed);
            }
            actor.wake_account_limit(timer).await.unwrap();
            let actual =
                tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, received.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(
                actual,
                (StoreRunMode::Resume, model.clone(), question.clone())
            );
            cut = backend.power_loss();
        }
    }
}
