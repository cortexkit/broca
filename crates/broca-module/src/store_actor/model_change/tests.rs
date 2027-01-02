use super::*;
use crate::executor::{RunExecutor, StoreRunEnd, StoreRunJob};
use crate::store_actor::tests as fixture;
use broca_core::OutputEvent;
use broca_session_loop::parts::MemoryParts;
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::codec::{Raw, Value as _};
use broca_session_store::keys::Cipher;
use broca_session_store::record::{AccountQuestion, ModelFollow};
use broca_session_store::session::Session;
use broca_session_store::synthetic::{Runs, Shape};
use std::collections::BTreeSet;
use std::sync::Mutex;
use tokio::sync::{mpsc, Semaphore};

mod return_wait;

struct Releases {
    calls: mpsc::UnboundedSender<String>,
    answer: Semaphore,
    released: Mutex<BTreeSet<String>>,
}

#[async_trait::async_trait]
impl RunExecutor for Releases {
    async fn execute_on_store(&self, _: StoreRunJob, _: mpsc::Sender<OutputEvent>) -> StoreRunEnd {
        panic!("the test drives the actor's recovery writes directly");
    }

    async fn release_model_admission(&self, admission_id: &str) -> bool {
        self.calls.send(admission_id.to_owned()).unwrap();
        self.answer.acquire().await.unwrap().forget();
        self.released
            .lock()
            .unwrap()
            .insert(admission_id.to_owned());
        true
    }
}

type Opened = (
    StoreActor<&'static MemoryBackend>,
    &'static MemoryBackend,
    Arc<Releases>,
    mpsc::UnboundedReceiver<String>,
    String,
);

async fn opened() -> Opened {
    opened_with_cipher(Cipher::None).await
}

async fn opened_with_cipher(cipher: Cipher) -> Opened {
    let backend: &'static MemoryBackend = Box::leak(Box::default());
    let (calls, received) = mpsc::unbounded_channel();
    let release = Arc::new(Releases {
        calls,
        answer: Semaphore::new(0),
        released: Mutex::default(),
    });
    let actor = |session| {
        StoreActor::new(
            fixture::bind(),
            session,
            release.clone(),
            Box::new(MemoryParts::default()),
        )
    };
    let mut session = Session::create(
        backend,
        SessionAddr(fixture::ADDR.into()),
        fixture::triple(),
        &fixture::deployment().creating(cipher),
        false,
    )
    .await
    .unwrap();
    let mut runs = Runs::new(&Shape::production(2), 0);
    for mut batch in runs.start("r") {
        for record in &mut batch {
            if let Record::RunStart(start) = record {
                start.model_follow = Some(Box::new(ModelFollow { tier: None }));
            }
        }
        session.append(&batch, true).await.unwrap();
    }
    let id = broca_records::admission_id::second_admission_id("r", 9);
    let mut question: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../broca-session-store/src/record/account_question/account_question.golden.json"
    ))
    .unwrap();
    question["admission"]["params"]["admission_id"] = serde_json::json!(id);
    question["admission"]["params"]["run_id"] = serde_json::json!("r");
    question["admission"]["params"]["request_input_tokens"] = serde_json::json!(100);
    question["admission"]["params"]["card"] = serde_json::json!("never");
    let question = AccountQuestion::read(Raw::Len(question.to_string().as_bytes())).unwrap();
    session
        .append(
            &[Record::ModelChange(Box::new(ModelChange {
                run_id: "r".into(),
                generation: 1,
                step_id: 1,
                attempt: 0,
                at_ms: 10,
                phase: ModelChangePhase::Asked,
                question: Some(Box::new(question)),
                settings: None,
                causes: Vec::new(),
            }))],
            true,
        )
        .await
        .unwrap();
    (actor(session), backend, release, received, id)
}

#[tokio::test]
async fn model_change_release_retries_the_same_admission_after_cut_before_dropped() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (mut actor, backend, routing, mut calls, id) = opened().await;
        actor.release_unstarted_model();
        actor.release_unstarted_model();
        assert_eq!(calls.recv().await.unwrap(), id);
        routing.answer.add_permits(1);
        assert!(released(&mut actor.model_release).await);
        assert_eq!(routing.released.lock().unwrap().len(), 1);
        assert!(calls.try_recv().is_err());
        actor.session.close().await.unwrap();

        let session = Session::load(
            backend,
            SessionAddr(fixture::ADDR.into()),
            &fixture::triple(),
            &fixture::deployment(),
        )
        .await
        .unwrap();
        let mut actor = StoreActor::new(
            fixture::bind(),
            session,
            routing.clone(),
            Box::new(MemoryParts::default()),
        );
        actor.release_unstarted_model();
        assert_eq!(calls.recv().await.unwrap(), id);
        routing.answer.add_permits(1);
        let answered = released(&mut actor.model_release).await;
        actor.model_release_finished(answered).await;
        assert_eq!(
            actor
                .session
                .operations()
                .run
                .as_ref()
                .unwrap()
                .model_change()
                .unwrap()
                .phase,
            ModelChangePhase::Dropped
        );
        actor.release_unstarted_model();
        assert!(actor.model_release.is_none());
        assert_eq!(routing.released.lock().unwrap().len(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn model_change_unanswered_release_does_not_hold_the_run_open() {
    tokio::time::timeout(broca_test_support::EVENT_HANG_GUARD, async {
        let (mut actor, _, routing, mut calls, id) = opened().await;
        let before = actor
            .session
            .operations()
            .run
            .as_ref()
            .unwrap()
            .start
            .as_ref()
            .unwrap()
            .model
            .clone();
        actor.release_unstarted_model();
        assert_eq!(calls.recv().await.unwrap(), id);
        let mut runs = Runs::new(&Shape::production(2), 0);
        let terminal = runs
            .finish("r", 1)
            .into_iter()
            .flatten()
            .find(|record| matches!(record, Record::RunEnd(_)))
            .unwrap();
        actor.append_own(terminal).await.unwrap();
        let run = actor.session.operations().run.as_ref().unwrap();
        assert!(run.finished.is_some());
        assert_eq!(run.start.as_ref().unwrap().model, before);
        assert!(run.model_change().is_none());
        let next = actor.session.next_seq();
        routing.answer.add_permits(1);
        let answered = released(&mut actor.model_release).await;
        actor.model_release_finished(answered).await;
        assert_eq!(actor.session.next_seq(), next);
    })
    .await
    .unwrap();
}
