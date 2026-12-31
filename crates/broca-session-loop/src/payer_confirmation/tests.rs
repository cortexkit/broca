use std::future::{poll_fn, Future};
use std::pin::Pin;
use std::task::Poll;
use std::time::Duration;

use broca_protocol::{BindPrincipal, ModelHandle, SessionScope};
use broca_session_store::backend::{MemoryBackend, SessionAddr};
use broca_session_store::keys::{Cipher, DeploymentKey};
use broca_session_store::record::{Record, RunStart};
use broca_session_store::session::Session;
use serde_json::{json, Value};

use super::*;
use crate::shared::{Request, RunLink};

fn addr() -> SessionAddr {
    SessionAddr("payer-confirmation-test".into())
}

fn triple() -> SessionTriple {
    SessionTriple {
        project_root: "/fixture".into(),
        harness: "broca".into(),
        session: "session".into(),
    }
}

async fn create<'a>(backend: &'a MemoryBackend, key: &DeploymentKey) -> Session<&'a MemoryBackend> {
    Session::create(backend, addr(), triple(), key, false)
        .await
        .unwrap()
}

fn key() -> DeploymentKey {
    DeploymentKey::new(1, &[5; 32])
}

fn binding() -> BillingBinding {
    BillingBinding::initial(true, Some("agent".into()), Some("project".into()), 0).unwrap()
}

fn scope(epoch: u64) -> Value {
    serde_json::to_value(SessionScope {
        owner: BindPrincipal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        scope_ref: "fixture-scope".into(),
        scope_epoch: epoch,
        flow_id: None,
        sender: None,
        agent_id: None,
        run_id: None,
        agent_id_frozen: false,
    })
    .unwrap()
}

fn start(run_id: &str, scope: Value) -> Record {
    Record::RunStart(Box::new(RunStart {
        run_id: run_id.into(),
        model: ModelHandle::new("fixture", "model"),
        setup: vec![],
        renderer_version: 1,
        submission_id: None,
        send_id: None,
        request_identity_digest: None,
        ts_ms: None,
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: Some(scope),
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded: None,
        refusal_schedule: None,
        imported_ids: None,
        message_marks: None,
        named_speaker: None,
        kept_notice: None,
        render_identity: None,
        model_follow: None,
        refuse_spend_limit: None,
    }))
}

fn permit(session: &Session<&MemoryBackend>) -> PayerPermit {
    PayerPermit {
        triple: triple(),
        session_id: session.head().session_id,
        recorded_scope: session.operations.owner.scope.clone(),
        payer: BillingOwner::from_stamp(Some("agent"), None, Some("project"), true),
        deadline: Instant::now() + Duration::from_secs(60),
    }
}

async fn poll_once<F: Future + ?Sized>(mut future: Pin<&mut F>) -> Poll<F::Output> {
    poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

async fn next(link: &mut RunLink) -> Request {
    match poll_once(std::pin::pin!(link.next())).await {
        Poll::Ready(Some(request)) => request,
        _ => panic!("the writer did not enqueue its request"),
    }
}

async fn bind(session: &mut Session<&MemoryBackend>) -> BillingBinding {
    let binding = binding();
    Writer::append(session, &[Record::BillingBinding(binding.clone())], true)
        .await
        .unwrap();
    binding
}

#[tokio::test]
async fn billing_binding_is_durable_through_both_store_writer_paths() {
    for cipher in Cipher::ALL {
        for with_media in [false, true] {
            let backend = MemoryBackend::default();
            let key = key().creating(cipher);
            let mut session = create(&backend, &key).await;
            let binding = binding();
            let batch = [Record::BillingBinding(binding.clone())];
            if with_media {
                Writer::append_input_media(&mut session, &batch, vec![], false)
                    .await
                    .unwrap();
            } else {
                Writer::append(&mut session, &batch, false).await.unwrap();
            }

            // Read only what would survive loss of unsynced bytes, without closing the writer.
            let power_loss = backend.power_loss();
            let reopened = Session::load(&power_loss, addr(), &triple(), &key)
                .await
                .unwrap();
            assert_eq!(
                reopened.writer_snapshot().await.unwrap().binding,
                Some(binding),
                "{cipher:?}, append_input_media={with_media}"
            );
        }
    }
}

#[tokio::test]
async fn snapshot_preserves_an_unreadable_scope_and_lock_without_writing_or_syncing() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, &key()).await;
    let empty = session.writer_snapshot().await.unwrap();
    assert_eq!(empty.triple, triple());
    assert_eq!(empty.session_id, session.head().session_id);
    assert_eq!(empty.recorded_scope, None);
    assert_eq!(empty.binding, None);
    assert!(session.payer_confirmation().is_none());

    let lock = bind(&mut session).await.locked_copy().unwrap();
    Writer::append(&mut session, &[Record::BillingBinding(lock.clone())], true)
        .await
        .unwrap();
    let raw = json!(["not a session scope"]);
    Writer::append(&mut session, &[start("scoped", raw.clone())], false)
        .await
        .unwrap();
    assert!(session.unsynced());
    let before = (session.next_seq(), session.open_log());
    let snapshot = session.writer_snapshot().await.unwrap();
    assert_eq!(snapshot.binding, Some(lock));
    assert_eq!(snapshot.recorded_scope, Some(raw));
    assert_eq!((session.next_seq(), session.open_log()), before);
    assert!(session.unsynced());
}

#[tokio::test]
async fn snapshot_and_confirmation_fail_on_a_poisoned_real_writer() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, &key()).await;
    bind(&mut session).await;
    let permit = permit(&session);
    backend.fail_once(0);
    assert!(
        Writer::append(&mut session, &[start("fails", scope(1))], true)
            .await
            .is_err()
    );
    assert!(matches!(
        session.writer_snapshot().await,
        Err(SessionError::Poisoned)
    ));

    let (writer, mut link) = ActorWriter::new(&session, None);
    let requester = async {
        assert!(matches!(
            writer.writer_snapshot().await,
            Err(SessionError::Poisoned)
        ));
        writer.confirm_payer(&permit).await.err()
    };
    let (refusal, ()) = tokio::join!(requester, async {
        for _ in 0..2 {
            let request = link.next().await.unwrap();
            link.serve(&mut session, request).await;
        }
    });
    assert_eq!(refusal, Some(ConfirmationRefusal::Poisoned));
}

#[tokio::test]
async fn actor_snapshot_and_confirmation_see_a_lock_missing_from_the_runs_fold() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, &key()).await;
    let lock = bind(&mut session).await.locked_copy().unwrap();
    let permit = permit(&session);
    let (writer, mut link) = ActorWriter::new(&session, None);
    let records = [Record::BillingBinding(lock.clone())];
    let first = Writer::append(&mut session, &records, true).await.unwrap();
    link.note_own(first, &records);
    let before = session.next_seq();
    assert!(!writer
        .operations()
        .owner
        .billing_binding()
        .unwrap()
        .changed());

    let requester = async {
        let snapshot = writer.writer_snapshot().await.unwrap();
        assert_eq!(snapshot.binding, Some(lock));
        writer.confirm_payer(&permit).await.err()
    };
    let (refusal, ()) = tokio::join!(requester, async {
        for _ in 0..2 {
            let request = link.next().await.unwrap();
            link.serve(&mut session, request).await;
        }
    });
    assert_eq!(refusal, Some(ConfirmationRefusal::Changed));
    assert_eq!(session.next_seq(), before);
}

#[tokio::test]
async fn held_confirmation_orders_a_queued_lock_and_releases_on_cancellation() {
    for cancel_before_receipt in [false, true] {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, &key()).await;
        let lock = bind(&mut session).await.locked_copy().unwrap();
        let permit = permit(&session);
        let (mut writer, mut link) = ActorWriter::new(&session, None);
        let mut confirmation = writer.payer_confirmation().unwrap().confirm_payer(&permit);
        assert!(poll_once(confirmation.as_mut()).await.is_pending());
        let request = next(&mut link).await;
        let mut serve = Box::pin(link.serve(&mut session, request));
        // The reply has been sent but the actor cannot advance to the next request.
        assert!(poll_once(serve.as_mut()).await.is_pending());
        let guard = if cancel_before_receipt {
            None
        } else {
            match poll_once(confirmation.as_mut()).await {
                Poll::Ready(Ok(guard)) => Some(guard),
                _ => panic!("the unchanged session must confirm"),
            }
        };
        drop(confirmation);
        let records = [Record::BillingBinding(lock.clone())];
        let mut append = Box::pin(writer.append(&records, false));
        assert!(poll_once(append.as_mut()).await.is_pending());
        if guard.is_some() {
            assert!(poll_once(serve.as_mut()).await.is_pending());
        }
        drop(guard);
        assert!(poll_once(serve.as_mut()).await.is_ready());
        drop(serve);
        assert!(!session
            .operations
            .owner
            .billing_binding()
            .unwrap()
            .changed());

        let request = next(&mut link).await;
        assert!(matches!(request, Request::Append { barrier: true, .. }));
        link.serve(&mut session, request).await;
        append.await.unwrap();
        assert_eq!(session.writer_snapshot().await.unwrap().binding, Some(lock));
    }
}

#[tokio::test(start_paused = true)]
async fn confirmation_checks_expiry_after_receiving_the_actors_answer() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, &key()).await;
    bind(&mut session).await;
    let permit = permit(&session);
    let (writer, mut link) = ActorWriter::new(&session, None);
    let mut confirmation = writer.confirm_payer(&permit);
    assert!(poll_once(confirmation.as_mut()).await.is_pending());
    let request = next(&mut link).await;
    let mut serve = Box::pin(link.serve(&mut session, request));
    assert!(poll_once(serve.as_mut()).await.is_pending());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert!(matches!(
        poll_once(confirmation.as_mut()).await,
        Poll::Ready(Err(ConfirmationRefusal::Expired))
    ));
    assert!(poll_once(serve.as_mut()).await.is_ready());
}

#[tokio::test]
async fn confirmation_needs_the_exact_scope_read_by_the_decision() {
    for already_scoped in [false, true] {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, &key()).await;
        let binding = bind(&mut session).await;
        if already_scoped {
            Writer::append(&mut session, &[start("original", scope(1))], true)
                .await
                .unwrap();
        }
        let permit = permit(&session);
        let (writer, mut link) = ActorWriter::new(&session, None);
        let (unchanged, ()) = tokio::join!(
            async { writer.confirm_payer(&permit).await.map(drop) },
            async {
                let request = link.next().await.unwrap();
                link.serve(&mut session, request).await;
            }
        );
        assert_eq!(unchanged, Ok(()));

        let records = [start("newer", scope(2))];
        let first = Writer::append(&mut session, &records, true).await.unwrap();
        link.note_own(first, &records);
        let (changed, ()) = tokio::join!(
            async { writer.confirm_payer(&permit).await.map(drop) },
            async {
                let request = link.next().await.unwrap();
                link.serve(&mut session, request).await;
            }
        );
        assert_eq!(changed, Err(ConfirmationRefusal::Mismatch));
        assert_eq!(
            session.writer_snapshot().await.unwrap().binding,
            Some(binding)
        );
    }
}

#[tokio::test]
async fn confirmation_checks_each_address_member_and_the_exact_payer() {
    let backend = MemoryBackend::default();
    let mut session = create(&backend, &key()).await;
    bind(&mut session).await;
    let permit = permit(&session);
    let mut snapshot = session.writer_snapshot().await.unwrap();
    assert_eq!(permit.check(&snapshot), Ok(()));
    let members: [fn(&mut SessionTriple) -> &mut String; 3] = [
        |triple: &mut SessionTriple| &mut triple.project_root,
        |triple: &mut SessionTriple| &mut triple.harness,
        |triple: &mut SessionTriple| &mut triple.session,
    ];
    for member in members {
        member(&mut snapshot.triple).push('2');
        assert_eq!(permit.check(&snapshot), Err(ConfirmationRefusal::Mismatch));
        snapshot.triple = triple();
    }
    snapshot.session_id.0[0] ^= 1;
    assert_eq!(permit.check(&snapshot), Err(ConfirmationRefusal::Mismatch));
    snapshot.session_id = session.head().session_id;

    for (linked, agent, project) in [
        (false, "agent", "project"),
        (true, "agent2", "project"),
        (true, "agent", "project2"),
    ] {
        snapshot.binding = Some(
            BillingBinding::initial(linked, Some(agent.into()), Some(project.into()), 0).unwrap(),
        );
        assert_eq!(permit.check(&snapshot), Err(ConfirmationRefusal::Mismatch));
    }
    snapshot.binding = None;
    assert_eq!(permit.check(&snapshot), Err(ConfirmationRefusal::Mismatch));
    let (writer, link) = ActorWriter::new(&session, None);
    drop(link);
    assert_eq!(
        writer.confirm_payer(&permit).await.err(),
        Some(ConfirmationRefusal::Unavailable)
    );
}
