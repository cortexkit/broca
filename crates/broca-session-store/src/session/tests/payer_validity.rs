use futures::{channel::oneshot, poll};

use super::billing_binding::{assert_binding, binding, named_link};
use super::restore_boundary::queued;
use super::session_hold::hold;
use super::{addr, block_on, deployment, event, triple};
use crate::backend::{BackendError, MemoryBackend, SessionBackend};
use crate::keys::Cipher;
use crate::session::{Carry, PayerValidityToken, Session, SessionError, GRACE_MS};

mod backend;
mod records;
use self::backend::{Backend, Boundary};

cipher_tests!(
    payer_validity_is_lazy_and_never_stored,
    payer_validity_lock_revokes_before_io,
    payer_validity_seal_revokes_before_carried_floor,
    payer_validity_unrelated_appends_and_syncs,
    payer_validity_observer_wait,
    payer_validity_collection_head_outcomes,
    payer_validity_feature_head_outcomes,
    payer_validity_writer_loss,
    payer_validity_failed_abort,
);

async fn create<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    Session::create(backend, addr(), triple(), &deployment(cipher), false)
        .await
        .unwrap()
}

async fn linked<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    let mut session = create(backend, cipher).await;
    session.append(&[named_link(false)], false).await.unwrap();
    session
}

async fn load<B: SessionBackend>(backend: B, cipher: Cipher) -> Session<B> {
    Session::load(backend, addr(), &triple(), &deployment(cipher))
        .await
        .unwrap()
}

fn issue<B: SessionBackend>(session: &mut Session<B>) -> PayerValidityToken {
    let token = session.issue_payer_validity_token().expect("linked writer");
    assert!(token.is_valid());
    token
}

fn payer_validity_is_lazy_and_never_stored(cipher: Cipher) {
    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = create(&backend, cipher).await;
        assert!(session.payer_generation.is_none());
        assert!(session.issue_payer_validity_token().is_none());
        session.append(&[queued("ordinary")], false).await.unwrap();
        session
            .append(&[binding(false, None, None, false)], false)
            .await
            .unwrap();
        assert!(session.issue_payer_validity_token().is_none());
        assert!(session.payer_generation.is_none());

        let backend = MemoryBackend::default();
        let mut session = linked(&backend, cipher).await;
        session.append(&[queued("unarmed")], false).await.unwrap();
        assert!(session.payer_generation.is_none());
        let (log, len) = session.open_log();
        let head = backend.read_head(&addr()).await.unwrap();
        let bytes = backend.read_log(&addr(), &log, 0..len).await.unwrap();

        let token = issue(&mut session);
        drop(issue(&mut session));
        assert!(token.is_valid());
        Session::view(&backend, addr(), &triple(), &deployment(cipher))
            .await
            .unwrap();
        assert!(token.is_valid());
        assert_eq!(backend.read_head(&addr()).await.unwrap(), head);
        assert_eq!(backend.log_end(&addr(), &log).await.unwrap(), len);
        assert_eq!(
            backend.read_log(&addr(), &log, 0..len).await.unwrap(),
            bytes
        );
    });
}

fn payer_validity_lock_revokes_before_io(cipher: Cipher) {
    block_on(async {
        for fail in [false, true] {
            let backend = Backend::default();
            let mut session = linked(&backend, cipher).await;
            let initial = load(backend.memory.power_loss(), cipher).await;
            assert_binding(&initial.operations.owner, &named_link(false));
            let token = issue(&mut session);
            let lock = named_link(true);
            let batch = [event("first, unrelated"), lock.clone()];
            let resume = backend.hold(Boundary::Append);
            let mut append = Box::pin(session.append(&batch, false));
            assert!(poll!(append.as_mut()).is_pending());
            assert!(
                !token.is_valid(),
                "the backend has not written the lock yet"
            );
            let still_initial = load(backend.memory.power_loss(), cipher).await;
            assert_binding(&still_initial.operations.owner, &named_link(false));
            if fail {
                backend.memory.fail_once(0);
            }
            resume.send(()).unwrap();
            assert_eq!(append.await.is_err(), fail);
            assert!(session.issue_payer_validity_token().is_none());
            let disk = backend.memory.power_loss();
            let durable = load(&disk, cipher).await;
            assert_binding(&durable.operations.owner, &named_link(!fail));
            assert!(!token.is_valid());
        }
    });
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Outcome {
    Success,
    Error,
    Dropped,
}

const OUTCOMES: [Outcome; 3] = [Outcome::Success, Outcome::Error, Outcome::Dropped];

async fn finish_write<T>(
    write: impl std::future::Future<Output = Result<T, SessionError>>,
    outcome: Outcome,
    backend: &Backend,
    boundary: Boundary,
    token: Option<&PayerValidityToken>,
) {
    let resume = backend.hold(boundary);
    let mut write = Box::pin(write);
    assert!(poll!(write.as_mut()).is_pending());
    if let Some(token) = token {
        assert!(token.is_valid(), "an unrelated write has not failed yet");
    }
    match outcome {
        Outcome::Dropped => drop(write),
        Outcome::Error => {
            backend.memory.fail_once(0);
            resume.send(()).unwrap();
            assert!(matches!(
                write.await,
                Err(SessionError::Backend(BackendError::Io(_)))
            ));
        }
        Outcome::Success => {
            resume.send(()).unwrap();
            assert!(write.await.is_ok());
        }
    }
    if let Some(token) = token {
        assert_eq!(token.is_valid(), outcome == Outcome::Success);
    }
}

fn payer_validity_unrelated_appends_and_syncs(cipher: Cipher) {
    block_on(async {
        for outcome in OUTCOMES {
            for sync in [false, true] {
                let backend = Backend::default();
                let mut session = linked(&backend, cipher).await;
                let token = issue(&mut session);
                if sync {
                    session.append(&[queued("queued")], false).await.unwrap();
                    assert!(session.unsynced());
                    assert!(token.is_valid());
                    finish_write(
                        session.sync(),
                        outcome,
                        &backend,
                        Boundary::Append,
                        Some(&token),
                    )
                    .await;
                } else {
                    finish_write(
                        session.append(&[queued("queued")], false),
                        outcome,
                        &backend,
                        Boundary::Append,
                        Some(&token),
                    )
                    .await;
                }
                assert_eq!(session.poisoned(), outcome != Outcome::Success);
                assert_eq!(
                    session.issue_payer_validity_token().is_some(),
                    outcome == Outcome::Success
                );
            }
        }
    });
}

fn payer_validity_observer_wait(cipher: Cipher) {
    block_on(async {
        for cancel in [false, true] {
            for sync in [false, true] {
                let backend = MemoryBackend::default();
                let mut session = linked(&backend, cipher).await;
                if sync {
                    session
                        .append(&[queued("before sync")], false)
                        .await
                        .unwrap();
                }
                let token = issue(&mut session);
                let waits = session.append_waits();
                let (resume, wait) = oneshot::channel();
                let mut wait = Some(wait);
                session.observe_appends(Box::new(move |_| {
                    let wait = wait.take().unwrap();
                    waits.push(Box::pin(async move { wait.await.unwrap() }));
                }));
                let batch = [queued("during append")];
                let mut write = Box::pin(async {
                    if sync {
                        session.sync().await
                    } else {
                        session.append(&batch, false).await.map(|_| ())
                    }
                });
                assert!(poll!(write.as_mut()).is_pending());
                assert!(token.is_valid(), "the observer has not failed yet");
                if cancel {
                    drop(write);
                    assert!(resume.is_canceled());
                } else {
                    resume.send(()).unwrap();
                    write.await.unwrap();
                }
                assert_eq!(session.poisoned(), cancel);
                assert_eq!(token.is_valid(), !cancel);
            }
        }
    });
}

fn payer_validity_collection_head_outcomes(cipher: Cipher) {
    block_on(async {
        for issued in [false, true] {
            for outcome in OUTCOMES {
                let backend = Backend::default();
                let mut session = linked(&backend, cipher).await;
                session.seal(None, 1).await.unwrap();
                let token = issued.then(|| issue(&mut session));
                let now = GRACE_MS + 2;
                finish_write(
                    session.collect(now),
                    outcome,
                    &backend,
                    Boundary::Head,
                    token.as_ref(),
                )
                .await;
                assert!(!session.poisoned());
                assert_eq!(
                    session.issue_payer_validity_token().is_some(),
                    outcome == Outcome::Success
                );
                session
                    .append(&[queued("still usable")], false)
                    .await
                    .unwrap();
                assert_eq!(
                    session.collect(now).await.unwrap(),
                    usize::from(outcome != Outcome::Success)
                );
                assert_eq!(session.head().pending.len(), 0);
                assert_eq!(
                    session.issue_payer_validity_token().is_some(),
                    outcome == Outcome::Success,
                    "successful IO does not clear an uncertain head write"
                );
                session.close().await.unwrap();
                issue(&mut load(&backend, cipher).await);
                assert!(token.is_none_or(|token| !token.is_valid()));
            }
        }

        // The backend can also commit a head and lose its reply, instead of refusing the write.
        let backend = Backend::default();
        let mut session = linked(&backend, cipher).await;
        session.seal(None, 1).await.unwrap();
        let token = issue(&mut session);
        backend.memory.lose_head_reply();
        session.collect(GRACE_MS + 2).await.unwrap_err();
        assert!(!token.is_valid());
        assert!(!session.poisoned());
        assert!(session.issue_payer_validity_token().is_none());
        assert!(matches!(
            session.append(&[queued("stale writer")], false).await,
            Err(SessionError::Backend(BackendError::Fenced))
        ));
        drop(session);
        issue(&mut load(&backend, cipher).await);
    });
}

fn payer_validity_feature_head_outcomes(cipher: Cipher) {
    use broca_records::floor::SESSION_HOLD_FEATURE;

    block_on(async {
        for outcome in OUTCOMES {
            let backend = Backend::default();
            let mut session = linked(&backend, cipher).await;
            let token = issue(&mut session);
            finish_write(
                session.require_record_feature(SESSION_HOLD_FEATURE),
                outcome,
                &backend,
                Boundary::Head,
                Some(&token),
            )
            .await;
            assert!(!session.poisoned());
            assert_eq!(
                session.head().names(SESSION_HOLD_FEATURE),
                outcome == Outcome::Success
            );
            assert_eq!(
                session.issue_payer_validity_token().is_some(),
                outcome == Outcome::Success
            );
            session.close().await.unwrap();
            issue(&mut load(&backend, cipher).await);
            assert!(!token.is_valid());
        }
    });
}

fn payer_validity_writer_loss(cipher: Cipher) {
    block_on(async {
        let backend = Backend::default();
        let mut session = linked(&backend, cipher).await;
        let token = issue(&mut session);
        let resume = backend.hold(Boundary::Append);
        let mut close = Box::pin(session.close());
        assert!(poll!(close.as_mut()).is_pending());
        assert!(!token.is_valid(), "close has not written its claim yet");
        resume.send(()).unwrap();
        close.await.unwrap();

        let mut session = load(&backend, cipher).await;
        let reopened = issue(&mut session);
        assert!(!token.is_valid());
        let replacement = Backend::with_memory(backend.memory.snapshot());
        session.replace_with(load(&replacement, cipher).await);
        assert!(!reopened.is_valid());
        let replaced = issue(&mut session);
        drop(session);
        assert!(!replaced.is_valid());

        let mut session = load(&replacement, cipher).await;
        let token = issue(&mut session);
        let resume = replacement.hold(Boundary::Discard);
        let mut discard = Box::pin(session.discard());
        assert!(poll!(discard.as_mut()).is_pending());
        assert!(!token.is_valid(), "discard has not deleted the head yet");
        resume.send(()).unwrap();
        discard.await.unwrap();
        assert!(replacement
            .memory
            .read_head(&addr())
            .await
            .unwrap()
            .is_none());
    });
}

fn payer_validity_failed_abort(cipher: Cipher) {
    use crate::codec::Id128;
    use crate::record::{ChangeIntent, ChangeKind, Record};

    block_on(async {
        let backend = MemoryBackend::default();
        let mut session = linked(&backend, cipher).await;
        let token = issue(&mut session);
        let change = Id128([14; 16]);
        session
            .append(
                &[Record::ChangeIntent(ChangeIntent {
                    change,
                    kind: ChangeKind::LedgerSeal,
                    cut: None,
                })],
                true,
            )
            .await
            .unwrap();
        assert!(session.issue_payer_validity_token().is_none());
        assert!(!token.is_valid());
        backend.fail_once(0);
        session.abort(change).await;
        assert!(session.poisoned());
        assert!(session.issue_payer_validity_token().is_none());
        drop(session);
        let mut session = load(&backend, cipher).await;
        assert!(session.operations.open_change.is_none());
        issue(&mut session);
        assert!(!token.is_valid());
    });
}

fn payer_validity_seal_revokes_before_carried_floor(cipher: Cipher) {
    use broca_records::floor::SESSION_HOLD_FEATURE;
    use broca_test_support::EVENT_HANG_GUARD;

    let backend = Backend::default();
    let (mut session, token) = block_on(async {
        let mut session = linked(&backend, cipher).await;
        assert!(!session.head().names(SESSION_HOLD_FEATURE));
        let before = issue(&mut session);
        session.seal(None, 1).await.unwrap();
        assert!(!before.is_valid());
        assert_binding(&session.operations.owner, &named_link(false));
        let token = issue(&mut session);
        (session, token)
    });
    let (reached, at_floor) = std::sync::mpsc::channel();
    let (resume, wait) = std::sync::mpsc::channel();
    backend.observe_floor(move |features| {
        assert_eq!(features, [SESSION_HOLD_FEATURE]);
        reached.send(()).unwrap();
        wait.recv_timeout(EVENT_HANG_GUARD).unwrap();
    });
    std::thread::scope(|scope| {
        let seal = scope.spawn(|| {
            block_on(session.seal_carrying(
                None,
                &Carry {
                    records: &[hold(true, 1, None, 2)],
                    ..Carry::default()
                },
                2,
            ))
            .unwrap();
        });
        at_floor.recv_timeout(EVENT_HANG_GUARD).unwrap();
        let revoked_at_floor = !token.is_valid();
        resume.send(()).unwrap();
        seal.join().unwrap();
        assert!(revoked_at_floor, "the floor write preceded the revocation");
    });
    assert!(session.head().names(SESSION_HOLD_FEATURE));
    assert!(session.operations.session_hold().unwrap().on);
    assert_binding(&session.operations.owner, &named_link(false));
}
