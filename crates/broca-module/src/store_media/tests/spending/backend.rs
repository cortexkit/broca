use super::*;
use broca_session_store::backend::{SessionAddr, Version};
use broca_session_store::codec::Id128;
use std::ops::Range;
use std::sync::Mutex;
use tokio::sync::oneshot;

type AppendGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[derive(Default)]
pub(crate) struct FaultBackend {
    inner: MemoryBackend,
    get_fault: Mutex<Option<BackendError>>,
    read_fault: Mutex<Option<BackendError>>,
    gate: Mutex<Option<AppendGate>>,
}

impl FaultBackend {
    #[cfg(feature = "test-clock")]
    pub(crate) fn over(inner: MemoryBackend) -> Self {
        Self {
            inner,
            ..Self::default()
        }
    }

    pub(crate) fn fail_object_read(&self, error: BackendError) {
        *self.get_fault.lock().unwrap() = Some(error);
    }

    #[cfg(feature = "test-clock")]
    pub(crate) fn fail_log_read(&self, error: BackendError) {
        *self.read_fault.lock().unwrap() = Some(error);
    }
}

impl SessionBackend for FaultBackend {
    fn require_features(&self, features: &[&str]) -> Result<(), BackendError> {
        self.inner.require_features(features)
    }

    async fn read_head(&self, s: &SessionAddr) -> Result<Option<(Vec<u8>, Version)>, BackendError> {
        self.inner.read_head(s).await
    }

    async fn write_head(
        &self,
        s: &SessionAddr,
        head: &[u8],
        expected: Option<Version>,
        next: Version,
    ) -> Result<Version, BackendError> {
        self.inner.write_head(s, head, expected, next).await
    }

    async fn create_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.create_log(s, log, at).await
    }

    async fn read_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        range: Range<u64>,
    ) -> Result<Vec<u8>, BackendError> {
        if let Some(error) = self.read_fault.lock().unwrap().take() {
            return Err(error);
        }
        self.inner.read_log(s, log, range).await
    }

    async fn log_end(&self, s: &SessionAddr, log: &Id128) -> Result<u64, BackendError> {
        self.inner.log_end(s, log).await
    }

    async fn append_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        bytes: &[u8],
        expected_end: u64,
        at: Version,
        barrier: bool,
    ) -> Result<u64, BackendError> {
        let gate = self.gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.send(()).unwrap();
            release.await.unwrap();
        }
        self.inner
            .append_log(s, log, bytes, expected_end, at, barrier)
            .await
    }

    async fn truncate_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        to: u64,
        expected_end: u64,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.truncate_log(s, log, to, expected_end, at).await
    }

    async fn delete_log(
        &self,
        s: &SessionAddr,
        log: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.delete_log(s, log, at).await
    }

    async fn put_object(
        &self,
        s: &SessionAddr,
        name: &str,
        bytes: &[u8],
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.put_object(s, name, bytes, at).await
    }

    async fn sync_objects(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.sync_objects(s, change, at).await
    }

    async fn get_object(
        &self,
        s: &SessionAddr,
        name: &str,
    ) -> Result<Option<Vec<u8>>, BackendError> {
        if let Some(error) = self.get_fault.lock().unwrap().take() {
            return Err(error);
        }
        self.inner.get_object(s, name).await
    }

    async fn delete_object(
        &self,
        s: &SessionAddr,
        name: &str,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.delete_object(s, name, at).await
    }

    async fn delete_change(
        &self,
        s: &SessionAddr,
        change: &Id128,
        at: Version,
    ) -> Result<(), BackendError> {
        self.inner.delete_change(s, change, at).await
    }

    async fn delete_session(&self, s: &SessionAddr, at: Version) -> Result<(), BackendError> {
        self.inner.delete_session(s, at).await
    }

    async fn put_setup(&self, name: &str, bytes: &[u8]) -> Result<(), BackendError> {
        self.inner.put_setup(name, bytes).await
    }

    async fn get_setup(&self, name: &str) -> Result<Option<Vec<u8>>, BackendError> {
        self.inner.get_setup(name).await
    }

    async fn list_setup(&self) -> Result<Vec<String>, BackendError> {
        self.inner.list_setup().await
    }
}

#[tokio::test]
async fn spending_terminal_reads_the_pause_beyond_the_kept_window_and_classifies_read_faults() {
    for (error, class) in [
        (
            BackendError::Io(std::io::Error::other("backend fault named corrupt")),
            Class::Transient,
        ),
        (
            BackendError::Corrupt("backend fault named I/O"),
            Class::Permanent,
        ),
    ] {
        let mut cards = Cards::new();
        cards.controller.startup_barrier().await.unwrap();
        let backend = FaultBackend::default();
        let mut writer = Boundary::new(&backend, Cipher::None, addr()).await;
        writer.start().await;
        writer.pause().await;
        let pause_at = writer.session.next_seq() - 1;
        writer.session.seal(None, 1_000).await.unwrap();
        drop(writer);
        let session = Session::load(&backend, addr(), &spending_triple(), &deployment())
            .await
            .unwrap();
        assert!(session
            .kept_from(pause_at)
            .into_iter()
            .flatten()
            .all(|(seq, record)| seq != pause_at || !matches!(record, Record::Pause(_))));
        let mut writer = Boundary::over(session);
        let at = writer.session.next_seq();
        let expected = writer.expected(at, owner());
        backend.fail_object_read(error);
        refused(
            writer
                .writer(&cards)
                .append(&[end(RUN)], true)
                .await
                .unwrap_err(),
        );
        assert!(backend.get_fault.lock().unwrap().is_none());
        assert!(matches!(
            writer.disposition(Outcome::Refused(class)).question,
            Question::Unread
        ));
        assert_eq!(writer.session.next_seq(), at);
        assert!(!writer.session.poisoned());
        cards.assert_empty().await;

        writer.state.begin_dispatch();
        writer
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap();
        let (stop, task) = cards.drive();
        cards.sent(&expected).await;
        stop.cancel();
        tokio::time::timeout(EVENT_HANG_GUARD, task)
            .await
            .unwrap()
            .unwrap();
        assert!(cards.sends.try_recv().is_err());
    }
}

#[tokio::test]
async fn spending_terminal_opening_waits_for_the_matching_end_before_withdrawing() {
    for cipher in Cipher::ALL {
        let mut cards = Cards::new();
        cards.controller.startup_barrier().await.unwrap();
        let backend = FaultBackend::default();
        let mut boundary = Boundary::new(&backend, cipher, addr()).await;
        let first = boundary.session.next_seq();
        let request = broca_records::admission_id::second_admission_id(RUN, 17);
        let mut records = [start(RUN, vec![]), end(RUN)];
        let [Record::RunStart(opening), Record::RunEnd(closing)] = &mut records else {
            unreachable!()
        };
        opening.origin = Some(serde_json::json!({"kind": "fresh"}));
        opening.run_choices = Some(serde_json::json!({
            "record": {"abandoned_routing_admission": request}
        }));
        closing.reason = RunFinishReason::Cancelled;
        // A start alone is not proof of an abandoned question. The prepared
        // row must precede the log write but cannot authorize a send yet.
        let (entered, reached) = oneshot::channel();
        let (release, permit) = oneshot::channel();
        *backend.gate.lock().unwrap() = Some((entered, permit));
        let (stop, driver) = cards.drive();
        let mut writer = boundary.writer(&cards);
        let (result, expected) = tokio::time::timeout(EVENT_HANG_GUARD, async {
            tokio::join!(writer.append(&records, true), async {
                reached.await.unwrap();
                let prepared = cards.rows(RowState::Prepared).await;
                let [ListedWithdrawal::Prepared(row)] = prepared.as_slice() else {
                    panic!("expected one prepared withdrawal before the opening append")
                };
                assert!(matches!(row.target(), Target::Routing));
                assert_eq!(row.run().0, RUN);
                assert_eq!(row.request_id(), request);
                assert_eq!(
                    row.end(),
                    End::Run {
                        terminal_sequence: first + 1
                    }
                );
                assert!(cards.rows(RowState::Ready).await.is_empty());
                assert!(cards.sends.try_recv().is_err());
                release.send(()).unwrap();
                row.clone()
            })
        })
        .await
        .unwrap();
        assert_eq!(result.unwrap(), first);
        cards.sent(&expected).await;
        let saved = Session::view(
            backend.inner.power_loss(),
            addr(),
            &spending_triple(),
            &deployment(),
        )
        .await
        .unwrap();
        let run = saved.operations.run.as_ref().unwrap();
        assert_eq!(run.finished, Some(RunFinishReason::Cancelled));
        assert_eq!(
            run.start.as_ref().unwrap().abandoned_routing_admission(),
            Some(request.as_str())
        );
        stop.cancel();
        tokio::time::timeout(EVENT_HANG_GUARD, driver)
            .await
            .unwrap()
            .unwrap();
        assert!(cards.sends.try_recv().is_err());
    }
}

#[tokio::test]
async fn spending_terminal_transport_cannot_start_while_the_log_append_is_blocked() {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let backend = FaultBackend::default();
    let mut writer = Boundary::new(&backend, Cipher::None, addr()).await;
    writer.start().await;
    writer.pause().await;
    let cancel = Record::CancelRequest(broca_session_store::record::CancelRequest {
        run_id: RUN.into(),
        at: broca_session_store::record::CancelPoint::StepBoundary,
        reason: None,
    });
    writer.session.append(&[cancel], true).await.unwrap();
    let first = writer.session.next_seq();
    let mut cancelled = end(RUN);
    let Record::RunEnd(end) = &mut cancelled else {
        unreachable!()
    };
    end.reason = RunFinishReason::Cancelled;
    end.interrupt_reason = Some("original-local-interrupt".into());
    let expected = writer.expected(first, owner());
    let (stop, task) = cards.drive();
    let (entered, reached) = oneshot::channel();
    let (release, permit) = oneshot::channel();
    *backend.gate.lock().unwrap() = Some((entered, permit));
    let close = [cancelled];
    let mut appends = writer.writer(&cards);
    let (result, ()) = tokio::time::timeout(EVENT_HANG_GUARD, async {
        tokio::join!(appends.append(&close, true), async {
            reached.await.unwrap();
            assert_eq!(
                cards.rows(RowState::Prepared).await,
                [ListedWithdrawal::Prepared(expected.clone())]
            );
            assert!(cards.rows(RowState::Ready).await.is_empty());
            let view = Session::view(
                backend.inner.power_loss(),
                addr(),
                &spending_triple(),
                &deployment(),
            )
            .await
            .unwrap();
            assert!(view.operations.run.as_ref().unwrap().finished.is_none());
            release.send(()).unwrap();
        })
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap(), first);
    cards.sent(&expected).await;
    let view = Session::view(
        backend.inner.power_loss(),
        addr(),
        &spending_triple(),
        &deployment(),
    )
    .await
    .unwrap();
    assert_eq!(
        view.operations.run.as_ref().unwrap().finished,
        Some(RunFinishReason::Cancelled)
    );
    stop.cancel();
    tokio::time::timeout(EVENT_HANG_GUARD, task)
        .await
        .unwrap()
        .unwrap();
    assert!(cards.sends.try_recv().is_err());
}

#[tokio::test]
async fn spending_terminal_reopened_writer_takes_over_the_same_prepared_identity() {
    let mut cards = Cards::new();
    cards.controller.startup_barrier().await.unwrap();
    let backend = FaultBackend::default();
    let mut first = Boundary::new(&backend, Cipher::None, addr()).await;
    first.start().await;
    first.pause().await;
    let n = first.session.next_seq();
    let identity = first.expected(n + 1, owner());
    let (entered, reached) = oneshot::channel();
    let (release, permit) = oneshot::channel();
    *backend.gate.lock().unwrap() = Some((entered, permit));
    let records = [resumed(n - 1), end(RUN)];
    let mut writer = first.writer(&cards);
    let (first_result, second) = tokio::time::timeout(EVENT_HANG_GUARD, async {
        tokio::join!(writer.append(&records, true), async {
            reached.await.unwrap();
            assert_eq!(
                cards.rows(RowState::Prepared).await,
                [ListedWithdrawal::Prepared(identity.clone())]
            );
            let session = Session::load(&backend, addr(), &spending_triple(), &deployment())
                .await
                .unwrap();
            let mut second = Boundary::over(session);
            assert_eq!(second.session.next_seq(), n + 1);
            assert_eq!(second.expected(n + 1, owner()), identity);
            assert_eq!(
                second
                    .writer(&cards)
                    .append(&[end(RUN)], true)
                    .await
                    .unwrap(),
                n + 1
            );
            release.send(()).unwrap();
            second
        })
    })
    .await
    .unwrap();
    assert!(matches!(
        first_result,
        Err(SessionError::Backend(BackendError::Fenced))
    ));
    first.disposition(Outcome::Uncertain);
    assert_eq!(
        cards.rows(RowState::Prepared).await,
        [ListedWithdrawal::Prepared(identity.clone())]
    );
    let written = second.session.records_from(n).await.unwrap();
    assert!(matches!(
        written.as_slice(),
        [(_, Record::WriterOpened(_)), (_, Record::RunEnd(_))]
    ));
    let (stop, driver) = cards.drive();
    cards.sent(&identity).await;
    stop.cancel();
    driver.await.unwrap();
    assert!(cards.sends.try_recv().is_err());
}

#[tokio::test]
async fn spending_terminal_reopened_question_free_end_cannot_confirm_timed_out_pause() {
    let mut cards = Cards::with_production_deadline();
    cards.controller.startup_barrier().await.unwrap();
    let backend = MemoryBackend::default();
    let mut first = Boundary::new(&backend, Cipher::None, addr()).await;
    first.start().await;
    let n = first.session.next_seq();
    let identity = first.expected(n + 1, owner());
    let lock = broca_store::open_sqlite_writer(&cards.db, Default::default()).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    refused(
        first
            .writer(&cards)
            .append(&[pause(SpendLimitQuestion::BudgetOwner), end(RUN)], true)
            .await
            .unwrap_err(),
    );
    first.disposition(Outcome::Refused(Class::Transient));
    assert_eq!(first.session.next_seq(), n);
    drop(first);
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    broca_test_support::wait_until("the timed-out preparation reaches SQLite", || async {
        let rows = cards.rows(RowState::Prepared).await;
        (rows == [ListedWithdrawal::Prepared(identity.clone())])
            .then_some(())
            .ok_or_else(|| format!("{} prepared rows", rows.len()))
    })
    .await;
    let session = Session::load(&backend, addr(), &spending_triple(), &deployment())
        .await
        .unwrap();
    let mut second = Boundary::over(session);
    assert_eq!(second.session.next_seq(), n + 1);
    assert_eq!(
        second
            .writer(&cards)
            .append(&[end(RUN)], true)
            .await
            .unwrap(),
        n + 1
    );
    let written = second.session.records_from(1).await.unwrap();
    assert!(!written
        .iter()
        .any(|(_, record)| matches!(record, Record::Pause(_))));
    assert!(matches!(
        &written[written.len() - 2..],
        [(_, Record::WriterOpened(_)), (_, Record::RunEnd(_))]
    ));
    assert!(!cards.controller.has_local_confirmation(&identity));
    assert_eq!(
        cards.rows(RowState::Prepared).await,
        [ListedWithdrawal::Prepared(identity)]
    );
    assert!(cards.rows(RowState::Ready).await.is_empty());
    assert!(cards.sends.try_recv().is_err());
}
