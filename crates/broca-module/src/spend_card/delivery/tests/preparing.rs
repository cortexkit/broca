use super::super::prepare::PREPARE_DEADLINE;
use super::*;

const DEADLINE: Duration = Duration::from_millis(300);

impl Rig<'_> {
    async fn prepare_event(&mut self) -> Event {
        self.event("prepare pump event", |event| match event {
            Event::PrepareStarted(id) => Some(Event::PrepareStarted(id.clone())),
            Event::PrepareFinished(id) => Some(Event::PrepareFinished(id.clone())),
            Event::PrepareIdle => Some(Event::PrepareIdle),
            _ => None,
        })
        .await
    }

    async fn start_preparing(
        &mut self,
        id: &Withdrawal,
    ) -> JoinHandle<Result<Prepared, PrepareError>> {
        let task = self.spawn_prepare(id);
        assert!(
            matches!(self.prepare_event().await, Event::PrepareStarted(started) if &started == id)
        );
        task
    }

    fn spawn_prepare(&self, id: &Withdrawal) -> JoinHandle<Result<Prepared, PrepareError>> {
        let controller = self.controller.clone();
        let id = id.clone();
        tokio::spawn(async move { controller.prepare(id).await })
    }

    async fn initialized<'a>(name: &str, clock: &'a Clock) -> Rig<'a> {
        let rig = Rig::new_with_prepare_deadline(name, clock, PREPARE_DEADLINE);
        let seed = rig.prepare(&identity("seed")).await;
        assert_eq!(
            rig.store.forget_uncommitted(seed).await.unwrap(),
            ForgetOutcome::Forgotten
        );
        rig.controller.startup_barrier().await.unwrap();
        rig
    }
}

#[tokio::test(start_paused = true)]
async fn dropping_a_waiter_keeps_the_started_write_serialized() {
    let clock = Clock::manual().await;
    let mut rig = Rig::initialized("prepare-drop", &clock).await;
    let id = identity("in-flight");
    let gate = open_sqlite_writer(&rig.db, Default::default()).unwrap();
    gate.execute_batch("BEGIN IMMEDIATE").unwrap();
    let first = rig.start_preparing(&id).await;
    first.abort();
    assert!(first.await.err().unwrap().is_cancelled());

    let controller = rig.controller.clone();
    let mut second = Box::pin(controller.prepare(id.clone()));
    assert!(futures::poll!(&mut second).is_pending());
    gate.execute_batch("COMMIT").unwrap();
    assert!(
        matches!(rig.prepare_event().await, Event::PrepareFinished(finished) if finished == id)
    );
    // The second waiter has not been polled again, so the first pump retires before it can
    // admit the next write.
    assert!(matches!(rig.prepare_event().await, Event::PrepareIdle));
    let second = clock.wait("second prepare", second).await.unwrap();
    assert!(matches!(rig.prepare_event().await, Event::PrepareStarted(started) if started == id));
    assert!(
        matches!(rig.prepare_event().await, Event::PrepareFinished(finished) if finished == id)
    );
    assert!(matches!(rig.prepare_event().await, Event::PrepareIdle));

    let running = rig.start();
    second.confirm();
    rig.sent(&id).await.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert!(rig.rows(State::Prepared).await.is_empty());
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn write_and_identity_wait_have_their_own_deadlines() {
    let clock = Clock::manual().await;
    let mut rig = Rig::initialized("prepare-deadlines", &clock).await;
    let id = identity("in-flight");
    let gate = open_sqlite_writer(&rig.db, Default::default()).unwrap();
    gate.execute_batch("BEGIN IMMEDIATE").unwrap();
    let start = Instant::now();
    let first = rig.start_preparing(&id).await;
    advance(Duration::from_millis(100)).await;
    let controller = rig.controller.clone();
    let mut second = Box::pin(controller.prepare(id.clone()));
    let second_start = Instant::now();
    assert!(futures::poll!(&mut second).is_pending());
    advance(Duration::from_millis(199)).await;
    assert!(!first.is_finished());
    clock.reach(start + DEADLINE).await;
    assert!(matches!(
        clock.wait("write deadline", first).await.unwrap(),
        Err(PrepareError::Unavailable)
    ));
    assert!(futures::poll!(&mut second).is_pending());
    clock.reach(second_start + DEADLINE).await;
    assert!(matches!(
        clock.wait("identity deadline", second).await,
        Err(PrepareError::Unavailable)
    ));

    gate.execute_batch("COMMIT").unwrap();
    assert!(
        matches!(rig.prepare_event().await, Event::PrepareFinished(finished) if finished == id)
    );
    assert!(matches!(rig.prepare_event().await, Event::PrepareIdle));
    assert_eq!(
        rig.rows(State::Prepared).await,
        [ListedWithdrawal::Prepared(id.clone())]
    );

    // The first admission after the pump goes idle starts a new pump and prepares afresh.
    let token = rig.local_prepare(&id).await;
    assert!(matches!(rig.prepare_event().await, Event::PrepareStarted(started) if started == id));
    let running = rig.start();
    token.confirm();
    rig.sent(&id).await.answer(SendOutcome::Answered);
    rig.finished(&id).await;
    running.stop(&clock).await;
    assert!(rig.rows(State::Prepared).await.is_empty());
    assert!(rig.rows(State::Ready).await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn only_eight_prepares_start_and_expired_slot_waiters_never_write() {
    let clock = Clock::manual().await;
    let mut rig = Rig::initialized("prepare-capacity", &clock).await;
    let gate = open_sqlite_writer(&rig.db, Default::default()).unwrap();
    gate.execute_batch("BEGIN IMMEDIATE").unwrap();
    let ids = (0..10)
        .map(|i| identity(&format!("item-{i}")))
        .collect::<Vec<_>>();
    let controller = rig.controller.clone();
    let mut waiters = ids
        .iter()
        .map(|id| Box::pin(controller.prepare(id.clone())))
        .collect::<Vec<_>>();
    let start = Instant::now();
    for waiter in &mut waiters {
        assert!(futures::poll!(waiter).is_pending());
    }
    let mut started = HashSet::new();
    for _ in 0..8 {
        let Event::PrepareStarted(id) = rig.prepare_event().await else {
            panic!("a store write finished before its SQLite gate was released");
        };
        assert!(started.insert(id));
    }
    assert_eq!(started, ids[..8].iter().cloned().collect());
    clock.reach(start + DEADLINE).await;
    for result in clock
        .wait("all prepare deadlines", futures::future::join_all(waiters))
        .await
    {
        assert!(matches!(result, Err(PrepareError::Unavailable)));
    }

    gate.execute_batch("COMMIT").unwrap();
    for _ in 0..8 {
        let Event::PrepareFinished(id) = rig.prepare_event().await else {
            panic!("a prepare was started after its slot wait expired");
        };
        assert!(started.remove(&id));
    }
    assert!(matches!(rig.prepare_event().await, Event::PrepareIdle));
    let expected = ids[..8]
        .iter()
        .cloned()
        .map(ListedWithdrawal::Prepared)
        .collect::<Vec<_>>();
    assert_eq!(rig.rows(State::Prepared).await, expected);
    drop(rig.local_prepare(&ids[8]).await);
    assert_eq!(rig.rows(State::Prepared).await.len(), 9);
}

#[tokio::test(start_paused = true)]
async fn prepare_classifies_invalid_rows_and_an_uncaptured_running_controller() {
    let clock = Clock::manual().await;
    let invalid = Rig::new_with_prepare_deadline("prepare-invalid", &clock, PREPARE_DEADLINE);
    let id = identity("invalid");
    invalid.controller.startup_barrier().await.unwrap();
    drop(invalid.local_prepare(&id).await);
    invalid.sql(
        "PRAGMA ignore_check_constraints=ON; UPDATE spending_withdrawals SET state='unknown';",
    );
    assert!(matches!(
        invalid.controller.prepare(id).await,
        Err(PrepareError::InvalidRow)
    ));

    let mut uncaptured =
        Rig::new_with_prepare_deadline("prepare-uncaptured-running", &clock, PREPARE_DEADLINE);
    let running = uncaptured.start();
    uncaptured.scanned().await;
    assert_eq!(
        uncaptured.controller.startup_barrier().await,
        Err(Error::DriverStarted)
    );
    assert!(matches!(
        uncaptured.controller.prepare(identity("no-barrier")).await,
        Err(PrepareError::Unavailable)
    ));
    assert!(uncaptured.rows(State::Prepared).await.is_empty());
    running.stop(&clock).await;
}
