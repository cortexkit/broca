use super::*;

/// A list that may be used from `usable_at` on. Each check permits it for one second.
struct List {
    usable_at: Mutex<Option<Instant>>,
    permitted_until: Mutex<Option<Instant>>,
}

impl List {
    fn usable_after(delay: Option<Duration>) -> Self {
        Self {
            usable_at: Mutex::new(delay.map(|delay| Instant::now() + delay)),
            permitted_until: Mutex::new(None),
        }
    }
}

#[async_trait::async_trait]
impl SendListCheck for List {
    fn permitted_for(&self) -> Option<Duration> {
        let until = (*self.permitted_until.lock().unwrap())?;
        let left = until.checked_duration_since(Instant::now())?;
        (!left.is_zero()).then_some(left)
    }

    fn list_id(&self) -> Option<String> {
        None
    }

    async fn may_admit(&self, left: Duration) -> Result<(), RunError> {
        let limit = Instant::now() + left;
        let usable_at = self.usable_at.lock().unwrap().unwrap_or(limit);
        tokio::time::sleep_until(usable_at.min(limit)).await;
        if Instant::now() >= limit {
            return Err(RunError::Transient("the time is up".into()));
        }
        *self.permitted_until.lock().unwrap() = Some(Instant::now() + Duration::from_secs(1));
        Ok(())
    }
}

fn send(line: &Arc<SendLine>) -> SendListWait {
    let send = SendListWait::default();
    send.follow(line.clone());
    send
}

/// Waits until the send is decided, and returns the time since `start` with its refusal, if any.
async fn decided(
    send: &SendListWait,
    check: &List,
    needs_list: bool,
    start: Instant,
) -> (Duration, Option<RunError>) {
    loop {
        let refusal = match send.turn(check, needs_list) {
            Turn::AfterWait => {
                send.wait_in_line(check).await;
                continue;
            }
            Turn::Now => None,
            Turn::Refused(refusal) => Some(refusal),
        };
        return (start.elapsed(), refusal);
    }
}

const fn secs(seconds: u64) -> Duration {
    Duration::from_secs(seconds)
}

/// The first send waits two seconds for the list and then nine for its sign-in. The second one
/// waits behind both, for longer than its caller does. Only the two seconds count, so that it still
/// has one for the check it needs when its turn comes.
#[tokio::test(start_paused = true)]
async fn only_waits_for_the_list_count_toward_the_limit_of_the_sends_behind() {
    let line = Arc::default();
    let check = List::usable_after(Some(secs(2)));
    let start = Instant::now();
    let (first, second) = (send(&line), send(&line));
    assert!(matches!(first.turn(&check, true), Turn::AfterWait));
    let first = async {
        let (at, refusal) = decided(&first, &check, true, start).await;
        assert!(at >= secs(2) && refusal.is_none(), "{at:?} {refusal:?}");
        *check.usable_at.lock().unwrap() = Some(start + secs(11) + secs(1) / 2);
        tokio::time::sleep_until(start + secs(11)).await;
        drop(first);
    };
    let ((), (at, refusal)) = tokio::join!(first, decided(&second, &check, true, start));
    assert!(refusal.is_none(), "{refusal:?}");
    assert!(at >= secs(11) + secs(1) / 2 && at < secs(12), "{at:?}");
    let (left, _) = second.left();
    assert!(left > Duration::ZERO && left <= secs(1) / 2, "{left:?}");
}

/// Two sends wait for a list that never comes. Each is refused three seconds after it came.
#[tokio::test(start_paused = true)]
async fn each_send_is_refused_when_its_own_time_is_up() {
    let line = Arc::default();
    let check = List::usable_after(None);
    let start = Instant::now();
    let first = async {
        let first = send(&line);
        decided(&first, &check, true, start).await
    };
    let second = async {
        tokio::time::sleep(secs(1)).await;
        let second = send(&line);
        decided(&second, &check, true, start).await
    };
    let ((first_at, first), (second_at, second)) = tokio::join!(first, second);
    assert!(first.is_some() && second.is_some());
    assert_eq!((first_at.as_secs(), second_at.as_secs()), (3, 4));
}

/// Two sends came at the same moment and the list came just before their time was up. The first
/// goes on to a slow sign-in. The second keeps its place while the list may be used without
/// another check, and is refused as soon as it would need one, not when its turn comes.
#[tokio::test(start_paused = true)]
async fn a_send_whose_time_is_used_up_is_refused_once_it_needs_another_check() {
    let line = Arc::default();
    let just_before = secs(3) - Duration::from_millis(1);
    let check = List::usable_after(Some(just_before));
    let start = Instant::now();
    let (first, second) = (send(&line), send(&line));
    assert!(matches!(first.turn(&check, true), Turn::AfterWait));
    assert!(matches!(second.turn(&check, true), Turn::AfterWait));
    assert!(decided(&first, &check, true, start).await.1.is_none());
    // The rest of the second send's time.
    let counted = line.count_wait();
    tokio::time::sleep(Duration::from_millis(2)).await;
    drop(counted);
    let (at, refusal) = decided(&second, &check, true, start).await;
    assert!(refusal.is_some());
    assert_eq!(at.as_secs(), 3, "{at:?}");
    assert!(at >= just_before + secs(1), "{at:?}");
}

/// A send that starts no run asks for no list, and still goes after the ones that came before it.
/// One whose caller went away holds nobody up.
#[tokio::test(start_paused = true)]
async fn sends_go_in_the_order_they_came() {
    let line = Arc::default();
    let check = List::usable_after(Some(secs(1)));
    let start = Instant::now();
    let (gone, first, steer) = (send(&line), send(&line), send(&line));
    assert!(matches!(gone.turn(&check, true), Turn::AfterWait));
    assert!(matches!(first.turn(&check, true), Turn::AfterWait));
    assert!(matches!(steer.turn(&check, false), Turn::AfterWait));
    drop(gone);
    let first = async {
        let decided = decided(&first, &check, true, start).await;
        tokio::time::sleep(secs(5)).await;
        drop(first);
        decided
    };
    let (first, second) = tokio::join!(first, decided(&steer, &check, false, start));
    assert!(first.1.is_none() && second.1.is_none());
    assert_eq!((first.0.as_secs(), second.0.as_secs()), (1, 6));
    drop(steer);
    // With nobody waiting, a send whose list was checked a moment ago waits for nothing.
    let _ = check.may_admit(secs(1)).await;
    assert!(matches!(send(&line).turn(&check, true), Turn::Now));
}

/// A send was let in without waiting. Its sign-in outlasts the check, and the list may not be used
/// when it is checked again. The send goes before the one that began to wait meanwhile. It has the
/// time left that its own check took, and that time counts for the other one too.
#[tokio::test(start_paused = true)]
async fn a_send_decided_again_goes_before_the_ones_that_came_after_it() {
    let line = Arc::default();
    let check = List::usable_after(Some(Duration::ZERO));
    check.may_admit(secs(1)).await.unwrap();
    let (first, second) = (send(&line), send(&line));
    assert!(matches!(first.turn(&check, true), Turn::Now));
    assert!(first.was_decided_under(None) && !first.was_decided_under(Some("a")));
    tokio::time::sleep(secs(4)).await;
    assert!(matches!(second.turn(&check, true), Turn::AfterWait));
    let refused = first.check_before_start(|left| async move {
        assert_eq!(left, secs(3));
        tokio::time::sleep(secs(1)).await;
        false
    });
    assert!(!refused.await);
    assert!(first.is_undecided());
    assert_eq!(first.left().0, secs(2));
    assert_eq!(second.left().0, secs(2));

    let start = Instant::now();
    *check.usable_at.lock().unwrap() = Some(start + secs(1));
    let first = async {
        let decided = decided(&first, &check, true, start).await;
        assert!(!first.is_undecided());
        tokio::time::sleep(secs(5)).await;
        drop(first);
        decided
    };
    let ((first_at, first), (second_at, second)) =
        tokio::join!(first, decided(&second, &check, true, start));
    assert!(first.is_none() && second.is_none(), "{first:?} {second:?}");
    assert_eq!((first_at.as_secs(), second_at.as_secs()), (1, 6));
}

/// A send was let in, and its list may no longer be used right before it is written down. It is
/// undecided again and goes before the one that came meanwhile, also when the list comes back.
#[tokio::test(start_paused = true)]
async fn a_send_that_may_not_be_written_down_is_decided_again_before_later_ones() {
    let line = Arc::default();
    let check = List::usable_after(Some(Duration::ZERO));
    check.may_admit(secs(1)).await.unwrap();
    let (first, second) = (send(&line), send(&line));
    assert!(matches!(first.turn(&check, true), Turn::Now));
    assert!(first.is_still_permitted(&check).await);
    assert!(!first.is_undecided());
    tokio::time::sleep(secs(2)).await;
    assert!(!first.is_still_permitted(&check).await);
    assert!(first.is_undecided());

    check.may_admit(secs(1)).await.unwrap();
    assert!(matches!(second.turn(&check, true), Turn::AfterWait));
    assert!(matches!(first.turn(&check, true), Turn::Now));
}

/// The next send in line begins to wait while one that was let in checks its list again. Their
/// waits overlap and count once.
#[tokio::test(start_paused = true)]
async fn waits_that_overlap_count_once() {
    let line = Arc::<SendLine>::default();
    let waiting = send(&line);
    waiting.decide_again();
    let one = line.count_wait();
    tokio::time::sleep(secs(1)).await;
    let other = line.count_wait();
    tokio::time::sleep(secs(1) / 2).await;
    drop(one);
    tokio::time::sleep(secs(1) / 2).await;
    drop(other);
    tokio::time::sleep(secs(9)).await;
    assert_eq!(waiting.left(), (secs(1), false));
}

/// The list may be used, but something later in the admission always finds that it may not. Each
/// round ends at once, so the time limit never comes.
#[tokio::test(start_paused = true)]
async fn a_send_that_is_always_decided_again_is_refused_in_the_end() {
    let line = Arc::new(SendLine::default());
    let list = List::usable_after(Some(Duration::ZERO));
    let send = send(&line);
    let start = Instant::now();
    for _ in 0..MAX_ROUNDS {
        assert!(decided(&send, &list, true, start).await.1.is_none());
        send.decide_again();
    }
    assert!(decided(&send, &list, true, start).await.1.is_none());
    send.decide_again();
    let (after, refusal) = decided(&send, &list, true, start).await;
    assert!(
        matches!(refusal, Some(RunError::WaitingCantHelp(_))),
        "{refusal:?}"
    );
    assert!(after < SEND_LIST_LIMIT, "{after:?}");
}
