//! A run whose scope has ended waits a minute for it to come back at a later epoch.

use super::*;

/// How much later than an answer's change a waiting run may notice it: the longest pause
/// between two questions, and what the answers take.
const NOTICED: Duration = Duration::from_millis(2_500);

/// `scope.describe` by the clock: each answer holds from its time on. Every answer takes a few
/// milliseconds, so questions that overlap are seen.
struct Timeline {
    began: Instant,
    answers: Vec<(Duration, Result<DescribedScope, String>)>,
    asked: AtomicUsize,
    in_flight: AtomicUsize,
    most_in_flight: AtomicUsize,
}

impl Timeline {
    /// `answers` by the second from which each of them holds.
    fn install(
        plane: &SubcToolPlane,
        answers: Vec<(u64, Result<DescribedScope, String>)>,
    ) -> Arc<Self> {
        let timeline = Arc::new(Self {
            began: Instant::now(),
            answers: answers
                .into_iter()
                .map(|(second, answer)| (Duration::from_secs(second), answer))
                .collect(),
            asked: AtomicUsize::new(0),
            in_flight: AtomicUsize::new(0),
            most_in_flight: AtomicUsize::new(0),
        });
        plane.set_scope_describer(timeline.clone());
        timeline
    }

    fn asked(&self) -> usize {
        self.asked.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ScopeDescriber for Timeline {
    async fn describe(&self, _: &Principal, _: &str) -> Result<DescribedScope, String> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_in_flight.fetch_max(now, Ordering::SeqCst);
        let elapsed = self.began.elapsed();
        sleep(Duration::from_millis(5)).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.answers
            .iter()
            .rfind(|(from, _)| *from <= elapsed)
            .expect("an answer from the start")
            .1
            .clone()
    }
}

/// The run's first batch under `head` epoch 1, begun with `guard`.
async fn start(
    plane: &SubcToolPlane,
    guard: &ToolOpenGuard,
) -> (BatchCtx, ToolCall, Result<(), ToolPlaneError>) {
    let scoped = ctx("r-b1", "s", "r", Some(scope("head", 1)));
    let read = call("read");
    let started = plane
        .batch_started_guarded(&scoped, std::slice::from_ref(&read), &manifest(), guard)
        .await;
    (scoped, read, started)
}

fn assert_ended_after(began: Instant, seconds: u64) {
    let waited = began.elapsed();
    let end = Duration::from_secs(seconds);
    assert!(waited >= end && waited < end + NOTICED, "waited {waited:?}");
}

fn refusal(started: Result<(), ToolPlaneError>) -> String {
    match started.expect_err("the batch is refused") {
        ToolPlaneError::ScopeRefused { code, .. } => code,
        ToolPlaneError::ScopeDrained { reason } => reason,
        other => panic!("not a scope refusal: {other}"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_later_epoch_within_the_minute_takes_the_waiting_call() {
    let (conn, plane, _) = rig(vec![successful_tool_reply("ran")]);
    let timeline = Timeline::install(&plane, vec![(0, ended(1)), (40, live("head", 2, "none"))]);
    let (scoped, read, started) = start(&plane, &ToolOpenGuard::default()).await;
    started.expect("the batch goes on under the later epoch");
    assert_ended_after(timeline.began, 40);
    assert_completed_success(plane.dispatch(&scoped, &read).await);
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        conn.opened_scopes(),
        vec![("s".to_owned(), Some(selector("head", 2)))]
    );
}

#[tokio::test(start_paused = true)]
async fn an_ended_scope_that_stays_gone_is_given_up_after_a_minute() {
    let unknown_owner = Ok(DescribedScope {
        owner_configured: false,
        ..not_live(false).unwrap()
    });
    for (gone, code) in [
        (ended(1), "scope_ended"),
        (not_live(true), "scope_not_live"),
        // An owner that is no module of the daemon never syncs, so there is nothing to wait for.
        (unknown_owner, "scope_not_live"),
        (parent_ended("head", 1), "scope_parent_ended"),
        (live("head", 0, "none"), "scope_ended"),
    ] {
        let (conn, plane, _) = rig(Vec::new());
        let timeline = Timeline::install(&plane, vec![(0, gone)]);
        let (scoped, read, started) = start(&plane, &ToolOpenGuard::default()).await;
        assert_eq!(refusal(started), code);
        assert_ended_after(timeline.began, 60);
        assert_drained(plane.dispatch(&scoped, &read).await, code, false);
        assert_ended_after(timeline.began, 60);
        assert_eq!(conn.route_open_calls.load(Ordering::SeqCst), 0, "{code}");
        assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 0, "{code}");
    }
}

/// While the daemon can't say what became of the scope, the minute doesn't run, and it starts
/// anew with the next answer that says the scope is gone.
#[tokio::test(start_paused = true)]
async fn an_answer_that_cannot_tell_starts_the_minute_anew() {
    let remembered = Ok(DescribedScope {
        owner_synced: false,
        ..ended(1).unwrap()
    });
    for cant_tell in [
        not_live(false),
        remembered,
        Err("the module connection closed".into()),
    ] {
        let (_, plane, _) = rig(Vec::new());
        let timeline =
            Timeline::install(&plane, vec![(0, ended(1)), (30, cant_tell), (40, ended(1))]);
        let (_, _, started) = start(&plane, &ToolOpenGuard::default()).await;
        assert_eq!(refusal(started), SCOPE_ENDED);
        assert_ended_after(timeline.began, 100);
    }
}

/// An owner that stays away after an update of the daemon doesn't end the run: the call is given
/// back as unverifiable once the hold for such an owner is over, and the run's next batch asks
/// again.
#[tokio::test(start_paused = true)]
async fn an_owner_that_stays_unsynced_gives_the_call_back_and_not_the_run() {
    let (_, plane, _) = rig(vec![successful_tool_reply("ran")]);
    let timeline = Timeline::install(
        &plane,
        vec![
            (0, ended(1)),
            (10, not_live(false)),
            (90, live("head", 2, "none")),
        ],
    );
    let (_, _, started) = start(&plane, &ToolOpenGuard::default()).await;
    assert_eq!(refusal(started), SCOPE_UNVERIFIABLE);
    assert_ended_after(timeline.began, 10 + SCOPE_SYNC_HOLD.as_secs());

    let next = ctx("r-b2", "s", "r", Some(scope("head", 1)));
    let read = call("read");
    plane
        .batch_started(&next, std::slice::from_ref(&read), &manifest())
        .await
        .expect("the owner has synced by now");
    assert_completed_success(plane.dispatch(&next, &read).await);
}

/// A person's stop, a stop of broca and a drain each end the wait at once, and none of them
/// says that the scope is gone.
#[tokio::test(start_paused = true)]
async fn a_cancel_a_stop_or_a_drain_ends_the_wait_at_once() {
    for which in ["cancel", "stop", "drain"] {
        let (conn, plane, _) = rig(Vec::new());
        let timeline = Timeline::install(&plane, vec![(0, ended(1))]);
        let token = CancellationToken::new();
        let guard = match which {
            "cancel" => ToolOpenGuard::new(Some(&token), None),
            "stop" => ToolOpenGuard::new(None, Some(&token)),
            _ => ToolOpenGuard::default().with_accepting_drain(Some(&token)),
        };
        let interrupt = async {
            sleep(Duration::from_secs(30)).await;
            token.cancel();
        };
        let ((_, _, started), ()) = tokio::join!(start(&plane, &guard), interrupt);
        assert_eq!(timeline.began.elapsed(), Duration::from_secs(30), "{which}");
        assert!(
            matches!(&started, Err(ToolPlaneError::Unavailable(why)) if why.contains("cancelled or stopped")),
            "{which}: {started:?}"
        );
        assert!(plane.run_latches.lock().unwrap().is_empty(), "{which}");
        assert_eq!(conn.route_open_calls.load(Ordering::SeqCst), 0, "{which}");
    }
}

/// Calls of one step to three providers, and three calls that a closed route caught before they
/// were sent: each time one minute and one question at a time, no more of them than for one call.
#[tokio::test(start_paused = true)]
async fn calls_that_wait_on_one_scope_wait_together() {
    let (_, plane, _) = rig(Vec::new());
    let alone = Timeline::install(&plane, vec![(0, ended(1))]);
    let (_, _, started) = start(&plane, &ToolOpenGuard::default()).await;
    assert_eq!(refusal(started), SCOPE_ENDED);

    let (_, plane, _) = rig(Vec::new());
    let together = Timeline::install(&plane, vec![(0, ended(1))]);
    let tools: Vec<_> = ["read", "grep", "edit"]
        .map(|name| request_tool(name, Some(name)))
        .into();
    let calls: Vec<_> = ["read", "grep", "edit"].map(call).into();
    let scoped = ctx("r-b1", "s", "r", Some(scope("head", 1)));
    let started = plane
        .batch_started(&scoped, &calls, &ToolManifest::from_tools(tools))
        .await;
    assert_eq!(refusal(started), SCOPE_ENDED);
    assert_ended_after(together.began, 60);
    assert_eq!(together.most_in_flight.load(Ordering::SeqCst), 1);
    // A call's first question is never answered with what was asked before it, so the three need
    // one more question than one alone. Each asks for the owner under both of its names.
    assert!(
        together.asked() <= alone.asked() + 2,
        "{} questions for three calls, {} for one",
        together.asked(),
        alone.asked()
    );

    let (conn, plane, _) = rig(Vec::new());
    let (scoped, _) = super::started(&plane).await;
    conn.close(route_of(&plane, &scoped));
    let caught = Timeline::install(&plane, vec![(0, ended(1))]);
    let unsent = ["one", "two", "three"].map(|id| ToolCall {
        tool_call_id: ToolCallId(id.into()),
        ..call("read")
    });
    let settled = join_all(unsent.iter().map(|call| plane.dispatch(&scoped, call))).await;
    for outcome in settled {
        assert_drained(outcome, SCOPE_ENDED, false);
    }
    assert_ended_after(caught.began, 60);
    assert_eq!(caught.most_in_flight.load(Ordering::SeqCst), 1);
    assert!(caught.asked() <= alone.asked() + 2, "{}", caught.asked());
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 0);
}

/// On a provider that takes one call at a time, a call is on its way and the next one waits for
/// its turn when the scope ends. The first is unknown; of the second nothing has left broca, so
/// it goes out once, under the later epoch.
#[tokio::test(start_paused = true)]
async fn a_queued_call_goes_out_once_under_the_later_epoch() {
    let (conn, plane, _) = rig(vec![successful_tool_reply("the second ran")]);
    plane.windows.lock().unwrap().insert("aft".into(), 1);
    let (scoped, first) = super::started(&plane).await;
    let timeline = Timeline::install(&plane, vec![(0, ended(1)), (40, live("head", 2, "none"))]);
    *conn.close_during_call.lock().unwrap() = true;
    let on_its_way = RouteOpenGate::new();
    *conn.send_gate.lock().unwrap() = Some(on_its_way.clone());
    let second = ToolCall {
        tool_call_id: ToolCallId("second".into()),
        ..first.clone()
    };
    let release = async {
        on_its_way.entered.notified().await;
        on_its_way.release.notify_one();
    };
    let (sent, queued, ()) = tokio::join!(
        plane.dispatch(&scoped, &first),
        plane.dispatch(&scoped, &second),
        release
    );
    assert_drained(sent, SCOPE_ENDED, true);
    assert_completed_success(queued);
    assert_ended_after(timeline.began, 40);
    assert_eq!(
        *conn.dispatched_ids.lock().unwrap(),
        vec![
            Some(first.tool_call_id.0.clone()),
            Some("second".to_owned())
        ],
        "each went out once"
    );
    assert_eq!(
        conn.opened_scopes()
            .into_iter()
            .map(|(_, scope)| scope)
            .collect::<Vec<_>>(),
        vec![Some(selector("head", 1)), Some(selector("head", 2))]
    );
}

/// A request that left broca keeps its epoch, even when the daemon says that it reached nobody:
/// the call is stored as not run, and the run goes on under the later epoch.
#[tokio::test(start_paused = true)]
async fn a_refused_request_is_not_sent_again_under_the_later_epoch() {
    let (conn, plane, _) = rig(vec![
        Err(ConnError::Rejected(
            crate::connection::daemon_tool_refusal_for_test(
                &serde_json::to_vec(&subc_protocol::ErrorBody::new(
                    "module_reloading",
                    "draining",
                ))
                .unwrap(),
            ),
        )),
        successful_tool_reply("the next call ran"),
    ]);
    let (scoped, read) = super::started(&plane).await;
    Timeline::install(&plane, vec![(0, ended(1)), (40, live("head", 2, "none"))]);
    assert_drained(
        plane.dispatch(&scoped, &read).await,
        SCOPE_AGENT_CHANGED,
        false,
    );
    assert_eq!(conn.tool_calls.load(Ordering::SeqCst), 1);

    let next = ctx("r-b2", "s", "r", Some(scope("head", 1)));
    plane
        .batch_started(&next, std::slice::from_ref(&read), &manifest())
        .await
        .expect("the run goes on");
    assert_completed_success(plane.dispatch(&next, &read).await);
}

/// A call that was sent when the scope ended is unknown at once. That alone ends no run: the next
/// batch waits for the scope as any does.
#[tokio::test(start_paused = true)]
async fn a_sent_call_neither_waits_for_the_scope_nor_gives_it_up() {
    let (conn, plane, _) = rig(Vec::new());
    let (scoped, read) = super::started(&plane).await;
    let timeline = Timeline::install(&plane, vec![(0, ended(1)), (40, live("head", 2, "none"))]);
    *conn.close_during_call.lock().unwrap() = true;
    assert_drained(plane.dispatch(&scoped, &read).await, SCOPE_ENDED, true);
    assert_ended_after(timeline.began, 0);
    plane.batch_finished(&scoped).await.unwrap();

    let next = ctx("r-b2", "s", "r", Some(scope("head", 1)));
    plane
        .batch_started(&next, &[read], &manifest())
        .await
        .expect("the scope came back");
    assert_ended_after(timeline.began, 40);
}

/// Only `scope.describe` says for how long a scope has been gone. An open that the daemon refuses
/// for it asks again, and while the scope is described live, such a refusal costs the call at
/// most, never the run.
#[tokio::test(start_paused = true)]
async fn a_refused_open_alone_does_not_give_the_scope_up() {
    for code in ["scope_ended", "scope_not_live", "scope_parent_ended"] {
        let refused = || RouteOpenScript::rejected(format!("{code} — refused"));
        let (conn, plane, _) = rig(Vec::new());
        conn.script_route_open_sequence("aft", vec![refused(), RouteOpenScript::default()]);
        super::started(&plane).await;

        let (conn, plane, _) = rig(Vec::new());
        conn.script_route_open_sequence("aft", vec![refused()]);
        let (_, _, started) = start(&plane, &ToolOpenGuard::default()).await;
        assert_eq!(refusal(started), SCOPE_UNVERIFIABLE, "{code}");
        assert_eq!(
            conn.route_open_calls.load(Ordering::SeqCst),
            MAX_STAMP_BRACKET_ATTEMPTS
        );
        assert!(plane.run_latches.lock().unwrap().is_empty(), "{code}");
    }
}

/// A batch taken up again only for late results needs no route, so it doesn't notice that its
/// scope has ended.
#[tokio::test(start_paused = true)]
async fn a_batch_that_sends_nothing_does_not_ask_about_its_scope() {
    let (conn, plane, _) = rig(Vec::new());
    let timeline = Timeline::install(&plane, vec![(0, ended(1))]);
    let (_, _, started) = start(&plane, &ToolOpenGuard::default().sending_nothing()).await;
    started.expect("a batch that sends nothing starts");
    assert_eq!(timeline.asked(), 0);
    assert_eq!(conn.route_open_calls.load(Ordering::SeqCst), 0);
}

/// Work that isn't a run's, such as asking routing for a new send's account, hears at once that
/// the scope has ended.
#[tokio::test(start_paused = true)]
async fn an_open_that_is_no_runs_is_refused_at_once() {
    let (_, plane, _) = rig(Vec::new());
    let timeline = Timeline::install(&plane, vec![(0, ended(1))]);
    let refused = plane
        .open_confirmed_scope(
            &BindIdentity::new("/tmp/scope-carrier", "test", "s"),
            "aft",
            &scope("head", 1),
            &CancellationToken::new(),
            None,
            &ToolOpenGuard::default(),
            ScopeWait::Unsynced,
            |_, _| std::future::ready(Ok(RouteHandle::synthetic(7))),
        )
        .await
        .map_err(|error| error.into_plane());
    assert_eq!(refusal(refused.map(|_| ())), SCOPE_ENDED);
    assert_ended_after(timeline.began, 0);
}

/// A reading that joins one already under way must ask about the scope after it began: an
/// answer given to the earlier reading may describe a state the scope has already left.
#[tokio::test(start_paused = true)]
async fn a_reading_joining_another_does_not_decide_on_an_answer_from_before_it_began() {
    use crate::subc_plane::scope_wait::{ScopeNow, ScopeQuestion, ScopeWait};
    use futures::FutureExt as _;

    let (_, plane, describer) = rig(Vec::new());
    // scope.describe asks for this scope under its frozen owner's id and, when that answer is
    // not live, under the other module id that names the same owner. Both calls say epoch 1
    // ended (together they are question 1); question 2 answers live at epoch 2.
    describer.script("head", vec![ended(1), ended(1), live("head", 2, "none")]);
    let head = scope("head", 1);
    let cancel = CancellationToken::new();
    let guard = ToolOpenGuard::default();

    // The first reading hears that the scope ended and stays parked in its wait, holding the
    // shared answers it heard.
    let first = plane.read_scope(ScopeQuestion {
        scope: &head,
        cancel: &cancel,
        until: None,
        wait: ScopeWait::UntilGone { guard: &guard },
        held: None,
    });
    tokio::pin!(first);
    assert!(
        (&mut first).now_or_never().is_none(),
        "the first reading keeps waiting for its ended scope"
    );
    let describes_after_first = describer.calls.load(Ordering::SeqCst);
    assert_eq!(
        describes_after_first, 2,
        "two describe calls for question 1"
    );

    // By now the scope is live again at a later epoch. A reading that starts now must hear
    // that, not the ended answer the earlier reading was given before this one began.
    let second = plane
        .read_scope(ScopeQuestion {
            scope: &head,
            cancel: &cancel,
            until: None,
            wait: ScopeWait::No,
            held: None,
        })
        .await;
    match second {
        ScopeNow::Later(stamp) => assert_eq!(stamp.scope_epoch, 2),
        _ => panic!(
            "a reading starting after the scope came back gave it up on an answer from before it began"
        ),
    }
    assert_eq!(
        describer.calls.load(Ordering::SeqCst),
        describes_after_first + 1,
        "the second reading asked its own question about the scope"
    );
}

/// A call sent under one epoch whose route closes once a later epoch is already live is still
/// named for the epoch that ended under it (`scope_ended`, `sent: true`), and the closed route
/// is forgotten. It is not reported as an unnamed unknown outcome.
#[tokio::test(start_paused = true)]
async fn a_sent_call_on_a_closed_route_is_named_scope_ended_when_a_later_epoch_is_live() {
    let (conn, plane, describer) = rig(Vec::new());
    let (scoped, read) = super::started(&plane).await;
    describer.script("head", vec![live("head", 2, "none")]);
    *conn.close_during_call.lock().unwrap() = true;

    assert_drained(plane.dispatch(&scoped, &read).await, SCOPE_ENDED, true);
    assert_eq!(
        conn.tool_calls.load(Ordering::SeqCst),
        1,
        "the call that left is never sent again"
    );
    assert!(
        plane
            .cached_route_channel_for_scope(&scoped.bind, scoped.scope.as_ref(), "aft")
            .is_none(),
        "the closed route is forgotten"
    );
}
